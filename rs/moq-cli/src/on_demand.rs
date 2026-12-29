//! conservation.tv: `import rtsp --on-demand`, a camera's pictures pulled only while they are watched.
//!
//! The broadcast is the one [`ladder`](crate::ladder) publishes, the camera's own picture, its sound
//! and each `--camera-size` as renditions of one catalog, but an RTSP session is open only while a
//! reader wants a track it carries. With nobody watching, the broadcast stays announced, its catalog
//! keeps listing every rendition, and no RTSP session is open.
//!
//! - Each session is pulled into a private broadcast of its own, never announced, whose catalog runs
//!   on the run's one clock, so `moq-rtsp` pulls it as it pulls any session: it makes its tracks,
//!   owns its catalog entries, and finishes both when the session ends. Nothing reads that broadcast
//!   but this module.
//! - The announced broadcast's catalog holds a copy of each session's entries, written raw and owned
//!   by nobody, so they outlive the session. Its tracks are served through
//!   [`moq_net::broadcast::Requests`]: a reader asking for a listed track gets it accepted at once,
//!   which opens the session carrying it, and the session's groups are copied into it as they are
//!   written, each under its own start. Once nobody has wanted the track for [`LINGER`] it is dropped
//!   unfinished, so the next reader asks for it again, and a session none of whose tracks is held
//!   closes. The camera's own session carries its picture and its sound, so it is open while either
//!   is wanted; with `--camera-audio` the sound is a session of its own, open only while the sound is
//!   wanted, and the camera's own session only while its picture is.
//! - At the start of a run each session is listed by the agent's description of it, where there is one
//!   ([`describe`](crate::describe)), with no session opened. One that is not described is pulled
//!   once, until its catalog lists its tracks: the
//!   camera's own picture is named and described by the camera, not the flags. The broadcast is
//!   announced once the camera's own picture and sound are listed, and the sizes are pulled then. A
//!   `--camera-audio` is listed beside the camera's own session, before the announce, which waits for
//!   it unless it fails before it is listed ([`first_listing`](crate::ladder::first_listing)). A
//!   session nobody asked for meanwhile closes as soon as it is listed.
//!
//! Every session lands on the run's clock by wall time, as sessions sharing a catalog do, so a later
//! session of a picture has later group starts than an earlier one, and a group start never repeats:
//! a group at or before the last one copied into a track is not copied again.
//!
//! A run ends when a session comes back with other pictures than it listed (another codec, size or
//! sound): a name means one content, so the next run publishes under a fresh identity. A session
//! that fails, ends or whose timeline jumps while it is wanted is pulled again with backoff into the
//! same tracks, which stay served meanwhile. A final error on the camera's own session is fatal, as
//! without `--on-demand`; on a size, or the sound's own session, it leaves that track unserved for
//! the rest of the run.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context;
use futures::StreamExt;
use hang::catalog::{AudioConfig, VideoConfig};
use moq_mux::catalog::Stream as _;
use moq_mux::catalog::hang::Catalog;
use tokio::sync::watch;

use crate::describe::{Description, Descriptions};
use crate::ladder::{BACKOFF_INITIAL, BACKOFF_MAX, Failure, MAIN_AUDIO};
use crate::moq::ImportTarget;

/// How long a track nobody wants stays served, and so its session open, before both are dropped: a
/// reader that leaves and comes straight back (a player switching renditions, a relay re-asking)
/// finds the picture still running instead of waiting out a new session's start.
const LINGER: Duration = Duration::from_secs(5);

/// One RTSP session of the camera, open only while leased.
struct Session<'a> {
	/// What the logs call it.
	label: &'a str,
	/// Where it is pulled from, and what its picture is named.
	source: &'a crate::ladder::Size,
	/// Whether it is the camera's own session, whose final error is fatal.
	main: bool,
	/// How many hold the session open: its probe, and each of its tracks being served.
	leases: watch::Sender<usize>,
	/// The private broadcast the open session publishes into, once its catalog lists its tracks.
	open: watch::Sender<Option<Source>>,
	/// Raised when a connection ends before its tracks are listed, or the session cannot be published at all: the
	/// announce waits on the sound's session only until then.
	unheard: watch::Sender<bool>,
}

/// A session's private broadcast.
#[derive(Clone)]
struct Source {
	/// Which of the session's connections it is, so a reader can wait for the next.
	epoch: u64,
	broadcast: moq_net::broadcast::Consumer,
}

/// Holds a [`Session`] open until dropped.
struct Lease<'a>(&'a watch::Sender<usize>);

impl<'a> Lease<'a> {
	fn new(leases: &'a watch::Sender<usize>) -> Self {
		leases.send_modify(|held| *held += 1);
		Self(leases)
	}
}

impl Drop for Lease<'_> {
	fn drop(&mut self) {
		self.0.send_modify(|held| *held -= 1);
	}
}

/// Resolve once the session is leased, or once it is not, as `leased` says.
async fn leased(leases: &mut watch::Receiver<usize>, leased: bool) {
	// The guard on the value is dropped before anything else is awaited.
	let closed = leases.wait_for(|held| (*held > 0) == leased).await.is_err();
	if closed {
		std::future::pending::<()>().await;
	}
}

/// The session's connection once it has one, or with `after`, once it is on another than that one
/// or has none.
async fn connection(sources: &mut watch::Receiver<Option<Source>>, after: Option<u64>) -> Option<Source> {
	let other = |source: &Option<Source>| match after {
		Some(after) => source.as_ref().is_none_or(|source| source.epoch != after),
		None => source.is_some(),
	};
	// The guard on the value is dropped before anything else is awaited.
	let source = sources.wait_for(other).await.map(|source| source.clone());
	match source {
		Ok(source) => source,
		Err(_) => std::future::pending().await,
	}
}

/// A track the announced broadcast lists.
struct Listed {
	/// The session that carries it, by index.
	session: usize,
	/// Whether it is a picture, whose groups each open on a keyframe.
	video: bool,
	/// What it is accepted with, every time: the session's own track's.
	info: moq_net::track::Info,
	/// The start of the last group copied into it, which no later copy may reach back to.
	copied: Option<u64>,
}

/// How one connection of a session ended.
enum Outcome {
	/// The session ended, failed, or its timeline jumped.
	Ended(moq_rtsp::Result<moq_rtsp::End>),
	/// Nobody holds it any more.
	Unwanted,
	/// It lists other pictures than the broadcast does for it.
	Changed,
	/// It lists a track another session already carries.
	Taken(String),
}

/// What a session's catalog means for the broadcast's.
enum Listing {
	/// Its tracks are listed, as they were or now.
	Same,
	Changed,
	Taken(String),
}

/// One run: one announced broadcast, and what its catalog lists.
struct Run<'a> {
	catalog: moq_mux::catalog::Producer,
	/// The run's one clock, which every session's private catalog runs on.
	clock: moq_mux::Clock,
	max_age: Option<Duration>,
	/// [`LINGER`], shortened by tests.
	linger: Duration,
	/// The announced broadcast's cache, which its origin sweeps, for every session's private one.
	pool: moq_net::cache::Pool,
	/// What the agent says of the sources; `None` without its socket.
	descriptions: Option<&'a Descriptions>,
	/// The tracks the agent lets it serve; `None` without its socket: every listed one.
	serving: Option<&'a Serving>,
	listed: Mutex<BTreeMap<String, Listed>>,
}

/// conservation.tv: what the agent tells an import on demand: what its sources would send
/// (`--descriptions-socket`), and which tracks it may serve (`--serving-socket`).
#[derive(Default)]
pub struct Told {
	pub descriptions: Option<Descriptions>,
	pub serving: Option<Serving>,
}

/// conservation.tv: the tracks the agent lets an import serve (`--serving-socket`), by name. Nothing is
/// served until it has said.
#[derive(Clone)]
pub struct Serving(watch::Receiver<Option<Vec<String>>>);

impl Serving {
	pub fn new(names: watch::Receiver<Option<Vec<String>>>) -> Self {
		Self(names)
	}

	fn lets(names: &Option<Vec<String>>, name: &str) -> bool {
		names.as_ref().is_some_and(|names| names.iter().any(|one| one == name))
	}

	/// Whether `name` may be served now.
	fn allows(&self, name: &str) -> bool {
		Self::lets(&self.0.borrow(), name)
	}

	/// Resolves once `name` may no longer be served.
	async fn withdrawn(&self, name: &str) {
		let mut names = self.0.clone();
		loop {
			if !Self::lets(&names.borrow_and_update(), name) {
				return;
			}
			// The socket's task outlives every receiver, so this only ends with the run.
			if names.changed().await.is_err() {
				return std::future::pending().await;
			}
		}
	}
}

/// Resolves once `serving` stops letting `name` be served; never without a serve list.
async fn unserved(serving: Option<&Serving>, name: &str) {
	match serving {
		Some(serving) => serving.withdrawn(name).await,
		None => std::future::pending().await,
	}
}

/// Publish the camera's own session, the sound's when it has its own (`audio`), and every size as one
/// broadcast whose sessions open on demand, announced once its first catalog lists the camera's own
/// picture and its sound, setting `published` then.
///
/// Returns [`End::Jumped`](moq_rtsp::End::Jumped) when the camera's pictures changed, for the
/// caller to publish the next run at once.
pub(crate) async fn run(
	target: &ImportTarget,
	main: &crate::ladder::Size,
	audio: Option<&crate::ladder::Size>,
	sizes: &[crate::ladder::Size],
	told: &Told,
	published: &mut bool,
) -> Result<moq_rtsp::End, Failure> {
	run_lingering(target, main, audio, sizes, told, published, LINGER).await
}

/// [`run`], dropping a track nobody has wanted for `linger`.
async fn run_lingering(
	target: &ImportTarget,
	main: &crate::ladder::Size,
	audio: Option<&crate::ladder::Size>,
	sizes: &[crate::ladder::Size],
	told: &Told,
	published: &mut bool,
	linger: Duration,
) -> Result<moq_rtsp::End, Failure> {
	// Each run is a new route under a fresh identity, so a restart replaces the last run.
	let route = target
		.origin
		.route(&target.name, moq_net::origin::RouteOptions::hidden())
		.context("failed to create broadcast")
		.map_err(Failure::Local)?;
	// One clock, fixed before any session, which every session shifts onto.
	let clock = moq_mux::Clock::new();
	let config = target.ingest.catalog().with_clock(clock.clone());
	let mut catalog = moq_mux::catalog::Producer::new(&mut route.broadcast().clone(), config)
		.map_err(|err| Failure::Local(err.into()))?;
	// Taken before the announce, so a reader's lookup of a listed track always finds a handler.
	let mut requests = route.broadcast().requests();

	let run = Run {
		catalog: catalog.clone(),
		clock,
		max_age: target.ingest.max_age,
		linger,
		pool: route.broadcast().info().pool.clone(),
		descriptions: told.descriptions.as_ref(),
		serving: told.serving.as_ref(),
		listed: Mutex::default(),
	};
	let session = |label, source, main| Session {
		label,
		source,
		main,
		leases: watch::Sender::new(0),
		open: watch::Sender::new(None),
		unheard: watch::Sender::new(false),
	};
	// The camera's own session and the sound's, listed before the announce; then the sizes.
	let mut sessions = vec![session("main", main, true)];
	sessions.extend(audio.map(|audio| session(&audio.name, audio, false)));
	let own = sessions.len();
	sessions.extend(sizes.iter().map(|size| session(&size.name, size, false)));
	let unheard = audio.map(|_| sessions[1].unheard.subscribe());

	// The camera's own session and the sound's, from the start; the sound's ends the run only when
	// its pictures change, never on a final error.
	let first = async {
		let pulls = sessions[..own].iter().enumerate();
		let mut pulls: futures::stream::FuturesUnordered<_> =
			pulls.map(|(index, session)| run.session(index, session)).collect();
		match pulls.next().await {
			Some(end) => end,
			None => std::future::pending().await,
		}
	};

	// A relay asks for a broadcast's tracks the moment it is announced, so wait for the camera's
	// own picture and its sound to be listed; then list the sizes beside them.
	let rest = async {
		if !crate::ladder::first_listing(&catalog, unheard).await? {
			return std::future::pending().await;
		}
		route.announce().context("failed to announce broadcast")?;
		tracing::info!(name = %target.name, identity = %route.identity(), "publishing RTSP broadcast, pulled on demand");
		*published = true;
		Ok::<_, anyhow::Error>(())
	};
	let rest = async {
		rest.await.map_err(Failure::Local)?;
		let pulls = sessions.iter().enumerate().skip(own);
		let mut pulls: futures::stream::FuturesUnordered<_> =
			pulls.map(|(index, session)| run.session(index, session)).collect();
		match pulls.next().await {
			Some(end) => end,
			None => std::future::pending().await,
		}
	};

	let end = tokio::select! {
		end = first => end,
		end = rest => end,
		() = run.serve(&mut requests, &sessions) => Ok(moq_rtsp::End::Closed),
	};
	let finished = match &end {
		Ok(_) => catalog.finish(),
		Err(_) => {
			drop(catalog);
			Ok(())
		}
	};
	route.broadcast().close();
	finished.map_err(|err| Failure::Local(err.into()))?;
	end
}

impl Run<'_> {
	fn listed(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Listed>> {
		self.listed.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// Keep `session` open while it is leased, pulling it again with backoff while it fails,
	/// returning only when the run has to end: its pictures changed, or it is the camera's own
	/// session and cannot be pulled at all.
	async fn session(&self, index: usize, session: &Session<'_>) -> Result<moq_rtsp::End, Failure> {
		let label = session.label;
		let mut leases = session.leases.subscribe();
		let mut described = self.described(index, session).await?;
		// The probe: a session nobody describes is pulled once, until the catalog lists its tracks.
		let mut probe = described.is_none().then(|| Lease::new(&session.leases));
		let mut backoff = BACKOFF_INITIAL;
		let mut epoch = 0;
		loop {
			tokio::select! {
				biased;
				() = leased(&mut leases, true) => {}
				// Only while it is closed: an open session says itself what it sends.
				changed = self.redescribed(session, described.as_ref()) => {
					if !matches!(self.believe(index, session, &changed)?, Listing::Same) {
						tracing::info!(session = %label, "the camera describes other pictures; restarting the broadcast");
						return Ok(moq_rtsp::End::Jumped);
					}
					described = Some(changed);
					continue;
				}
			}
			epoch += 1;
			let mut listed = false;
			tracing::info!(session = %label, "RTSP session connecting");
			let outcome = self
				.connected(index, session, epoch, &mut leases, &mut probe, &mut listed)
				.await;
			// Its readers wait for the next connection.
			session.open.send_replace(None);
			if listed {
				backoff = BACKOFF_INITIAL;
			}
			if !listed {
				session.unheard.send_replace(true);
			}
			match outcome? {
				Outcome::Unwanted => {
					tracing::info!(session = %label, "RTSP session closed, nobody is watching it");
					continue;
				}
				Outcome::Changed => {
					// The next run sees for itself, or it would list the same again.
					if let (Some(descriptions), Some(described)) = (self.descriptions, described) {
						tracing::warn!(session = %label, "the camera sends other than it was described to");
						descriptions.refuse(&session.source.url, described);
					}
					tracing::warn!(session = %label, "the camera's pictures changed; restarting the broadcast");
					return Ok(moq_rtsp::End::Jumped);
				}
				// A new session lands on the run's clock by wall time, after the last one, so only
				// this session restarts.
				Outcome::Ended(Ok(moq_rtsp::End::Jumped)) if listed => {
					tracing::warn!(session = %label, "RTSP timeline jumped; pulling the session again");
					continue;
				}
				Outcome::Ended(Ok(_)) => tracing::info!(session = %label, "RTSP session ended"),
				Outcome::Ended(Err(err)) if err.is_final() && session.main => return Err(Failure::Session(err)),
				Outcome::Ended(Err(err)) if err.is_final() => {
					tracing::warn!(session = %label, "camera session cannot be pulled; its tracks are unserved until the next run: {err}");
					drop(probe);
					return std::future::pending().await;
				}
				Outcome::Taken(name) => {
					tracing::warn!(session = %label, track = %name, "camera size is the name of another picture; not publishing it");
					drop(probe);
					return std::future::pending().await;
				}
				Outcome::Ended(Err(err)) => tracing::warn!(session = %label, "RTSP session failed: {err}"),
			}
			tracing::info!(session = %label, ?backoff, "RTSP reconnecting");
			kio::clock::sleep(backoff).await;
			backoff = (backoff * 2).min(BACKOFF_MAX);
		}
	}

	/// Pull `session` once into a private broadcast, until it ends or nobody holds it, listing its
	/// tracks in the announced catalog and handing the broadcast to the session's readers once its
	/// own catalog lists them, setting `listed` then.
	async fn connected(
		&self,
		index: usize,
		session: &Session<'_>,
		epoch: u64,
		leases: &mut watch::Receiver<usize>,
		probe: &mut Option<Lease<'_>>,
		listed: &mut bool,
	) -> Result<Outcome, Failure> {
		// In the announced broadcast's cache: a pool of its own is swept by nobody, so the session
		// would keep everything the camera sent for as long as it stays open.
		let mut info = moq_net::broadcast::Info::new();
		info.pool = self.pool.clone();
		let mut broadcast = info.produce();
		// On the run's clock, so the session's frames land where the announced catalog says. Without
		// the report and the uplink's allocator, which are the announced broadcast's.
		let config = moq_mux::catalog::Config::default()
			.with_max_age(self.max_age)
			.with_clock(self.clock.clone());
		let catalog =
			moq_mux::catalog::Producer::new(&mut broadcast, config).map_err(|err| Failure::Local(err.into()))?;

		let follow = async {
			let mut updates = catalog.consume()?;
			while let Some(snapshot) = updates.next().await? {
				match self.list(index, session.main, &broadcast, &snapshot).await? {
					Listing::Same => {}
					Listing::Changed => return Ok(Outcome::Changed),
					Listing::Taken(name) => return Ok(Outcome::Taken(name)),
				}
				if !*listed {
					*listed = true;
					session.open.send_replace(Some(Source {
						epoch,
						broadcast: broadcast.consume(),
					}));
					// Listed: the probe is over, and the session closes unless a reader holds it.
					probe.take();
				}
			}
			std::future::pending::<anyhow::Result<Outcome>>().await
		};

		tokio::select! {
			// The pull first: as it ends it takes its entries out of its catalog, which is the
			// session ending, not its pictures changing.
			biased;
			end = session.source.client.pull(&broadcast, &catalog) => Ok(Outcome::Ended(end)),
			outcome = follow => outcome.map_err(Failure::Local),
			() = leased(leases, false) => Ok(Outcome::Unwanted),
		}
	}

	/// Write what session `index`'s catalog `pulled` lists into the announced catalog: its tracks
	/// the first time, and afterwards only what it measures of them.
	async fn list(
		&self,
		index: usize,
		main: bool,
		source: &moq_net::broadcast::Producer,
		pulled: &moq_json::Timed<Catalog>,
	) -> anyhow::Result<Listing> {
		let names = || {
			let video = pulled.value.video.renditions.keys();
			video.chain(pulled.value.audio.renditions.keys())
		};
		// A track is accepted with the info its session made it with.
		let mut infos = BTreeMap::new();
		for name in names() {
			if !self.listed().contains_key(name) {
				let info = source.consume().track(name)?.info().await?;
				infos.insert(name.clone(), info);
			}
		}
		self.enlist(index, main, &pulled.value, Some(pulled.at), infos)
	}

	/// List session `index` by its description, once the agent has said whether it has one: `None`
	/// when it has none, or none that can be listed, and the session has to be pulled to see.
	async fn described(&self, index: usize, session: &Session<'_>) -> Result<Option<Description>, Failure> {
		let Some(descriptions) = self.descriptions else {
			return Ok(None);
		};
		let Some(description) = descriptions.of(&session.source.url).await else {
			tracing::info!(session = %session.label, "no description of the session; pulling it once to list it");
			return Ok(None);
		};
		match self.believe(index, session, &description) {
			Ok(Listing::Same) => Ok(Some(description)),
			Ok(Listing::Changed) => Ok(None),
			// As a session pulled to see would be: it cannot be published beside the one that has its name.
			Ok(Listing::Taken(name)) => {
				tracing::warn!(session = %session.label, track = %name, "camera size is the name of another picture; not publishing it");
				session.unheard.send_replace(true);
				std::future::pending().await
			}
			Err(Failure::Local(err)) => {
				tracing::warn!(session = %session.label, "the session's description cannot be listed; pulling it once: {err:#}");
				Ok(None)
			}
			Err(err) => Err(err),
		}
	}

	/// The session's next description, while it is listed by `known`; never for one that is not.
	async fn redescribed(&self, session: &Session<'_>, known: Option<&Description>) -> Description {
		match (self.descriptions, known) {
			(Some(descriptions), Some(known)) => descriptions.changed(&session.source.url, known).await,
			_ => std::future::pending().await,
		}
	}

	/// List what `description` says session `index` would send, as its importer would once pulled.
	fn believe(&self, index: usize, session: &Session<'_>, description: &Description) -> Result<Listing, Failure> {
		let list = || {
			let mut catalog = Catalog::default();
			let mut infos = BTreeMap::new();
			// The sound's own session never asks for a picture, as a size's never asks for a sound.
			if session.source.picture
				&& let Some(mut video) = description.video()?
			{
				video.preference = session.source.preference;
				let name = match (session.main, video.coded_width, video.coded_height) {
					(true, Some(width), Some(height)) if width > 0 && height > 0 => {
						format!("video/{}p", width.min(height))
					}
					_ => session.source.name.clone(),
				};
				infos.insert(name.clone(), self.catalog.track_info(hang::catalog::PRIORITY.video));
				catalog.video.renditions.insert(name, video);
			}
			// A size's sound is never asked for: the camera's own session, or the sound's, carries it.
			if session.source.sound
				&& let Some(audio) = description.audio()?
			{
				infos.insert(
					MAIN_AUDIO.to_string(),
					self.catalog.track_info(hang::catalog::PRIORITY.audio),
				);
				catalog.audio.renditions.insert(MAIN_AUDIO.to_string(), audio);
			}
			anyhow::ensure!(!infos.is_empty(), "it describes no picture or sound");
			self.enlist(index, session.main, &catalog, None, infos)
		};
		list().map_err(Failure::Local)
	}

	/// List `pulled`, what session `index` sends, whose tracks not listed yet are accepted with
	/// `infos`, at its catalog frame `at`, or now.
	fn enlist(
		&self,
		index: usize,
		main: bool,
		pulled: &Catalog,
		at: Option<moq_net::Timestamp>,
		infos: BTreeMap<String, moq_net::track::Info>,
	) -> anyhow::Result<Listing> {
		let names = pulled.video.renditions.keys().chain(pulled.audio.renditions.keys());
		let mut listed = self.listed();
		let mine: BTreeSet<&String> = listed
			.iter()
			.filter(|(_, track)| track.session == index)
			.map(|(name, _)| name)
			.collect();
		let names: BTreeSet<&String> = names.collect();
		if !mine.is_empty() && mine != names {
			return Ok(Listing::Changed);
		}
		if let Some(taken) = names
			.iter()
			.find(|name| listed.get(**name).is_some_and(|track| track.session != index))
		{
			return Ok(Listing::Taken((*taken).clone()));
		}
		let Some(edit) = Edit::new(&self.catalog.snapshot(), pulled, main) else {
			return Ok(Listing::Changed);
		};

		if !edit.is_empty() {
			let (mut catalog, mut now) = (self.catalog.clone(), self.catalog.clone());
			// At the frame the session's own catalog changed on, or now when the announced catalog
			// has passed it, as another session's change may have.
			let mut guard = match catalog.modify(at) {
				Ok(guard) => guard,
				Err(_) => now.modify(None)?,
			};
			edit.apply(&mut guard);
			guard.commit()?;
		}
		for (name, info) in infos {
			let video = pulled.video.renditions.contains_key(&name);
			// One listed already keeps how far it was copied.
			listed.entry(name).or_insert_with_key(|name| {
				tracing::info!(track = %name, "camera track listed");
				Listed {
					session: index,
					video,
					info,
					copied: None,
				}
			});
		}
		Ok(Listing::Same)
	}

	/// Serve the tracks readers ask for, until the broadcast closes.
	async fn serve(&self, requests: &mut moq_net::broadcast::Requests, sessions: &[Session<'_>]) {
		let mut serving = futures::stream::FuturesUnordered::new();
		loop {
			tokio::select! {
				request = requests.requested_track() => {
					// The broadcast closed: nothing is left to serve.
					let Ok(request) = request else { return };
					let track = self
						.listed()
						.get(request.name())
						.map(|track| (track.session, track.info.clone()));
					// conservation.tv: a track the agent doesn't let it serve is as good as unlisted.
					let allowed = self.serving.is_none_or(|allowed| allowed.allows(request.name()));
					match track {
						Some((session, info)) if allowed => serving.push(self.track(&sessions[session], request, info)),
						Some(_) => {
							tracing::info!(track = %request.name(), "camera picture asked for, but not served");
							request.reject(moq_net::Error::Stream(moq_net::StreamError::NotFound));
						}
						None => request.reject(moq_net::Error::Stream(moq_net::StreamError::NotFound)),
					}
				}
				Some(()) = serving.next() => {}
			}
		}
	}

	/// Serve one track a reader asked for: hold its session open and copy the session's groups into
	/// it, until nobody has wanted it for [`LINGER`].
	async fn track(&self, session: &Session<'_>, request: moq_net::track::Request, info: moq_net::track::Info) {
		let name = request.name().to_string();
		let asked = kio::clock::now();
		let _lease = Lease::new(&session.leases);
		let out = request.accept(info);
		tracing::info!(track = %name, session = %session.label, "camera picture asked for");
		tokio::select! {
			() = unwatched(out.demand(), self.linger) => tracing::info!(track = %name, "camera picture no longer watched"),
			() = unserved(self.serving, &name) => tracing::info!(track = %name, "camera picture no longer served"),
			() = self.feed(session, &name, &out, asked) => {}
		}
		// Dropped unfinished: the track has not ended, and the next reader asks for it again.
	}

	/// Copy each connection of `session` into `out` in turn, returning only once `out` is closed.
	async fn feed(
		&self,
		session: &Session<'_>,
		name: &str,
		out: &moq_net::track::Producer,
		asked: kio::clock::Instant,
	) {
		let mut sources = session.open.subscribe();
		let mut first = Some(asked);
		loop {
			let Some(source) = connection(&mut sources, None).await else {
				continue;
			};
			tokio::select! {
				copied = self.copy(&source.broadcast, name, out, &mut first) => {
					if out.is_closed() {
						return;
					}
					if let Err(err) = copied {
						tracing::debug!(track = %name, "camera picture's session stopped: {err:#}");
					}
					// Its track ended with the session: wait for the next connection.
					connection(&mut sources, Some(source.epoch)).await;
				}
				_ = connection(&mut sources, Some(source.epoch)) => {}
			}
		}
	}

	/// Copy the groups of `source`'s track `name` into `out` as they are written, each under its own
	/// start, until the track ends.
	async fn copy(
		&self,
		source: &moq_net::broadcast::Consumer,
		name: &str,
		out: &moq_net::track::Producer,
		first: &mut Option<kio::clock::Instant>,
	) -> anyhow::Result<()> {
		// From the group being written, and every group after it.
		let live = moq_net::track::Start::Live {
			min: Some(Duration::ZERO),
			max: None,
		};
		let mut track = source
			.track(name)?
			.subscribe(moq_net::track::Subscription::from(live))
			.await?;
		let video = self.listed().get(name).is_some_and(|track| track.video);
		while let Some(mut group) = track.recv_group().await? {
			// A start never repeats: what an earlier copy took, whole or not, is not taken again.
			if self
				.listed()
				.get(name)
				.is_some_and(|track| track.copied >= Some(group.start))
			{
				continue;
			}
			// A read's error is its group's alone.
			let Ok(Some(frame)) = group.read_frame().await else {
				continue;
			};
			let bytes = frame.payload.len();
			let mut open = match out.append_group(frame) {
				Ok(group) => Open(Some(group)),
				// At or before a group the track kept from its last producer.
				Err(moq_net::Error::Stream(moq_net::StreamError::TimestampMismatch) | moq_net::Error::Skipped) => {
					continue;
				}
				Err(err) => return Err(err.into()),
			};
			if let Some(track) = self.listed().get_mut(name) {
				track.copied = Some(group.start);
			}
			// The session's own catalog counts what it pulls; the report is the announced one's.
			self.catalog.count(name, bytes, video);
			if let Some(asked) = first.take() {
				tracing::info!(track = %name, after = ?asked.elapsed(), "camera picture's first frame published");
			}
			loop {
				match group.read_frame().await {
					Ok(Some(frame)) => {
						let bytes = frame.payload.len();
						open.writer().write_frame(frame)?;
						self.catalog.count(name, bytes, false);
					}
					Ok(None) => {
						open.finish(group.end())?;
						break;
					}
					// Cut short at the source: `open` ends it where it stands.
					Err(_) => break,
				}
			}
		}
		Ok(())
	}
}

/// The group a copy is writing. Dropped while open, as when its track stops being served or its
/// session closes, it ends where it stands without saying it is whole, rather than cancelling the
/// frames a reader already has.
struct Open(Option<moq_net::group::Producer>);

impl Open {
	fn writer(&mut self) -> &mut moq_net::group::Producer {
		self.0.as_mut().expect("an open group")
	}

	/// End it as its source ended: whole at `end`, or without one.
	fn finish(mut self, end: Option<u64>) -> moq_net::Result<()> {
		let group = self.0.take().expect("an open group");
		match end {
			Some(end) => drop(group.finish_at(end)?),
			None => drop(group.finish()?),
		}
		Ok(())
	}
}

impl Drop for Open {
	fn drop(&mut self) {
		if let Some(group) = self.0.take() {
			let _ = group.finish();
		}
	}
}

/// Resolve once nobody has wanted the track for `linger`, or it closed.
async fn unwatched(mut demand: moq_net::track::Demand, linger: Duration) {
	loop {
		loop {
			match demand.wanted_changed().await {
				Ok(true) => continue,
				Ok(false) => break,
				Err(_) => return,
			}
		}
		tokio::select! {
			() = kio::clock::sleep(linger) => return,
			wanted = demand.wanted_changed() => if wanted.is_err() {
				return;
			},
		}
	}
}

/// What a session's catalog adds to or changes in the announced one.
#[derive(Debug, Default, PartialEq)]
struct Edit {
	video: BTreeMap<String, VideoConfig>,
	audio: BTreeMap<String, AudioConfig>,
	interval: Option<Duration>,
}

impl Edit {
	/// The entries `pulled`, a session's catalog, adds to `listed`, the announced one, or measures
	/// anew in it; `None` when a picture it lists is no longer the one `listed` describes. The
	/// camera's own session (`main`) also declares the join interval, once.
	fn new(listed: &Catalog, pulled: &Catalog, main: bool) -> Option<Self> {
		let mut edit = Self::default();
		for (name, config) in &pulled.video.renditions {
			let config = match listed.video.renditions.get(name) {
				Some(listed) => video(listed, config)?,
				None => config.clone(),
			};
			if listed.video.renditions.get(name) != Some(&config) {
				edit.video.insert(name.clone(), config);
			}
		}
		for (name, config) in &pulled.audio.renditions {
			let config = match listed.audio.renditions.get(name) {
				Some(listed) => audio(listed, config)?,
				None => config.clone(),
			};
			if listed.audio.renditions.get(name) != Some(&config) {
				edit.audio.insert(name.clone(), config);
			}
		}
		if main && listed.sync.interval.is_none() {
			edit.interval = pulled.sync.interval;
		}
		Some(edit)
	}

	fn is_empty(&self) -> bool {
		self.video.is_empty() && self.audio.is_empty() && self.interval.is_none()
	}

	fn apply(self, catalog: &mut Catalog) {
		catalog.video.renditions.extend(self.video);
		catalog.audio.renditions.extend(self.audio);
		if self.interval.is_some() {
			catalog.sync.interval = self.interval;
		}
	}
}

/// `pulled`, a video entry a session lists again, keeping what `listed` measured where the new
/// session has not measured it yet; `None` when it is another picture than `listed`.
///
/// A session measures its bitrate, frame rate, jitter and delay as it runs, so those may differ
/// and are absent when it starts; everything else describes the picture.
fn video(listed: &VideoConfig, pulled: &VideoConfig) -> Option<VideoConfig> {
	let mut merged = pulled.clone();
	merged.bitrate = pulled.bitrate.or(listed.bitrate);
	merged.framerate = pulled.framerate.or(listed.framerate);
	merged.jitter = pulled.jitter.or(listed.jitter);
	merged.delay = pulled.delay.or(listed.delay);

	let mut same = merged.clone();
	same.bitrate = listed.bitrate;
	same.framerate = listed.framerate;
	same.jitter = listed.jitter;
	same.delay = listed.delay;
	(same == *listed).then_some(merged)
}

/// [`video`] for a sound: a session measures its bitrate, its jitter, and its delay behind the picture.
fn audio(listed: &AudioConfig, pulled: &AudioConfig) -> Option<AudioConfig> {
	let mut merged = pulled.clone();
	merged.bitrate = pulled.bitrate.or(listed.bitrate);
	merged.jitter = pulled.jitter.or(listed.jitter);
	merged.delay = pulled.delay.or(listed.delay);

	let mut same = merged.clone();
	same.bitrate = listed.bitrate;
	same.jitter = listed.jitter;
	same.delay = listed.delay;
	(same == *listed).then_some(merged)
}

#[cfg(test)]
pub(crate) mod tests {
	use moq_rtsp::fake::{self, Media, Server};

	use super::*;

	const WAIT: Duration = Duration::from_secs(10);
	/// A linger short enough to wait out.
	const SHORT: Duration = Duration::from_millis(200);

	pub(crate) async fn within<T>(what: &str, step: impl Future<Output = T>) -> T {
		match kio::clock::timeout(WAIT, step).await {
			Ok(out) => out,
			Err(_) => panic!("{what} timed out"),
		}
	}

	/// The wall clock now as an NTP timestamp, for a sender report that places a session at once.
	pub(crate) fn ntp_now() -> u64 {
		let unix = kio::clock::wall().saturating_duration_since(kio::clock::Wall::UNIX_EPOCH);
		((unix.as_secs() + 2_208_988_800) << 32) | ((u64::from(unix.subsec_micros()) << 32) / 1_000_000)
	}

	/// Answer `server`'s next session and send it a reported keyframe, and a reported sound frame
	/// when it has sound, so its catalog goes out without the report wait.
	pub(crate) async fn keyframe(server: &Server, sound: bool) -> fake::Session {
		let mut session = within("PLAY", server.accept(0)).await;
		session.report(0, 0, ntp_now()).await;
		if sound {
			session.report(1, 0, ntp_now()).await;
		}
		session.video(0, 0, &[fake::H264_IDR]).await;
		if sound {
			session.aac(1, 0, b"sound").await;
		}
		session
	}

	/// Answer `server`'s next session, one of sound alone, and send it a reported sound frame.
	pub(crate) async fn sound(server: &Server) -> fake::Session {
		let mut session = within("PLAY", server.accept(0)).await;
		session.report(0, 0, ntp_now()).await;
		session.aac(0, 0, b"sound").await;
		session
	}

	/// Whether `server` is dialed within a moment.
	pub(crate) async fn dialed(server: &Server) -> bool {
		kio::clock::timeout(Duration::from_millis(300), server.accept(0))
			.await
			.is_ok()
	}

	fn client(server: &Server, tracks: moq_rtsp::Tracks) -> moq_rtsp::Client {
		let mut config = moq_rtsp::Config::default();
		config.tracks = tracks;
		moq_rtsp::Client::new(server.url(), config).unwrap()
	}

	/// Each session is pulled once to list its tracks and then closed; a reader of one track opens
	/// only the session carrying it, which closes once the reader is gone, and the next reader's
	/// session continues the track with later groups.
	#[tokio::test]
	async fn a_session_is_open_only_while_its_track_is_watched() {
		kio::clock::host_time(); // real RTSP sockets, and the linger is real time
		let main = Server::bind(vec![Media::H264 { sprop: true }, Media::Aac]).await;
		let size = Server::bind(vec![Media::H264 { sprop: true }]).await;

		let origin = moq_tokio::origin::spawn();
		let consumer = origin.consume();
		let mut announced = consumer.announced();
		let target = ImportTarget {
			origin,
			name: "camera".to_string(),
			ingest: moq_mux::Ingest::default(),
		};
		let mut tracks = moq_rtsp::Tracks::default();
		tracks.video = moq_rtsp::VideoName::ShortSide("video/source".to_string());
		tracks.audio = Some("audio/source".to_string());
		let pulled = crate::ladder::Size {
			name: "video/source".to_string(),
			url: main.url(),
			client: client(&main, tracks),
			preference: 0,
			picture: true,
			sound: true,
		};
		let mut tracks = moq_rtsp::Tracks::default();
		tracks.video = moq_rtsp::VideoName::Named("video/90p".to_string());
		tracks.mute = true;
		let sizes = vec![crate::ladder::Size {
			name: "video/90p".to_string(),
			url: size.url(),
			client: client(&size, tracks),
			preference: 0,
			picture: true,
			sound: false,
		}];
		let run = tokio::spawn(async move {
			let mut published = false;
			run_lingering(&target, &pulled, None, &sizes, &Told::default(), &mut published, SHORT)
				.await
				.map_err(|_| ())
		});

		// The probes: the camera's own session, announced once listed, then the size.
		let _probe = keyframe(&main, true).await;
		within("the announce", announced.next()).await.expect("announced");
		let broadcast = within("the broadcast", consumer.request("camera", None)).await.unwrap();
		let mut catalogs = within("the catalog", hang::catalog::Catalog::<()>::subscribe(&broadcast))
			.await
			.unwrap();
		let first = within("the first catalog", catalogs.next())
			.await
			.unwrap()
			.unwrap()
			.value;
		assert!(first.video.renditions.contains_key("video/240p"), "{first:?}");
		assert!(first.audio.renditions.contains_key("audio/source"), "{first:?}");
		let _probe = keyframe(&size, false).await;
		within("the size to be listed", async {
			while !catalogs
				.next()
				.await
				.unwrap()
				.unwrap()
				.value
				.video
				.renditions
				.contains_key("video/90p")
			{}
		})
		.await;

		// Listed and unwatched: no session is opened again.
		assert!(!dialed(&main).await, "the camera's own session is pulled unwatched");
		assert!(!dialed(&size).await, "the size is pulled unwatched");

		// A reader of the size opens the size's session, and only it.
		let track = broadcast.track("video/90p").unwrap();
		let mut reader = within("the size's track", track.subscribe(None)).await.unwrap();
		let mut session = keyframe(&size, false).await;
		assert!(!dialed(&main).await, "the camera's own session is pulled for a size");
		let mut group = within("the size's group", reader.recv_group()).await.unwrap().unwrap();
		let start = group.start;
		within("the keyframe", group.read_frame()).await.unwrap().unwrap();
		session.video(0, 3000, &[fake::H264_SLICE]).await;
		within("the next frame", group.read_frame()).await.unwrap().unwrap();

		// The reader leaves: the session closes after the linger, so the next reader's opens anew,
		// continuing the track past what the last session published.
		drop((group, reader));
		kio::clock::sleep(SHORT * 3).await;
		let mut reader = within("the size's track again", track.subscribe(None)).await.unwrap();
		let _session = keyframe(&size, false).await;
		let group = within("the size's group again", reader.recv_group())
			.await
			.unwrap()
			.unwrap();
		assert!(group.start > start, "{} after {start}", group.start);
		assert!(!dialed(&main).await, "the camera's own session is pulled for a size");

		// The camera's own session carries its sound: a reader of the sound alone opens it.
		let sound = broadcast.track("audio/source").unwrap();
		let mut reader = within("the sound's track", sound.subscribe(None)).await.unwrap();
		let _session = keyframe(&main, true).await;
		within("the sound's group", reader.recv_group()).await.unwrap().unwrap();

		run.abort();
	}

	/// An open session holds only what the origin's cache keeps, not everything the camera has sent.
	#[tokio::test]
	async fn an_open_session_drops_what_the_cache_expires() {
		const FRAME: usize = 10_000;
		const FRAMES: u32 = 40;
		kio::clock::host_time(); // real RTSP sockets, and the expiry is real time
		let server = Server::bind(vec![Media::H264 { sprop: true }]).await;
		let mut config = moq_net::origin::Config::default();
		config.pool = moq_net::cache::Pool::new(moq_net::cache::Config::default().with_expiry(SHORT));
		let origin = moq_tokio::origin::spawn_config(config);
		let route = origin.route("camera", moq_net::origin::RouteOptions::hidden()).unwrap();
		let clock = moq_mux::Clock::new();
		let config = moq_mux::catalog::Config::default().with_clock(clock.clone());
		let run = Run {
			catalog: moq_mux::catalog::Producer::new(&mut route.broadcast().clone(), config).unwrap(),
			clock,
			max_age: None,
			linger: SHORT,
			pool: route.broadcast().info().pool.clone(),
			descriptions: None,
			serving: None,
			listed: Mutex::default(),
		};
		let source = crate::ladder::Size::main(server.url(), true).unwrap();
		let session = Session {
			label: "main",
			source: &source,
			main: true,
			leases: watch::Sender::new(0),
			open: watch::Sender::new(None),
			unheard: watch::Sender::new(false),
		};
		let _lease = Lease::new(&session.leases);
		let mut leases = session.leases.subscribe();
		let mut open = session.open.subscribe();
		let (mut probe, mut listed) = (None, false);

		let camera = async {
			let mut camera = keyframe(&server, false).await;
			let source = within("the session to open", connection(&mut open, None))
				.await
				.unwrap();
			let mut idr = fake::H264_IDR.to_vec();
			idr.resize(FRAME, 0xff);
			for frame in 1..=FRAMES {
				camera.video(0, frame * 4500, &[&idr]).await;
				kio::clock::sleep(Duration::from_millis(50)).await;
			}
			// What a live track pins, its newest group and room for it, is never dropped.
			let pool = &source.broadcast.info().pool;
			pool.used() - pool.pinned()
		};
		let idle = tokio::select! {
			idle = camera => idle,
			_ = run.connected(0, &session, 1, &mut leases, &mut probe, &mut listed) => panic!("the session ended"),
		};
		let sent = u64::from(FRAMES) * FRAME as u64;
		assert!(idle > 0, "the session cached nothing");
		assert!(idle < sent / 2, "{idle} of the {sent} bytes sent are still held");
	}

	/// The camera's own session muted, its sound from a `--camera-audio`, and a size, run on demand.
	fn with_sound(
		main: &Server,
		audio: &Server,
		size: &Server,
	) -> (
		moq_net::origin::Consumer,
		tokio::task::JoinHandle<Result<moq_rtsp::End, ()>>,
	) {
		let origin = moq_tokio::origin::spawn();
		let consumer = origin.consume();
		let target = ImportTarget {
			origin,
			name: "camera".to_string(),
			ingest: moq_mux::Ingest::default(),
		};
		let pulled = crate::ladder::Size::main(main.url(), true).unwrap();
		let audio = crate::ladder::Size::sound(audio.url()).unwrap();
		let mut tracks = moq_rtsp::Tracks::default();
		tracks.video = moq_rtsp::VideoName::Named("video/90p".to_string());
		tracks.mute = true;
		let sizes = vec![crate::ladder::Size {
			name: "video/90p".to_string(),
			url: size.url(),
			client: client(size, tracks),
			preference: 0,
			picture: true,
			sound: false,
		}];
		let run = tokio::spawn(async move {
			let mut published = false;
			run_lingering(
				&target,
				&pulled,
				Some(&audio),
				&sizes,
				&Told::default(),
				&mut published,
				SHORT,
			)
			.await
			.map_err(|_| ())
		});
		(consumer, run)
	}

	/// With `--camera-audio`, the announce waits for the sound beside the camera's own picture, and
	/// each is its own session: a reader of the sound opens only the sound's, and a reader of the
	/// picture only the camera's own, which no longer carries the sound.
	#[tokio::test]
	async fn a_sound_of_its_own_is_open_only_while_the_sound_is_watched() {
		kio::clock::host_time(); // real RTSP sockets, and the linger is real time
		let main = Server::bind(vec![Media::H264 { sprop: true }, Media::Aac]).await;
		let audio = Server::bind(vec![Media::Aac]).await;
		let size = Server::bind(vec![Media::H264 { sprop: true }]).await;
		let (consumer, run) = with_sound(&main, &audio, &size);
		let mut announced = consumer.announced();

		// The probes: the camera's own picture alone is not announced; with the sound it is.
		let _probe = keyframe(&main, false).await;
		assert!(
			kio::clock::timeout(Duration::from_millis(300), announced.next())
				.await
				.is_err(),
			"announced before the sound was listed"
		);
		let _probe = sound(&audio).await;
		within("the announce", announced.next()).await.expect("announced");
		let broadcast = within("the broadcast", consumer.request("camera", None)).await.unwrap();
		let mut catalogs = within("the catalog", hang::catalog::Catalog::<()>::subscribe(&broadcast))
			.await
			.unwrap();
		let first = within("the first catalog", catalogs.next())
			.await
			.unwrap()
			.unwrap()
			.value;
		assert!(first.video.renditions.contains_key("video/240p"), "{first:?}");
		assert_eq!(
			first.audio.renditions.keys().collect::<Vec<_>>(),
			["audio/source"],
			"{first:?}"
		);
		let _probe = keyframe(&size, false).await;

		// Listed and unwatched: nothing is opened again.
		assert!(!dialed(&main).await, "the camera's own session is pulled unwatched");
		assert!(!dialed(&audio).await, "the sound is pulled unwatched");

		// A reader of the sound opens the sound's session, and only it.
		let track = broadcast.track("audio/source").unwrap();
		let mut reader = within("the sound's track", track.subscribe(None)).await.unwrap();
		let _session = sound(&audio).await;
		assert!(!dialed(&main).await, "the camera's own session is pulled for its sound");
		within("the sound's group", reader.recv_group()).await.unwrap().unwrap();
		drop(reader);

		// A reader of the picture opens the camera's own session, and the sound's stays as it was.
		let track = broadcast.track("video/240p").unwrap();
		let mut reader = within("the picture's track", track.subscribe(None)).await.unwrap();
		let _session = keyframe(&main, false).await;
		within("the picture's group", reader.recv_group())
			.await
			.unwrap()
			.unwrap();
		kio::clock::sleep(SHORT * 3).await;
		assert!(!dialed(&audio).await, "the sound is pulled for the picture");

		run.abort();
	}

	/// A sound that cannot be pulled (here a session with no sound at all) stops holding the
	/// announce, and leaves the camera's picture served for the run.
	#[tokio::test]
	async fn a_sound_that_cannot_be_pulled_leaves_the_picture_served() {
		kio::clock::host_time(); // real RTSP sockets, and the linger is real time
		let main = Server::bind(vec![Media::H264 { sprop: true }, Media::Aac]).await;
		let audio = Server::bind(vec![Media::H264 { sprop: true }]).await;
		let size = Server::bind(vec![Media::H264 { sprop: true }]).await;
		let (consumer, run) = with_sound(&main, &audio, &size);
		let mut announced = consumer.announced();
		// The server answers DESCRIBE as it accepts; the pull is refused before it would PLAY.
		let _serving = tokio::spawn(async move { audio.accept(0).await });

		let _probe = keyframe(&main, false).await;
		within("the announce", announced.next()).await.expect("announced");
		let broadcast = within("the broadcast", consumer.request("camera", None)).await.unwrap();
		let mut catalogs = within("the catalog", hang::catalog::Catalog::<()>::subscribe(&broadcast))
			.await
			.unwrap();
		let first = within("the first catalog", catalogs.next())
			.await
			.unwrap()
			.unwrap()
			.value;
		assert!(first.video.renditions.contains_key("video/240p"), "{first:?}");
		assert!(first.audio.renditions.is_empty(), "{first:?}");

		let track = broadcast.track("video/240p").unwrap();
		let mut reader = within("the picture's track", track.subscribe(None)).await.unwrap();
		let _session = keyframe(&main, false).await;
		within("the picture's group", reader.recv_group())
			.await
			.unwrap()
			.unwrap();
		assert!(!run.is_finished(), "the run ended with the sound");

		run.abort();
	}

	/// A `--camera-audio` the agent describes as a sound alone is listed with nothing pulled, beside
	/// the camera's own picture, which is pulled once to see.
	#[tokio::test]
	async fn a_described_sound_is_listed_without_being_pulled() {
		kio::clock::host_time(); // real RTSP sockets, and the linger is real time
		use base64::Engine as _;
		let main = Server::bind(vec![Media::H264 { sprop: true }, Media::Aac]).await;
		let audio = Server::bind(vec![Media::Aac]).await;
		let origin = moq_tokio::origin::spawn();
		let consumer = origin.consume();
		let mut announced = consumer.announced();
		let target = ImportTarget {
			origin,
			name: "camera".to_string(),
			ingest: moq_mux::Ingest::default(),
		};
		let pulled = crate::ladder::Size::main(main.url(), true).unwrap();
		let sound = crate::ladder::Size::sound(audio.url()).unwrap();
		// AAC-LC at 48 kHz in stereo.
		let config = base64::engine::general_purpose::STANDARD.encode([0x11, 0x90]);
		let described = serde_json::json!({
			main.url().as_str(): null,
			audio.url().as_str(): { "audio": { "codec": "aac", "config": config } },
		});
		let (_sender, sources) = watch::channel(Some(serde_json::from_value(described).unwrap()));
		let told = Told {
			descriptions: Some(Descriptions::new(sources)),
			..Told::default()
		};
		let run = tokio::spawn(async move {
			let mut published = false;
			run_lingering(&target, &pulled, Some(&sound), &[], &told, &mut published, SHORT)
				.await
				.map_err(|_| ())
		});

		let _probe = keyframe(&main, false).await;
		within("the announce", announced.next()).await.expect("announced");
		let broadcast = within("the broadcast", consumer.request("camera", None)).await.unwrap();
		let mut catalogs = within("the catalog", hang::catalog::Catalog::<()>::subscribe(&broadcast))
			.await
			.unwrap();
		let first = within("the first catalog", catalogs.next())
			.await
			.unwrap()
			.unwrap()
			.value;
		assert!(first.video.renditions.contains_key("video/240p"), "{first:?}");
		assert!(first.audio.renditions.contains_key("audio/source"), "{first:?}");
		assert!(!dialed(&audio).await, "a described sound is pulled unwatched");

		run.abort();
	}

	/// What a session measures of a sound as it plays does not make it another sound.
	#[test]
	fn a_measured_sound_is_the_same_sound() {
		let listed = AudioConfig::new(hang::catalog::AAC { profile: 2 }, 44_100, 1);
		let mut measured = listed.clone();
		measured.bitrate = Some(64_000);
		measured.jitter = Some(Duration::from_millis(23));
		measured.delay = Some(Duration::from_millis(40));
		assert_eq!(audio(&listed, &measured), Some(measured.clone()));
		assert_eq!(audio(&measured, &listed), Some(measured));

		let mut another = listed.clone();
		another.sample_rate = 48_000;
		assert_eq!(audio(&listed, &another), None);
	}

	/// A described session is listed with nothing pulled, and opens for its first reader; one that
	/// then sends another picture than it was described to ends the run, and is pulled to see after.
	#[tokio::test]
	async fn a_described_session_is_listed_without_being_pulled() {
		kio::clock::host_time(); // real RTSP sockets, and the linger is real time
		use base64::Engine as _;
		let main = Server::bind(vec![Media::H264 { sprop: true }]).await;
		let origin = moq_tokio::origin::spawn();
		let consumer = origin.consume();
		let target = ImportTarget {
			origin,
			name: "camera".to_string(),
			ingest: moq_mux::Ingest::default(),
		};
		let mut tracks = moq_rtsp::Tracks::default();
		tracks.video = moq_rtsp::VideoName::ShortSide("video/source".to_string());
		let pulled = crate::ladder::Size {
			name: "video/source".to_string(),
			url: main.url(),
			client: client(&main, tracks),
			preference: 0,
			picture: true,
			sound: true,
		};
		let described = |level: u8| -> crate::describe::Sources {
			let mut sps = fake::H264_SPS.to_vec();
			sps[3] = level;
			let config = [&[0, 0, 0, 1], &sps[..], &[0, 0, 0, 1], fake::H264_PPS].concat();
			let config = base64::engine::general_purpose::STANDARD.encode(config);
			let video = serde_json::json!({ "video": { "codec": "h264", "config": config } });
			serde_json::from_value(serde_json::json!({ main.url().as_str(): video })).unwrap()
		};
		let (sender, sources) = watch::channel(None);
		let told = Told {
			descriptions: Some(Descriptions::new(sources)),
			..Told::default()
		};
		let told = std::sync::Arc::new(told);

		let run = {
			let told = told.clone();
			tokio::spawn(async move {
				let mut published = false;
				run_lingering(&target, &pulled, None, &[], &told, &mut published, SHORT)
					.await
					.map_err(|_| ())
			})
		};
		assert!(!dialed(&main).await, "a session nobody has described yet is pulled");
		// The level is wrong, which only the session itself can say.
		let wrong = described(fake::H264_SPS[3] + 1);
		sender.send_replace(Some(wrong.clone()));
		let broadcast = within("the broadcast", async {
			loop {
				match consumer.request("camera", None).await {
					Ok(broadcast) => return broadcast,
					Err(_) => kio::clock::sleep(Duration::from_millis(20)).await,
				}
			}
		})
		.await;
		assert!(!dialed(&main).await, "a described session is pulled unwatched");

		let track = broadcast.track("video/240p").unwrap();
		let _reader = track.subscribe(None);
		let _session = keyframe(&main, false).await;
		let end = within("the run to end", run).await.unwrap();
		assert!(matches!(end, Ok(moq_rtsp::End::Jumped)), "{end:?}");
		// What was contradicted is not believed again; another description is.
		let url = main.url();
		let descriptions = told.descriptions.as_ref().unwrap();
		assert_eq!(descriptions.of(&url).await, None);
		sender.send_replace(Some(described(fake::H264_SPS[3])));
		assert!(descriptions.of(&url).await.is_some());
	}

	/// A catalog listing `video/720p` as `codec`, measured at `bitrate`.
	fn catalog(codec: &str, bitrate: Option<u64>) -> Catalog {
		let json = serde_json::json!({
			"video": { "renditions": { "video/720p": {
				"codec": codec, "codedWidth": 1280, "codedHeight": 720, "container": { "kind": "legacy" },
			} } },
			"audio": { "renditions": { "audio/source": {
				"codec": "mp4a.40.2", "sampleRate": 48000, "numberOfChannels": 2, "container": { "kind": "legacy" },
			} } },
		});
		let mut catalog: Catalog = serde_json::from_value(json).unwrap();
		catalog.video.renditions.get_mut("video/720p").unwrap().bitrate = bitrate;
		catalog
	}

	#[test]
	fn a_session_lists_its_tracks_the_first_time() {
		let pulled = catalog("avc3.640028", None);
		let edit = Edit::new(&Catalog::default(), &pulled, true).unwrap();
		let mut listed = Catalog::default();
		edit.apply(&mut listed);
		assert_eq!(listed.video.renditions, pulled.video.renditions);
		assert_eq!(listed.audio.renditions, pulled.audio.renditions);
	}

	#[test]
	fn a_session_pulled_again_keeps_what_was_measured() {
		let listed = catalog("avc3.640028", Some(3_000_000));
		// A new session has measured nothing yet: the entry stays as it is.
		let edit = Edit::new(&listed, &catalog("avc3.640028", None), true).unwrap();
		assert!(edit.is_empty(), "{edit:?}");
		// Once it measures, the entry follows.
		let edit = Edit::new(&listed, &catalog("avc3.640028", Some(2_500_000)), true).unwrap();
		assert_eq!(edit.video["video/720p"].bitrate, Some(2_500_000));
		assert!(edit.audio.is_empty());
	}

	#[test]
	fn a_session_pulled_again_as_another_picture_is_refused() {
		let listed = catalog("avc3.640028", Some(3_000_000));
		assert_eq!(Edit::new(&listed, &catalog("avc3.64001f", None), true), None);
		let mut sound = catalog("avc3.640028", None);
		sound.audio.renditions.get_mut("audio/source").unwrap().sample_rate = 16_000;
		assert_eq!(Edit::new(&listed, &sound, true), None);
	}

	#[test]
	fn only_the_cameras_own_session_declares_the_join_interval() {
		let mut pulled = catalog("avc3.640028", None);
		pulled.sync.interval = Some(Duration::from_secs(2));
		let listed = catalog("avc3.640028", None);
		assert_eq!(Edit::new(&listed, &pulled, false).unwrap().interval, None);
		assert_eq!(
			Edit::new(&listed, &pulled, true).unwrap().interval,
			Some(Duration::from_secs(2))
		);
		// Declared once.
		let mut declared = listed.clone();
		declared.sync.interval = Some(Duration::from_secs(1));
		assert!(Edit::new(&declared, &pulled, true).unwrap().is_empty());
	}
}
