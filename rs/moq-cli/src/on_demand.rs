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
//!   is wanted.
//! - At the start of a run each session is pulled once, until its catalog lists its tracks: the
//!   camera's own picture is named and described by the camera, not the flags. The broadcast is
//!   announced once the camera's own picture and sound are listed, and the sizes are pulled then. A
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
//! without `--on-demand`; on a size it leaves that size unserved for the rest of the run.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context;
use futures::StreamExt;
use hang::catalog::{AudioConfig, VideoConfig};
use moq_mux::catalog::Stream as _;
use moq_mux::catalog::hang::Catalog;
use tokio::sync::watch;

use crate::ladder::{BACKOFF_INITIAL, BACKOFF_MAX, Failure};
use crate::moq::ImportTarget;

/// How long a track nobody wants stays served, and so its session open, before both are dropped: a
/// reader that leaves and comes straight back (a player switching renditions, a relay re-asking)
/// finds the picture still running instead of waiting out a new session's start.
const LINGER: Duration = Duration::from_secs(5);

/// One RTSP session of the camera, open only while leased.
struct Session<'a> {
	/// What the logs call it.
	label: &'a str,
	client: &'a moq_rtsp::Client,
	/// Whether it is the camera's own picture and sound, whose final error is fatal.
	main: bool,
	/// How many hold the session open: its probe, and each of its tracks being served.
	leases: watch::Sender<usize>,
	/// The private broadcast the open session publishes into, once its catalog lists its tracks.
	source: watch::Sender<Option<Source>>,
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
struct Run {
	catalog: moq_mux::catalog::Producer,
	/// The run's one clock, which every session's private catalog runs on.
	clock: moq_mux::Clock,
	max_age: Option<Duration>,
	/// [`LINGER`], shortened by tests.
	linger: Duration,
	listed: Mutex<BTreeMap<String, Listed>>,
}

/// Publish the camera's own session and every size as one broadcast whose sessions open on demand,
/// announced once its first catalog lists the camera's own picture, setting `published` then.
///
/// Returns [`End::Jumped`](moq_rtsp::End::Jumped) when the camera's pictures changed, for the
/// caller to publish the next run at once.
pub(crate) async fn run(
	target: &ImportTarget,
	main: &moq_rtsp::Client,
	sizes: &[crate::ladder::Size],
	published: &mut bool,
) -> Result<moq_rtsp::End, Failure> {
	run_lingering(target, main, sizes, published, LINGER).await
}

/// [`run`], dropping a track nobody has wanted for `linger`.
async fn run_lingering(
	target: &ImportTarget,
	main: &moq_rtsp::Client,
	sizes: &[crate::ladder::Size],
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
		listed: Mutex::default(),
	};
	let session = |label, client, main| Session {
		label,
		client,
		main,
		leases: watch::Sender::new(0),
		source: watch::Sender::new(None),
	};
	let mut sessions = vec![session("main", main, true)];
	sessions.extend(sizes.iter().map(|size| session(&size.name, &size.client, false)));

	// A relay asks for a broadcast's tracks the moment it is announced, so wait for the camera's
	// own picture to be listed; then list the sizes beside it.
	let rest = async {
		let mut updates = catalog.consume()?;
		if updates.next().await?.is_none() {
			return std::future::pending().await;
		}
		route.announce().context("failed to announce broadcast")?;
		tracing::info!(name = %target.name, identity = %route.identity(), "publishing RTSP broadcast, pulled on demand");
		*published = true;
		Ok::<_, anyhow::Error>(())
	};
	let rest = async {
		rest.await.map_err(Failure::Local)?;
		let pulls = sessions.iter().enumerate().skip(1);
		let mut pulls: futures::stream::FuturesUnordered<_> =
			pulls.map(|(index, session)| run.session(index, session)).collect();
		match pulls.next().await {
			Some(end) => end,
			None => std::future::pending().await,
		}
	};

	let end = tokio::select! {
		end = run.session(0, &sessions[0]) => end,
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

impl Run {
	fn listed(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Listed>> {
		self.listed.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// Keep `session` open while it is leased, pulling it again with backoff while it fails,
	/// returning only when the run has to end: its pictures changed, or it is the camera's own
	/// session and cannot be pulled at all.
	async fn session(&self, index: usize, session: &Session<'_>) -> Result<moq_rtsp::End, Failure> {
		let label = session.label;
		let mut leases = session.leases.subscribe();
		// The probe: every run pulls each session once, until the catalog lists its tracks.
		let mut probe = Some(Lease::new(&session.leases));
		let mut backoff = BACKOFF_INITIAL;
		let mut epoch = 0;
		loop {
			leased(&mut leases, true).await;
			epoch += 1;
			let mut listed = false;
			tracing::info!(session = %label, "RTSP session connecting");
			let outcome = self
				.connected(index, session, epoch, &mut leases, &mut probe, &mut listed)
				.await;
			// Its readers wait for the next connection.
			session.source.send_replace(None);
			if listed {
				backoff = BACKOFF_INITIAL;
			}
			match outcome? {
				Outcome::Unwanted => {
					tracing::info!(session = %label, "RTSP session closed, nobody is watching it");
					continue;
				}
				Outcome::Changed => {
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
					tracing::warn!(session = %label, "camera size cannot be pulled: {err}");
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
		let mut broadcast = moq_net::broadcast::Info::new().produce();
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
					session.source.send_replace(Some(Source {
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
			end = session.client.pull(&broadcast, &catalog) => Ok(Outcome::Ended(end)),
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

		let mut listed = self.listed();
		let mine: BTreeSet<&String> = listed
			.iter()
			.filter(|(_, track)| track.session == index)
			.map(|(name, _)| name)
			.collect();
		let names: BTreeSet<&String> = names().collect();
		if !mine.is_empty() && mine != names {
			return Ok(Listing::Changed);
		}
		if let Some(taken) = names
			.iter()
			.find(|name| listed.get(**name).is_some_and(|track| track.session != index))
		{
			return Ok(Listing::Taken((*taken).clone()));
		}
		let Some(edit) = Edit::new(&self.catalog.snapshot(), &pulled.value, main) else {
			return Ok(Listing::Changed);
		};

		if !edit.is_empty() {
			let (mut catalog, mut now) = (self.catalog.clone(), self.catalog.clone());
			// At the frame the session's own catalog changed on, or now when the announced catalog
			// has passed it, as another session's change may have.
			let mut guard = match catalog.modify(pulled.at) {
				Ok(guard) => guard,
				Err(_) => now.modify(None)?,
			};
			edit.apply(&mut guard);
			guard.commit()?;
		}
		for (name, info) in infos {
			tracing::info!(track = %name, "camera picture listed");
			let video = pulled.value.video.renditions.contains_key(&name);
			listed.insert(
				name,
				Listed {
					session: index,
					video,
					info,
					copied: None,
				},
			);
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
					match track {
						Some((session, info)) => serving.push(self.track(&sessions[session], request, info)),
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
		let mut sources = session.source.subscribe();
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

/// [`video`] for a sound: a session measures its bitrate and jitter.
fn audio(listed: &AudioConfig, pulled: &AudioConfig) -> Option<AudioConfig> {
	let mut merged = pulled.clone();
	merged.bitrate = pulled.bitrate.or(listed.bitrate);
	merged.jitter = pulled.jitter.or(listed.jitter);

	let mut same = merged.clone();
	same.bitrate = listed.bitrate;
	same.jitter = listed.jitter;
	(same == *listed).then_some(merged)
}

#[cfg(test)]
mod tests {
	use moq_rtsp::fake::{self, Media, Server};

	use super::*;

	const WAIT: Duration = Duration::from_secs(10);
	/// A linger short enough to wait out.
	const SHORT: Duration = Duration::from_millis(200);

	async fn within<T>(what: &str, step: impl Future<Output = T>) -> T {
		match kio::clock::timeout(WAIT, step).await {
			Ok(out) => out,
			Err(_) => panic!("{what} timed out"),
		}
	}

	/// The wall clock now as an NTP timestamp, for a sender report that places a session at once.
	fn ntp_now() -> u64 {
		let unix = kio::clock::wall().saturating_duration_since(kio::clock::Wall::UNIX_EPOCH);
		((unix.as_secs() + 2_208_988_800) << 32) | ((u64::from(unix.subsec_micros()) << 32) / 1_000_000)
	}

	/// Answer `server`'s next session and send it a reported keyframe, and a reported sound frame
	/// when it has sound, so its catalog goes out without the report wait.
	async fn keyframe(server: &Server, sound: bool) -> fake::Session {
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

	/// Whether `server` is dialed within a moment.
	async fn dialed(server: &Server) -> bool {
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
		let pulled = client(&main, tracks);
		let mut tracks = moq_rtsp::Tracks::default();
		tracks.video = moq_rtsp::VideoName::Named("video/90p".to_string());
		tracks.mute = true;
		let sizes = vec![crate::ladder::Size {
			name: "video/90p".to_string(),
			client: client(&size, tracks),
		}];
		let run = tokio::spawn(async move {
			let mut published = false;
			run_lingering(&target, &pulled, &sizes, &mut published, SHORT)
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
