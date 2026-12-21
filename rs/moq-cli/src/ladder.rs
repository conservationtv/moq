//! conservation.tv: one broadcast from several pictures of one camera, pulled over RTSP.
//!
//! `import rtsp --connect` given `--camera-size` publishes the camera's own picture with the smaller
//! ones it encodes itself beside it, as renditions of one broadcast with one catalog, in the shape
//! conservation.tv's own browser publisher gives one: each picture `video/<shorter side>p`, the sound
//! `audio/source`.
//!
//! - The camera's own picture is named for its shorter side, read from the SDP's parameter sets after
//!   DESCRIBE (`video/source` when a camera's SDP carries none), and its sound `audio/source`.
//! - A `--camera-size` is a smaller picture the camera encodes itself, at an `rtsp://` URL of its own
//!   (the agent's MediaMTX serves each), named for the shorter side the flag gives and published
//!   without its sound. Every size is pulled for as long as the camera's own picture is: a relay
//!   pulls a track from this process only while someone watches it, so the uplink carries a size
//!   only while it is watched, but its RTSP session stays open. The catalog cannot hold a size's
//!   entry while no session publishes it (`catalog::Producer::acquire` refuses a name the catalog
//!   already lists), so every session shares the run's catalog for the whole run.
//!
//! Every session shares the run's catalog, whose clock is fixed before any of them, so each picture
//! lands on one clock and the catalog's `sync.clock` holds for all of them. The sizes start once the
//! first catalog, the camera's own picture and its sound, is published, so a reader that takes its
//! tracks from the first catalog (`export rtmp`) never sees a size without the main picture.
//!
//! A run ends when the main session does, or any session's timeline jumps: every session stops, the
//! catalog finishes, the broadcast closes, and the next run publishes under a fresh identity, as
//! upstream's `import rtsp` does after each session. A size that fails before it is listed is tried
//! again with backoff; one that was listed and ends is not, for the rest of the run, since a track
//! name carries one content: it is back on the next run.
//!
//! `--on-demand` publishes the same broadcast from sessions opened only while a reader wants a track
//! they carry, the camera's own session included, with or without `--camera-size`: each session is
//! pulled into a private broadcast and copied into tracks the announced broadcast serves on request,
//! whose catalog entries it holds itself. See [`on_demand`](crate::on_demand). Everything above
//! describes the default, which `--on-demand` leaves as it is.

use std::time::Duration;

use anyhow::Context;
use moq_mux::catalog::Stream as _;
use moq_tokio::RedactedUrl;
use url::Url;

use crate::moq::{ImportTarget, notify_ready};

/// The first reconnect delay, and the one a run that published resets to.
pub(crate) const BACKOFF_INITIAL: Duration = Duration::from_secs(1);
/// The longest reconnect delay.
pub(crate) const BACKOFF_MAX: Duration = Duration::from_secs(30);

/// The main picture's name when the camera's SDP says no size.
pub(crate) const MAIN_FALLBACK: &str = "video/source";
/// The main session's sound.
pub(crate) const MAIN_AUDIO: &str = "audio/source";

/// The name of a `--camera-preview`.
const PREVIEW: &str = "video/preview";
/// Its preference: below every other picture's, so a reader takes it only by its name.
const PREVIEW_PREFERENCE: i32 = -1;

/// A smaller picture the camera encodes itself: its size, the bitrate it is held to, and where it is
/// pulled from over RTSP. Written `WIDTHxHEIGHT@BITRATE=URL`.
#[derive(Clone, Debug)]
pub struct CameraSize {
	pub width: u32,
	pub height: u32,
	pub bitrate: u64,
	pub url: Url,
}

impl CameraSize {
	/// The rendition it is published as: `video/<shorter side>p`.
	pub fn name(&self) -> String {
		format!("video/{}p", self.width.min(self.height))
	}
}

impl std::str::FromStr for CameraSize {
	type Err = String;

	fn from_str(value: &str) -> Result<Self, Self::Err> {
		let (spec, url) = value
			.split_once('=')
			.ok_or_else(|| format!("expected WIDTHxHEIGHT@BITRATE=URL, got `{value}`"))?;
		let (size, bitrate) = spec
			.split_once('@')
			.ok_or_else(|| format!("expected WIDTHxHEIGHT@BITRATE, got `{spec}`"))?;
		let (width, height) = size
			.split_once('x')
			.ok_or_else(|| format!("expected WIDTHxHEIGHT, got `{size}`"))?;
		let size = Self {
			width: width.parse().map_err(|e| format!("invalid width `{width}`: {e}"))?,
			height: height.parse().map_err(|e| format!("invalid height `{height}`: {e}"))?,
			bitrate: bitrate
				.parse()
				.map_err(|e| format!("invalid bitrate `{bitrate}`: {e}"))?,
			url: url.parse().map_err(|e| format!("invalid url: {e}"))?,
		};
		if size.width == 0 || size.height == 0 {
			return Err(format!("a camera size needs a width and height, got `{spec}`"));
		}
		if size.url.scheme() != "rtsp" {
			return Err(format!(
				"a camera size is pulled over rtsp://, got {}://",
				size.url.scheme()
			));
		}
		Ok(size)
	}
}

/// Pull `url`, the camera's own picture and sound, and each of `sizes`, into the Origin as
/// `target.name` until a fatal error, reconnecting with backoff as upstream's `import rtsp` does.
/// `preview` is another such picture, listed as [`PREVIEW`] for whoever asks for it by name.
/// With `on_demand`, each is pulled only while a reader wants it: see [`on_demand`](crate::on_demand).
/// Its sources are listed by `descriptions` where there are any, and otherwise by pulling each once.
pub async fn import(
	target: ImportTarget,
	url: Url,
	sizes: Vec<CameraSize>,
	preview: Option<CameraSize>,
	on_demand: bool,
	descriptions: Option<crate::describe::Descriptions>,
) -> anyhow::Result<()> {
	let mut tracks = moq_rtsp::Tracks::default();
	tracks.video = moq_rtsp::VideoName::ShortSide(MAIN_FALLBACK.to_string());
	tracks.audio = Some(MAIN_AUDIO.to_string());
	let mut config = moq_rtsp::Config::default();
	config.tracks = tracks;
	let main = Size {
		name: MAIN_FALLBACK.to_string(),
		url: url.clone(),
		client: moq_rtsp::Client::new(url.clone(), config)?,
		preference: 0,
	};

	let sizes = sizes.into_iter().map(|size| (size.name(), 0, size));
	let preview = preview.map(|size| (PREVIEW.to_string(), PREVIEW_PREFERENCE, size));
	let sizes: Vec<_> = sizes.chain(preview).collect();
	let mut pulled = Vec::with_capacity(sizes.len());
	for (name, preference, size) in &sizes {
		let mut tracks = moq_rtsp::Tracks::default();
		tracks.video = moq_rtsp::VideoName::Named(name.clone());
		tracks.mute = true;
		tracks.preference = *preference;
		let mut config = moq_rtsp::Config::default();
		config.tracks = tracks;
		pulled.push(Size {
			name: name.clone(),
			url: size.url.clone(),
			client: moq_rtsp::Client::new(size.url.clone(), config)?,
			preference: *preference,
		});
	}

	let url = RedactedUrl::new(&url);
	let names: Vec<String> = sizes
		.iter()
		.map(|(name, _, size)| format!("{name}@{}", size.bitrate))
		.collect();
	if on_demand {
		tracing::info!(%url, name = %target.name, sizes = ?names, "RTSP client pulling on demand, with the camera's sizes");
	} else {
		tracing::info!(%url, name = %target.name, sizes = ?names, "RTSP client pulling, with the camera's sizes");
	}
	notify_ready();

	let mut backoff = BACKOFF_INITIAL;
	loop {
		let mut published = false;
		let result = if on_demand {
			crate::on_demand::run(&target, &main, &pulled, descriptions.as_ref(), &mut published).await
		} else {
			run(&target, &main.client, &pulled, &mut published).await
		};
		if published {
			backoff = BACKOFF_INITIAL;
		}
		match result {
			Ok(moq_rtsp::End::Jumped) if published => continue,
			Ok(moq_rtsp::End::Jumped) => tracing::warn!(%url, "RTSP timeline jumped before publishing"),
			Ok(_) => tracing::info!(%url, "RTSP session ended"),
			Err(Failure::Session(err)) if !err.is_final() => tracing::warn!(%url, "RTSP session failed: {err}"),
			Err(Failure::Session(err)) => return Err(err.into()),
			Err(Failure::Local(err)) => return Err(err),
		}

		tracing::info!(%url, ?backoff, "RTSP reconnecting");
		kio::clock::sleep(backoff).await;
		backoff = (backoff * 2).min(BACKOFF_MAX);
	}
}

/// A camera size's session, or the camera's own, whose `name` is the one it has while its size is not known.
pub(crate) struct Size {
	pub(crate) name: String,
	/// Where it is pulled from, as this process was given it.
	pub(crate) url: Url,
	pub(crate) client: moq_rtsp::Client,
	/// Its picture's preference in the catalog.
	pub(crate) preference: i32,
}

/// Why a run failed: its main RTSP session, or something local such as an invalid broadcast name,
/// which a redial cannot fix.
pub(crate) enum Failure {
	Session(moq_rtsp::Error),
	Local(anyhow::Error),
}

/// Publish the main session and every size as one broadcast, announced once its first catalog
/// lists the main picture, setting `published` then.
async fn run(
	target: &ImportTarget,
	main: &moq_rtsp::Client,
	sizes: &[Size],
	published: &mut bool,
) -> Result<moq_rtsp::End, Failure> {
	// Each run is a new route under a fresh identity, so a redial replaces the last run.
	let route = target
		.origin
		.route(&target.name, moq_net::origin::RouteOptions::hidden())
		.context("failed to create broadcast")
		.map_err(Failure::Local)?;
	// One clock, fixed before any session, which every session shifts onto.
	let config = target.ingest.catalog().with_clock(moq_mux::Clock::new());
	let mut catalog = moq_mux::catalog::Producer::new(&mut route.broadcast().clone(), config)
		.map_err(|err| Failure::Local(err.into()))?;

	// A relay asks for a broadcast's tracks the moment it is announced, so wait for the main
	// picture's first keyframe to put it in the catalog; then pull the sizes beside it.
	let sizes = async {
		let mut updates = catalog.consume()?;
		if updates.next().await?.is_none() {
			return std::future::pending().await;
		}
		route.announce().context("failed to announce broadcast")?;
		tracing::info!(name = %target.name, identity = %route.identity(), "publishing RTSP broadcast");
		*published = true;
		if sizes.is_empty() {
			return std::future::pending().await;
		}
		let pulls = sizes.iter().map(|size| pull_size(route.broadcast(), &catalog, size));
		let jumped = futures::future::select_all(pulls.map(Box::pin)).await.0;
		Ok::<_, anyhow::Error>(jumped)
	};

	let end = tokio::select! {
		end = main.pull(route.broadcast(), &catalog) => end.map_err(Failure::Session),
		end = sizes => end.map_err(Failure::Local),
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

/// Pull one camera size into `broadcast` for the rest of the run, returning only when its timeline
/// jumps, which restarts the run.
async fn pull_size(
	broadcast: &moq_net::broadcast::Producer,
	catalog: &moq_mux::catalog::Producer,
	size: &Size,
) -> moq_rtsp::End {
	let name = &size.name;
	let mut backoff = BACKOFF_INITIAL;
	loop {
		let pull = size.client.pull(broadcast, catalog);
		tokio::pin!(pull);
		let watch = listed(catalog, name);
		tokio::pin!(watch);
		let mut shown = false;
		let result = loop {
			tokio::select! {
				result = &mut pull => break result,
				() = &mut watch, if !shown => shown = true,
			}
		};
		match result {
			Ok(moq_rtsp::End::Jumped) => {
				tracing::warn!(size = %name, "camera size's timeline jumped; restarting every picture");
				return moq_rtsp::End::Jumped;
			}
			Err(err) if err.is_final() => {
				tracing::warn!(size = %name, "camera size cannot be pulled: {err}");
				return std::future::pending().await;
			}
			result if shown => {
				let why = match result {
					Err(err) => err.to_string(),
					Ok(_) => "the session ended".to_string(),
				};
				tracing::warn!(size = %name, %why, "camera size lost until the camera's session restarts");
				return std::future::pending().await;
			}
			Err(err) => tracing::warn!(size = %name, "camera size failed before publishing: {err}"),
			Ok(_) => tracing::info!(size = %name, "camera size ended before publishing"),
		}
		tracing::info!(size = %name, ?backoff, "camera size reconnecting");
		kio::clock::sleep(backoff).await;
		backoff = (backoff * 2).min(BACKOFF_MAX);
	}
}

/// Resolve once the catalog lists `name`, and never if it ends first.
async fn listed(catalog: &moq_mux::catalog::Producer, name: &str) {
	let Ok(mut updates) = catalog.consume() else {
		return std::future::pending().await;
	};
	while let Ok(Some(snapshot)) = updates.next().await {
		if snapshot.value.video.renditions.contains_key(name) {
			return;
		}
	}
	std::future::pending().await
}

#[cfg(test)]
mod tests {
	use super::CameraSize;

	#[test]
	fn a_camera_size_is_named_for_its_shorter_side() {
		let size: CameraSize = "640x360@600000=rtsp://127.0.0.1:8554/cam_360".parse().unwrap();
		assert_eq!((size.width, size.height, size.bitrate), (640, 360, 600_000));
		assert_eq!(size.name(), "video/360p");
		let portrait: CameraSize = "360x640@600000=rtsp://127.0.0.1/p".parse().unwrap();
		assert_eq!(portrait.name(), "video/360p");
	}

	#[test]
	fn a_camera_size_is_refused_when_it_cannot_be_pulled() {
		for bad in [
			"640x360=rtsp://h/p",
			"640@600000=rtsp://h/p",
			"640x360@600000",
			"0x360@600000=rtsp://h/p",
			"640x360@600000=rtmp://h/live/p",
		] {
			assert!(bad.parse::<CameraSize>().is_err(), "{bad}");
		}
	}
}
