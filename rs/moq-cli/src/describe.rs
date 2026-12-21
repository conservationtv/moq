//! conservation.tv: what a source would send, as the agent describes it, so it can be listed without being pulled.
//!
//! With `--on-demand`, a run lists each source's tracks before anybody watches them. Left to itself it pulls the source
//! once to see them; with `--descriptions-socket` the agent, which can ask the source without having it send any media
//! (an RTSP camera's `DESCRIBE`), says instead. The agent sends one JSON object each time it changes, the whole of it:
//!
//! ```json
//! {"rtsp://127.0.0.1:8554/cam": {"video": {"codec": "h264", "config": "<base64>"},
//!                                "audio": {"codec": "aac", "config": "<base64>"}},
//!  "rtsp://127.0.0.1:8554/cam_360": null}
//! ```
//!
//! Keyed by the source's URL as this process was given it. A source not there yet is still being asked about, and waited
//! for; one that is `null` cannot be described, and is pulled to see. Nothing here is a protocol's: `config` is what a
//! decoder of the codec is configured by, however the agent came by it.
//!
//! | codec  | config                                                                              |
//! | ------ | ----------------------------------------------------------------------------------- |
//! | `h264` | its SPS and PPS as Annex B, each after a start code                                  |
//! | `h265` | its VPS, SPS and PPS as Annex B, each after a start code                             |
//! | `aac`  | its AudioSpecificConfig                                                             |
//!
//! A description is a claim: the source's own first session is checked against what was listed, and one that says
//! otherwise ends the run. The description it contradicted is not believed again ([`Descriptions::refuse`]), so the
//! next run pulls that source to see.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use anyhow::Context;
use base64::Engine as _;
use hang::catalog::{AudioConfig, VideoConfig};
use moq_mux::codec::{aac, h264, h265};
use serde::Deserialize;
use tokio::sync::watch;
use url::Url;

/// A codec, and what a decoder of it is configured by (base64).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Coded {
	codec: String,
	config: String,
}

impl Coded {
	fn config(&self) -> anyhow::Result<Vec<u8>> {
		base64::engine::general_purpose::STANDARD
			.decode(&self.config)
			.context("its config is not base64")
	}
}

/// What a source would send: its picture, its sound, or both.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Description {
	video: Option<Coded>,
	audio: Option<Coded>,
}

impl Description {
	/// The picture's catalog entry, as the source's importer would write it.
	pub fn video(&self) -> anyhow::Result<Option<VideoConfig>> {
		let Some(video) = &self.video else { return Ok(None) };
		let config = video.config()?;
		let entry = match video.codec.as_str() {
			"h264" => h264::config(&config)?,
			"h265" => h265::config(&config)?,
			codec => anyhow::bail!("a picture in {codec} is not one described here"),
		};
		Ok(Some(entry))
	}

	/// The sound's catalog entry, as the source's importer would write it.
	pub fn audio(&self) -> anyhow::Result<Option<AudioConfig>> {
		let Some(audio) = &self.audio else { return Ok(None) };
		let entry = match audio.codec.as_str() {
			"aac" => aac::config(&audio.config()?)?,
			codec => anyhow::bail!("a sound in {codec} is not one described here"),
		};
		Ok(Some(entry))
	}
}

/// What the agent sends: each source's description, by its URL.
pub type Sources = HashMap<Url, Option<Description>>;

/// The agent's descriptions, and those a source has contradicted, kept across runs.
pub struct Descriptions {
	sources: watch::Receiver<Option<Sources>>,
	refused: Mutex<HashMap<Url, Description>>,
}

impl Descriptions {
	pub fn new(sources: watch::Receiver<Option<Sources>>) -> Self {
		Self {
			sources,
			refused: Mutex::default(),
		}
	}

	/// The description of the source at `url`, once the agent has said: `None` for one it cannot describe, or that its
	/// source contradicted.
	pub async fn of(&self, url: &Url) -> Option<Description> {
		let said = self.said(url, |_| true).await;
		said.filter(|description| !self.is_refused(url, description))
	}

	/// The source's description once it is another than `known`, and not one its source contradicted.
	pub async fn changed(&self, url: &Url, known: &Description) -> Description {
		let another =
			|said: Option<&Description>| said.is_some_and(|said| said != known && !self.is_refused(url, said));
		match self.said(url, another).await {
			Some(description) => description,
			None => std::future::pending().await,
		}
	}

	/// What the agent says of the source at `url`, once it is `wanted`.
	async fn said(&self, url: &Url, wanted: impl Fn(Option<&Description>) -> bool) -> Option<Description> {
		let mut sources = self.sources.clone();
		let said = |sources: &Option<Sources>| {
			let said = sources.as_ref()?.get(url)?;
			wanted(said.as_ref()).then(|| said.clone())
		};
		// The guard on the value is dropped before anything else is awaited.
		let found = sources.wait_for(|sources| said(sources).is_some()).await;
		let found = found.map(|sources| said(&sources));
		match found {
			Ok(Some(description)) => description,
			_ => std::future::pending().await,
		}
	}

	/// Never believe `description` of the source at `url` again: it sent something else.
	pub fn refuse(&self, url: &Url, description: Description) {
		self.refused().insert(url.clone(), description);
	}

	fn is_refused(&self, url: &Url, description: &Description) -> bool {
		self.refused().get(url) == Some(description)
	}

	fn refused(&self) -> std::sync::MutexGuard<'_, HashMap<Url, Description>> {
		self.refused.lock().unwrap_or_else(PoisonError::into_inner)
	}
}
