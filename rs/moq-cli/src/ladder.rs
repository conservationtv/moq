//! conservation.tv: one broadcast from several pictures of one camera.
//!
//! `import rtmp --connect` given `--camera-size` or `--size` publishes the pulled stream with smaller
//! pictures beside it, as renditions of one broadcast with one catalog, in the shape conservation.tv's
//! own browser publisher gives one: each picture `video/<shorter side>p`, the sound `audio/source`.
//!
//! - The pulled stream is the camera's own picture and its sound, as `import rtmp` publishes it
//!   anyway, its picture listed at the bitrate nominal for its size ([`nominal_bitrate`]).
//! - A `--camera-size` is a smaller picture the camera encodes itself, at a URL of its own (the
//!   agent's MediaMTX serves each). It is listed from the start, once the camera's own size is known
//!   and only if it is smaller, and pulled only while a reader wants it, and for `--linger` after the
//!   last one leaves, so a player moving between sizes doesn't have the camera start and stop an
//!   encoder each time.
//! - A `--size` is a smaller picture made here, from the camera's own, by moq-transcode in this
//!   process, encoded only while wanted (hardware where the machine has an encoder).
//!
//! Every input is put on the broadcast's one clock by moq-mux ([`moq_mux::SourceMap`]): its first
//! frame is live as it arrives, and it keeps its own spacing from there. The camera's encoders share
//! its clock, so its pictures stay in step as they arrive in step.
//!
//! The catalog is withheld until the camera's own tracks are known, as moq-mux withholds a
//! reserved one: a reader that takes its tracks from the first catalog it sees (`export rtmp`)
//! never sees the sound without the picture.

#[cfg(feature = "transcode")]
use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::Context;
use bytes::{BufMut, Bytes, BytesMut};
use hang::catalog::{H264, VideoCodec, VideoConfig};
use hang::moq_net;
use moq_mux::container::flv::{Import as FlvImport, TrackNames};
use moq_rtmp::{Client, TAG_VIDEO, TagSink};
use url::Url;

use crate::moq::{ImportTarget, notify_ready};

/// How long a failed size waits before it is tried again, at first and at most.
const BACKOFF_INITIAL: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);

/// A smaller picture the camera encodes itself: its size, the bitrate it is held to, and where it is
/// pulled from over RTMP. Written `WIDTHxHEIGHT@BITRATE=URL`.
#[derive(Clone, Debug)]
pub struct CameraSize {
	pub width: u32,
	pub height: u32,
	pub bitrate: u64,
	pub url: Url,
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
		Ok(Self {
			width: width.parse().map_err(|e| format!("invalid width `{width}`: {e}"))?,
			height: height.parse().map_err(|e| format!("invalid height `{height}`: {e}"))?,
			bitrate: bitrate
				.parse()
				.map_err(|e| format!("invalid bitrate `{bitrate}`: {e}"))?,
			url: url.parse().map_err(|e| format!("invalid url `{url}`: {e}"))?,
		})
	}
}

/// A smaller picture made here, from the camera's own: its shorter side, and the bitrate it is encoded
/// at. Written `HEIGHT@BITRATE`.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(not(feature = "transcode"), allow(dead_code))]
pub struct MadeSize {
	pub height: u32,
	pub bitrate: u64,
}

impl std::str::FromStr for MadeSize {
	type Err = String;

	fn from_str(value: &str) -> Result<Self, Self::Err> {
		let (height, bitrate) = value
			.split_once('@')
			.ok_or_else(|| format!("expected HEIGHT@BITRATE, got `{value}`"))?;
		Ok(Self {
			height: height.parse().map_err(|e| format!("invalid height `{height}`: {e}"))?,
			bitrate: bitrate
				.parse()
				.map_err(|e| format!("invalid bitrate `{bitrate}`: {e}"))?,
		})
	}
}

/// The smaller pictures beside a pulled one.
#[derive(Clone, Debug)]
pub struct Ladder {
	pub camera: Vec<CameraSize>,
	pub made: Vec<MadeSize>,
	/// How long a size keeps being pulled, or made, after its last reader leaves.
	pub linger: Duration,
	/// The frame rate a size is listed at before its frames say.
	pub frame_rate: f64,
}

impl Ladder {
	/// Whether there is any picture beside the pulled one.
	pub fn is_empty(&self) -> bool {
		self.camera.is_empty() && self.made.is_empty()
	}
}

/// A picture's track name: `video/<shorter side>p`.
pub fn video_name(width: u32, height: u32) -> String {
	format!("video/{}p", width.min(height))
}

/// The sound's track name.
pub const AUDIO_NAME: &str = "audio/source";

/// The bitrate a picture is listed at when nobody says what it is sent at, by its shorter side: 1080p
/// 6 Mb/s, 720p 3, 540p 1.8, 360p 0.3, and in step with 720p's pixels between them. Readers weigh it
/// against their bandwidth, and pass over a picture listed without one; a measured one says only how
/// busy the picture has been, which moq-transcode would take for the ceiling every size below must
/// stay under.
pub fn nominal_bitrate(width: u32, height: u32) -> u64 {
	match width.min(height) {
		1080 => 6_000_000,
		720 => 3_000_000,
		540 => 1_800_000,
		360 => 300_000,
		short => ((3_000.0 * (f64::from(short) / 720.0).powi(2)).round() as u64) * 1000,
	}
}

fn named_video(config: &VideoConfig) -> String {
	video_name(config.coded_width.unwrap_or(0), config.coded_height.unwrap_or(0))
}

fn nominal_video(config: &VideoConfig) -> u64 {
	nominal_bitrate(config.coded_width.unwrap_or(0), config.coded_height.unwrap_or(0))
}

/// The pulled picture and sound's names, and the picture's listed bitrate.
fn track_names() -> TrackNames {
	TrackNames {
		video: named_video,
		audio: AUDIO_NAME.to_string(),
		video_bitrate: Some(nominal_video),
	}
}

/// Pull `url` as the camera's own picture and sound, with `ladder`'s pictures beside it, into the Origin
/// under `target.name`, until the pull ends: the process then ends, for whatever runs it to start again.
pub async fn connect_import(target: ImportTarget, url: Url, ladder: Ladder) -> anyhow::Result<()> {
	let ImportTarget {
		origin,
		name,
		max_age,
		bandwidth,
	} = target;
	let (addr, app, key) = crate::rtmp::parse_url(&url).await?;
	tracing::info!(%addr, %app, %name, camera = ladder.camera.len(), made = ladder.made.len(), "RTMP client pulling, with sizes");

	let mut broadcast = origin
		.publish(name.as_str(), moq_net::origin::Route::default())
		.map_err(|err| anyhow::anyhow!("broadcast '{name}' could not be published: {err}"))?;
	let config = moq_mux::catalog::Config::default()
		.with_max_age(max_age)
		.with_bandwidth(bandwidth);
	let catalog = moq_mux::catalog::Producer::new(&mut broadcast, config)?;
	let mut main = FlvImport::new(broadcast.clone(), catalog.reserve())
		.live()
		.with_names(track_names());

	let client = Client::connect(addr, &app).await?;
	notify_ready();

	let mut tasks = tokio::task::JoinSet::new();
	let taken: Vec<(u32, u32)> = ladder.camera.iter().map(|size| (size.width, size.height)).collect();
	for size in ladder.camera.clone() {
		tasks.spawn(camera_size(size, ladder.clone(), broadcast.clone(), catalog.clone()));
	}
	if !ladder.made.is_empty() {
		tasks.spawn(made_sizes(ladder.clone(), taken, broadcast.clone(), catalog.clone()));
	}

	let result = tokio::select! {
		pulled = client.pull_into(&key, &mut main) => pulled.map_err(anyhow::Error::from),
		Some(stopped) = tasks.join_next() => match stopped {
			Ok(Ok(())) => Err(anyhow::anyhow!("a size stopped")),
			Ok(Err(err)) => Err(err),
			Err(err) => Err(anyhow::Error::from(err).context("a size panicked")),
		},
	};
	match &result {
		Ok(()) => {
			if let Err(err) = main.finish() {
				tracing::debug!(%err, "error finishing the RTMP pull");
			}
		}
		Err(err) => main.abort(moq_net::Error::Transport(err.to_string())),
	}
	broadcast.close();
	tasks.abort_all();
	result?;
	anyhow::bail!("the RTMP source ended")
}

/// The camera's own picture's size, once the pulled stream's picture is listed.
async fn source_size(catalog: &moq_mux::catalog::Producer) -> (u32, u32) {
	loop {
		let snapshot = catalog.snapshot();
		let largest = snapshot
			.video
			.renditions
			.values()
			.filter_map(|config| Some((config.coded_width?, config.coded_height?)))
			.max_by_key(|(width, height)| u64::from(*width) * u64::from(*height));
		if let Some(size) = largest {
			return size;
		}
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
}

/// The entry for a picture not yet seen, so readers can choose it before anything of it is pulled:
/// High profile, at the level its size and rate need.
fn provisional_hint(width: u32, height: u32, frame_rate: f64, bitrate: u64) -> moq_mux::catalog::VideoHint {
	let pixels_per_second = f64::from(width) * f64::from(height) * frame_rate;
	// Levels 3.0, 3.1, 4.0 and 5.1 by their largest luma sample rate.
	let level = match pixels_per_second {
		r if r <= 10_368_000.0 => 0x1e,
		r if r <= 27_648_000.0 => 0x1f,
		r if r <= 62_914_560.0 => 0x28,
		_ => 0x33,
	};
	let mut hint = moq_mux::catalog::VideoHint::default();
	hint.codec = Some(VideoCodec::H264(H264 {
		inline: true,
		profile: 0x64,
		constraints: 0,
		level,
	}));
	hint.coded_width = Some(width);
	hint.coded_height = Some(height);
	hint.framerate = Some(frame_rate);
	hint.bitrate = Some(bitrate);
	hint.optimize_for_latency = Some(true);
	hint
}

/// A camera size: listed once the camera's own size is known, and only if smaller, then pulled while
/// wanted.
async fn camera_size(
	size: CameraSize,
	ladder: Ladder,
	broadcast: moq_net::broadcast::Producer,
	catalog: moq_mux::catalog::Producer,
) -> anyhow::Result<()> {
	let source = source_size(&catalog).await;
	let name = video_name(size.width, size.height);
	if size.width.min(size.height) >= source.0.min(source.1) {
		tracing::info!(%name, source = %format!("{}x{}", source.0, source.1), "camera size no smaller than the source: left out");
		return std::future::pending().await;
	}
	let request = broadcast
		.reserve_track(name.as_str())
		.with_context(|| format!("failed to reserve {name}"))?;
	let mut init = moq_mux::import::VideoInit::new(moq_mux::import::VideoFormat::Avc3, Bytes::new());
	init.hint = provisional_hint(size.width, size.height, ladder.frame_rate, size.bitrate);
	let mut track = moq_mux::import::Track::video(request, catalog.reserve(), init)?;
	let demand = track.demand();
	tracing::info!(%name, "camera size listed");

	let mut backoff = BACKOFF_INITIAL;
	loop {
		demand.used().await?;
		tracing::info!(%name, "camera size wanted: pulling");
		let started = Instant::now();
		let result = pull_camera_size(&size, &mut track, &demand, ladder.linger, catalog.clock()).await;
		track.discontinuity()?;
		match result {
			Ok(()) => {
				tracing::info!(%name, seconds = started.elapsed().as_secs(), "camera size no longer wanted: stopped");
				backoff = BACKOFF_INITIAL;
			}
			Err(err) => {
				tracing::warn!(%name, "camera size failed: {err:#}");
				tokio::time::sleep(backoff).await;
				backoff = (backoff * 2).min(BACKOFF_MAX);
			}
		}
	}
}

/// Pull a camera size into `track` until it has been unwanted for `linger`, or the pull fails.
async fn pull_camera_size(
	size: &CameraSize,
	track: &mut moq_mux::import::Track,
	demand: &moq_net::track::Demand,
	linger: Duration,
	clock: moq_mux::Clock,
) -> anyhow::Result<()> {
	let (addr, app, key) = crate::rtmp::parse_url(&size.url).await?;
	let client = Client::connect(addr, &app).await?;
	let mut sink = AvcSink {
		track,
		source: clock.source(),
		parameters: None,
	};
	tokio::select! {
		pulled = client.pull_into(&key, &mut sink) => {
			pulled?;
			anyhow::bail!("the camera size's stream ended")
		}
		() = unwanted_for(demand, linger) => Ok(()),
	}
}

/// Resolves once `demand` has had no reader for `linger` together.
async fn unwanted_for(demand: &moq_net::track::Demand, linger: Duration) {
	loop {
		if demand.unused().await.is_err() {
			return;
		}
		tokio::select! {
			() = tokio::time::sleep(linger) => return,
			used = demand.used() => if used.is_err() { return },
		}
	}
}

/// A camera size's FLV video, as Annex B access units with the parameter sets before every keyframe,
/// for an `avc3` track: legacy AVC tags, as MediaMTX sends H.264 over RTMP.
struct AvcSink<'a> {
	track: &'a mut moq_mux::import::Track,
	source: moq_mux::SourceMap,
	/// The SPS and PPS from the last sequence header, as Annex B, and the NALU length size.
	parameters: Option<(Bytes, usize)>,
}

/// FLV's legacy video tag: frame type in the high nibble (1 a keyframe), codec in the low (7 AVC), then
/// the AVC packet type (0 a sequence header, 1 NALUs) and a 24-bit composition time offset.
const FRAME_TYPE_KEY: u8 = 1;
const CODEC_AVC: u8 = 7;
const AVC_SEQUENCE_HEADER: u8 = 0;
const AVC_NALU: u8 = 1;
const START_CODE: [u8; 4] = [0, 0, 0, 1];

impl TagSink for AvcSink<'_> {
	fn header(&mut self) -> anyhow::Result<()> {
		Ok(())
	}

	fn push(&mut self, tag_type: u8, timestamp: u32, body: &Bytes) -> anyhow::Result<()> {
		if tag_type != TAG_VIDEO {
			return Ok(());
		}
		anyhow::ensure!(body.len() >= 5, "video tag too short");
		let (frame_type, codec) = (body[0] >> 4, body[0] & 0x0f);
		anyhow::ensure!(body[0] & 0x80 == 0 && codec == CODEC_AVC, "not a legacy AVC video tag");
		let data = body.slice(5..);
		match body[1] {
			AVC_SEQUENCE_HEADER => {
				self.parameters = Some(parse_avcc(&data)?);
				Ok(())
			}
			AVC_NALU => {
				let Some((parameters, length_size)) = self.parameters.as_ref() else {
					return Ok(());
				};
				// The composition time offset is signed: presentation is decode time plus it.
				let offset = i32::from_be_bytes([body[2], body[3], body[4], 0]) >> 8;
				let pts = (i64::from(timestamp) + i64::from(offset)).max(0) as u64;
				let keyframe = frame_type == FRAME_TYPE_KEY;
				let mut access_unit = BytesMut::with_capacity(data.len() + parameters.len() + 16);
				if keyframe {
					access_unit.put_slice(parameters);
				}
				let mut rest = data.as_ref();
				while rest.len() >= *length_size {
					let length = rest[..*length_size]
						.iter()
						.fold(0usize, |length, byte| (length << 8) | usize::from(*byte));
					rest = &rest[*length_size..];
					anyhow::ensure!(length <= rest.len(), "NALU longer than its tag");
					access_unit.put_slice(&START_CODE);
					access_unit.put_slice(&rest[..length]);
					rest = &rest[length..];
				}
				let pts = self.source.translate(moq_net::Timestamp::from_millis(pts)?)?;
				Ok(self.track.decode(access_unit.freeze(), Some(pts))?)
			}
			_ => Ok(()),
		}
	}
}

/// An AVCDecoderConfigurationRecord's SPS and PPS as Annex B, and its NALU length size.
fn parse_avcc(avcc: &[u8]) -> anyhow::Result<(Bytes, usize)> {
	anyhow::ensure!(avcc.len() >= 7, "avcC too short");
	let length_size = usize::from(avcc[4] & 0x03) + 1;
	let mut out = BytesMut::new();
	let mut rest = &avcc[5..];
	for count_mask in [0x1f_u8, 0xff] {
		anyhow::ensure!(!rest.is_empty(), "avcC truncated");
		let count = rest[0] & count_mask;
		rest = &rest[1..];
		for _ in 0..count {
			anyhow::ensure!(rest.len() >= 2, "avcC truncated");
			let length = usize::from(u16::from_be_bytes([rest[0], rest[1]]));
			rest = &rest[2..];
			anyhow::ensure!(rest.len() >= length, "avcC truncated");
			out.put_slice(&START_CODE);
			out.put_slice(&rest[..length]);
			rest = &rest[length..];
		}
	}
	Ok((out.freeze(), length_size))
}

/// A picture's size.
#[cfg(feature = "transcode")]
#[derive(Clone, Copy, Debug, PartialEq)]
struct Size {
	width: u32,
	height: u32,
}

/// The sizes the camera's own picture `source` is made into, as conservation.tv's browser publisher
/// fits its ladder: each scaled from the source to its shorter side (even, as encoders want), and kept
/// only when it has at most 0.6 of the pixels of the picture above it. `taken` are pictures already in
/// the broadcast (the camera's sizes), which count as above.
#[cfg(feature = "transcode")]
fn fit(source: Size, made: &[MadeSize], taken: &[Size]) -> Vec<(MadeSize, Size)> {
	let short = source.width.min(source.height);
	let mut above: Vec<Size> = std::iter::once(source).chain(taken.iter().copied()).collect();
	let mut sorted = made.to_vec();
	sorted.sort_by_key(|size| std::cmp::Reverse(size.height));
	let mut fitted = Vec::new();
	for wanted in sorted {
		if wanted.height >= short {
			continue;
		}
		let scale = f64::from(wanted.height) / f64::from(short);
		let even = |side: u32| ((f64::from(side) * scale / 2.0).round() as u32 * 2).max(2);
		let size = Size {
			width: even(source.width),
			height: even(source.height),
		};
		let pixels = u64::from(size.width) * u64::from(size.height);
		// The smallest picture larger than this one is the one it must differ from.
		let next_up = above
			.iter()
			.map(|other| u64::from(other.width) * u64::from(other.height))
			.filter(|other| *other > pixels)
			.min();
		let distinct = next_up.is_none_or(|other| pixels as f64 <= 0.6 * other as f64);
		// A size already in the broadcast, from the camera, isn't made again.
		let duplicate = above
			.iter()
			.any(|other| other.width.min(other.height) == size.width.min(size.height));
		if distinct && !duplicate {
			above.push(size);
			fitted.push((wanted, size));
		}
	}
	fitted
}

/// The sizes made here, once the camera's own size is known.
#[cfg(feature = "transcode")]
async fn made_sizes(
	ladder: Ladder,
	taken: Vec<(u32, u32)>,
	broadcast: moq_net::broadcast::Producer,
	mut catalog: moq_mux::catalog::Producer,
) -> anyhow::Result<()> {
	let (width, height) = source_size(&catalog).await;
	let source = Size { width, height };
	let taken: Vec<Size> = taken
		.into_iter()
		.map(|(width, height)| Size { width, height })
		.collect();
	let fitted = fit(source, &ladder.made, &taken);
	if fitted.is_empty() {
		tracing::info!(?source, "no size to make below the source");
		return std::future::pending().await;
	}
	tracing::info!(?source, sizes = ?fitted.iter().map(|(_, size)| *size).collect::<Vec<_>>(), "making sizes");

	// moq-transcode publishes its own catalog into whatever broadcast it is given, and readers must
	// see one. So it runs into a broadcast of its own that is never announced, and each of its sizes is
	// a track of the real broadcast, listed in the real catalog, whose frames are forwarded from the
	// private one while the real one has a reader. Its frames carry the source's timestamps, group for
	// group, so they share the camera picture's timeline exactly.
	let private = moq_tokio::origin::spawn();
	let output = private
		.create_broadcast("transcode")
		.context("failed to create the transcoder's broadcast")?;
	let mut config = moq_transcode::Config::default();
	config.ladder = moq_transcode::Ladder::new(fitted.iter().map(|(wanted, _)| {
		moq_transcode::Rung::new(wanted.height, moq_net::bandwidth::Rate::from_bps(wanted.bitrate))
	}))
	.context("invalid ladder")?;
	let transcoder = moq_transcode::Transcoder::new(broadcast.consume(), output.clone(), config)?;
	let made = output.consume();

	let mut tasks = tokio::task::JoinSet::new();
	tasks.spawn(async move {
		let result = transcoder.run().await;
		tracing::warn!(?result, "the transcoder stopped");
		Ok(result?)
	});
	// moq-transcode names a size `video/<height>p` for the height it is asked for, and again with a
	// revision (`video/360p.2`) each time it resolves its ladder anew, as it does when the source's
	// catalog entry changes: its old track ends, and readers follow the new name. The broadcast keeps
	// one name for each size, so which of the transcoder's tracks it is now is followed here.
	let theirs: HashMap<String, String> = fitted
		.iter()
		.map(|(wanted, size)| (format!("video/{}p", wanted.height), video_name(size.width, size.height)))
		.collect();
	let (current, following) = tokio::sync::watch::channel(HashMap::new());
	tasks.spawn(mirror_catalog(made.clone(), theirs, catalog.clone(), current));
	for (wanted, size) in fitted {
		let name = video_name(size.width, size.height);
		let created = broadcast
			.create_track(name.as_str(), catalog.track_info(hang::catalog::PRIORITY.video))
			.with_context(|| format!("failed to create {name}"))?;
		// Listed now, as the browser publisher lists its sizes before encoding any: the transcoder's
		// own entry replaces it.
		let hint = provisional_hint(size.width, size.height, ladder.frame_rate, wanted.bitrate);
		let entry = provisional_config(&hint);
		let listed = name.clone();
		catalog.mutate(move |catalog| {
			catalog.video.remove(&listed);
			if let Err(err) = catalog.video.insert(&listed, entry) {
				tracing::warn!(name = %listed, %err, "could not list a made size");
			}
		})?;
		tasks.spawn(forward(name, created, made.clone(), following.clone(), ladder.linger));
	}
	while let Some(result) = tasks.join_next().await {
		result.context("a making task panicked")??;
	}
	Ok(())
}

/// Without the `transcode` feature, no size is made here.
#[cfg(not(feature = "transcode"))]
async fn made_sizes(
	_ladder: Ladder,
	_taken: Vec<(u32, u32)>,
	_broadcast: moq_net::broadcast::Producer,
	_catalog: moq_mux::catalog::Producer,
) -> anyhow::Result<()> {
	anyhow::bail!("`--size` needs a moq built with the `transcode` feature")
}

/// A provisional hint as a catalog entry, in the legacy container.
#[cfg(feature = "transcode")]
fn provisional_config(hint: &moq_mux::catalog::VideoHint) -> VideoConfig {
	let mut config = VideoConfig::new(hint.codec.clone().expect("a provisional hint names its codec"));
	config.coded_width = hint.coded_width;
	config.coded_height = hint.coded_height;
	config.framerate = hint.framerate;
	config.bitrate = hint.bitrate;
	config.optimize_for_latency = hint.optimize_for_latency;
	config.container = hang::catalog::Container::Legacy;
	config
}

/// The name moq-transcode gave a size's first track, and its revision: `video/360p.2` is
/// (`video/360p`, 2), and `video/360p` (`video/360p`, 1).
#[cfg(feature = "transcode")]
fn revision_of(name: &str) -> (&str, u32) {
	match name.rsplit_once('.') {
		Some((base, revision)) => match revision.parse() {
			Ok(revision) => (base, revision),
			Err(_) => (name, 1),
		},
		None => (name, 1),
	}
}

/// Copy the transcoder's entry for each size into the broadcast's catalog, under the broadcast's name
/// for it, whenever it changes, and say which of the transcoder's tracks each size is now (`current`,
/// by the broadcast's name). `theirs` maps the transcoder's first name for each size to the broadcast's.
#[cfg(feature = "transcode")]
async fn mirror_catalog(
	made: moq_net::broadcast::Consumer,
	theirs: HashMap<String, String>,
	mut catalog: moq_mux::catalog::Producer,
	current: tokio::sync::watch::Sender<HashMap<String, String>>,
) -> anyhow::Result<()> {
	let mut subscriber = made
		.track(hang::Catalog::DEFAULT_NAME)?
		.subscribe(None)
		.await
		.context("failed to read the transcoder's catalog")?;
	while let Some(mut group) = subscriber.recv_group().await? {
		while let Some(frame) = group.read_frame().await? {
			let derived: hang::Catalog = hang::Catalog::from_slice(&frame.payload)?;
			// The latest revision of each size, by the broadcast's name for it.
			let mut latest: HashMap<String, (u32, String, VideoConfig)> = HashMap::new();
			for (name, mut config) in derived.video.renditions {
				let (base, revision) = revision_of(&name);
				let Some(ours) = theirs.get(base) else { continue };
				if latest.get(ours).is_some_and(|(seen, _, _)| *seen >= revision) {
					continue;
				}
				config.optimize_for_latency = Some(true);
				latest.insert(ours.clone(), (revision, name, config));
			}
			current.send_if_modified(|current| {
				let mut changed = false;
				for (ours, (_, name, _)) in &latest {
					if current.get(ours) != Some(name) {
						current.insert(ours.clone(), name.clone());
						changed = true;
					}
				}
				changed
			});
			let entries: Vec<(String, VideoConfig)> = latest
				.into_iter()
				.map(|(ours, (_, _, config))| (ours, config))
				.collect();
			catalog.mutate(move |catalog| {
				for (name, config) in entries {
					catalog.video.remove(&name);
					if let Err(err) = catalog.video.insert(&name, config) {
						tracing::warn!(%name, %err, "could not list a made size");
					}
				}
			})?;
		}
	}
	Ok(())
}

/// How far back a forwarded size's subscription to the transcoder reaches: enough for a group to be
/// read in full after the next one begins.
#[cfg(feature = "transcode")]
const FORWARD_MAX_AGE: Duration = Duration::from_secs(5);

/// Forward a size's frames from the transcoder while the broadcast's track for it has a reader, and for
/// `linger` after the last one leaves; the transcoder encodes it only while forwarded. Which of the
/// transcoder's tracks it is forwarded from is `following`'s, by the broadcast's name: a new one is
/// taken up as soon as the transcoder names it.
#[cfg(feature = "transcode")]
async fn forward(
	name: String,
	track: moq_net::track::Producer,
	made: moq_net::broadcast::Consumer,
	mut following: tokio::sync::watch::Receiver<HashMap<String, String>>,
	linger: Duration,
) -> anyhow::Result<()> {
	let demand = track.demand();
	// The latest timestamp forwarded. A new subscription to the transcoder starts with the groups it
	// still holds from the last time this size was made, which went out then, and sending them again
	// would take the track back in time.
	let mut forwarded: Option<moq_net::Timestamp> = None;
	loop {
		demand.used().await?;
		let theirs = following.borrow_and_update().get(&name).cloned();
		let Some(theirs) = theirs else {
			// Not in the transcoder's catalog yet.
			tokio::select! {
				changed = following.changed() => changed.context("the transcoder's catalog ended")?,
				() = tokio::time::sleep(Duration::from_secs(2)) => {}
			}
			continue;
		};
		tracing::info!(%name, from = %theirs, "made size wanted: encoding");
		let started = Instant::now();
		// Every group in full: the default budget delivers only the latest group, cancelling one being
		// read as soon as the next begins.
		let subscription = moq_net::track::Subscription::default().with_max_age(FORWARD_MAX_AGE);
		let subscribed = match made.track(&theirs) {
			Ok(made) => made.subscribe(subscription).await,
			Err(err) => Err(err),
		};
		let mut subscriber = match subscribed {
			Ok(subscriber) => subscriber,
			Err(err) => {
				// The transcoder may not have this track (any more): try again while it is wanted.
				tracing::warn!(%name, from = %theirs, %err, "the transcoder has no such size");
				tokio::time::sleep(Duration::from_secs(2)).await;
				continue;
			}
		};
		let mut wanted_at = Instant::now();
		let mut renamed = false;
		'forwarding: loop {
			let group = tokio::select! {
				group = subscriber.recv_group() => match group {
					Ok(group) => group,
					Err(err) => {
						tracing::warn!(%name, %err, "reading the transcoder failed");
						break 'forwarding;
					}
				},
				() = tokio::time::sleep(linger) => {
					if demand.is_used() { wanted_at = Instant::now(); continue } else { break 'forwarding }
				}
				// The transcoder resolved its ladder again: take up its new track.
				changed = following.changed() => {
					changed.context("the transcoder's catalog ended")?;
					if following.borrow().get(&name) == Some(&theirs) { continue }
					tracing::info!(%name, "the transcoder renamed the size: following it");
					renamed = true;
					break 'forwarding;
				}
			};
			let Some(mut group) = group else { break };
			let first = match group.read_frame().await {
				Ok(Some(frame)) => frame,
				Ok(None) => continue,
				Err(err) => {
					tracing::debug!(%name, %err, "a group of the transcoder's was cut short");
					continue;
				}
			};
			if forwarded.is_some_and(|forwarded| first.timestamp <= forwarded) {
				continue;
			}
			let mut out = track.append_group()?;
			forwarded = Some(first.timestamp);
			out.write_frame(first.timestamp, first.payload)?;
			loop {
				match group.read_frame().await {
					Ok(Some(frame)) => {
						forwarded = forwarded.max(Some(frame.timestamp));
						out.write_frame(frame.timestamp, frame.payload)?;
					}
					Ok(None) => break,
					Err(err) => {
						// Cut short: what was forwarded of it stands, and the next group starts afresh.
						tracing::debug!(%name, %err, "a group of the transcoder's was cut short");
						break;
					}
				}
			}
			out.finish()?;
			if demand.is_used() {
				wanted_at = Instant::now();
			} else if wanted_at.elapsed() >= linger {
				break;
			}
		}
		if !renamed {
			tracing::info!(%name, seconds = started.elapsed().as_secs(), "made size no longer wanted: stopped");
		}
	}
}

/// Which H.264 encoder sizes made here would use, as JSON: moq-video opens the best it has, hardware
/// before openh264, as moq-transcode does when a size is wanted. Opened once, at a small size, and
/// closed again. `{"encoder": <name>, "hardware": <bool>}`, or `{"encoder": null, "hardware": false,
/// "error": …}` when none opens.
#[cfg(feature = "transcode")]
pub fn encoder_report() -> anyhow::Result<()> {
	/// What moq-video calls its software encoder.
	const SOFTWARE: &str = "openh264";
	let rate = moq_video::Rate::new(30, 1)?;
	let config = moq_video::encode::Config::new(640, 360, rate);
	let answer = match moq_video::encode::Encoder::new(&config) {
		Ok(encoder) => {
			let name = encoder.name().to_string();
			let hardware = name != SOFTWARE;
			format!("{{\"encoder\":{name:?},\"hardware\":{hardware}}}")
		}
		Err(err) => format!(
			"{{\"encoder\":null,\"hardware\":false,\"error\":{:?}}}",
			err.to_string()
		),
	};
	println!("{answer}");
	Ok(())
}
