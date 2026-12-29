//! FLV muxer.
//!
//! [`Export`] reads a catalog stream and the broadcast it describes, and produces
//! a single FLV byte stream: the file header, the video/audio sequence headers,
//! then one tag per media frame interleaved by timestamp. Legacy H.264 + AAC + MP3
//! are muxed as the classic CodecID tags; HEVC, AV1, VP9, Opus, AC-3, and E-AC-3
//! are muxed as the enhanced-RTMP (E-RTMP) FourCC payloads. Frames flow through
//! [`ExportSource`], which normalizes H.264/H.265 to length-prefixed NALU plus a
//! resolved avcC/hvcC (parsing inline avc3/hev1 parameter sets when needed) and
//! hands the other codecs through unchanged.
//!
//! Narrow renditions with [`Stream::select`](crate::catalog::Stream::select)
//! before construction. By default FLV carries a single video and a single audio
//! stream, so only the best video rendition (see [`Video::ranked`](hang::catalog::Video::ranked))
//! and the best audio rendition (see [`Audio::ranked`](hang::catalog::Audio::ranked))
//! the stream yields are muxed and the rest are ignored. Each pick follows the
//! catalog until the stream header goes out, then stays, following that rendition to another
//! track when the catalog moves it (under a new sequence-header tag when its codec config
//! record changes; a move back in time fails the export). A pick whose track fails ends alone
//! while another track still reads, and continues on the best rendition of its kind and codec
//! that the catalog lists and no track reads, as a publisher that loses a microphone lists the
//! reopened one under a new name. conservation.tv: a pick whose rendition the catalog stops
//! listing is read a moment longer, for its tail, then withdrawn, and continues on a listed
//! rendition of its kind and codec, at once or once the catalog lists one again. With
//! [`with_multitrack`](Export::with_multitrack) every rendition the stream yields
//! is muxed instead, each as an enhanced-RTMP multitrack track addressed by its own
//! track id (use this only for a player that advertised the `Multitrack` capability).

use std::task::Poll;

use super::Error;
use bytes::{BufMut, Bytes, BytesMut};
use hang::catalog::{AV1, AudioCodec, Catalog, Container, Reference, VideoCodec};

use super::{
	AAC_AUDIO_TAG_HEADER, AAC_RAW, AAC_SEQUENCE_HEADER, AUDIO_FORMAT_EX, AUDIO_PACKET_CODED_FRAMES,
	AUDIO_PACKET_MULTITRACK, AUDIO_PACKET_SEQUENCE_START, AVC_NALU, AVC_SEQUENCE_HEADER, FRAME_TYPE_INTER,
	FRAME_TYPE_KEY, MP3_AUDIO_TAG_HEADER, MULTITRACK_ONE_TRACK, TAG_AUDIO, TAG_HEADER_LEN, TAG_VIDEO, VIDEO_CODEC_AVC,
	VIDEO_EX_HEADER, VIDEO_PACKET_CODED_FRAMES, VIDEO_PACKET_MULTITRACK, VIDEO_PACKET_SEQUENCE_START,
};
use crate::catalog::Stream;
use crate::container::consumer::Event;
use crate::container::declared::DeclaredClock;
use crate::container::{ExportSource, Frame};
use moq_net::stats::Bill;

/// Before the header, unbind every track the catalog no longer lists (removed, or disabled) or
/// moved to another track, so the header declares only what the snapshot offers. A single-track
/// stream also follows the best rendition, so a snapshot that lacks it doesn't fix the pick.
/// Unbinding unsubscribes the track; nothing was emitted from it yet.
fn unbind<C: Reference>(
	tracks: &mut Vec<FlvTrack>,
	renditions: &[(&String, &C)],
	multitrack: bool,
	source: &crate::Source,
) {
	let bound = |track: &FlvTrack, (name, config): &(&String, &C)| {
		**name == track.name && track.source.reads(source, name, *config)
	};
	if multitrack {
		tracks.retain(|track| renditions.iter().any(|rendition| bound(track, rendition)));
	} else if !tracks
		.first()
		.zip(renditions.first())
		.is_some_and(|(track, rendition)| bound(track, rendition))
	{
		tracks.clear();
	}
	// Ids follow bind order, so close the gaps an unbind left.
	for (id, track) in tracks.iter_mut().enumerate() {
		track.track_id = id as u8;
	}
}

/// Which FLV payload shape a bound track is muxed as: a legacy CodecID
/// (`Avc`/`Aac`) or an enhanced-RTMP FourCC codec.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Flavor {
	Avc,
	Hevc,
	Av1,
	Vp9,
	Aac,
	Mp3,
	Opus,
	Ac3,
	Eac3,
}

impl Flavor {
	/// The enhanced-RTMP FourCC for this codec, or `None` for the legacy
	/// (CodecID-signaled) AVC, AAC, and MP3 shapes.
	fn fourcc(self) -> Option<[u8; 4]> {
		match self {
			Flavor::Hevc => Some(*b"hvc1"),
			Flavor::Av1 => Some(*b"av01"),
			Flavor::Vp9 => Some(*b"vp09"),
			Flavor::Opus => Some(*b"Opus"),
			Flavor::Ac3 => Some(*b"ac-3"),
			Flavor::Eac3 => Some(*b"ec-3"),
			Flavor::Avc | Flavor::Aac | Flavor::Mp3 => None,
		}
	}

	/// The enhanced-RTMP FourCC to use in multitrack framing, where every codec
	/// (including the ones with a legacy CodecID) is identified by FourCC.
	fn multitrack_fourcc(self) -> [u8; 4] {
		match self {
			Flavor::Avc => *b"avc1",
			Flavor::Aac => *b"mp4a",
			Flavor::Mp3 => *b".mp3",
			// The rest share their single-track FourCC.
			_ => self.fourcc().expect("enhanced flavor has a FourCC"),
		}
	}

	fn is_video(self) -> bool {
		matches!(self, Flavor::Avc | Flavor::Hevc | Flavor::Av1 | Flavor::Vp9)
	}

	fn has_composition_time(self) -> bool {
		matches!(self, Flavor::Avc | Flavor::Hevc)
	}

	/// True if the codec carries an out-of-band config record (emitted as a
	/// sequence-header tag). VP9 / MP3 / AC-3 / E-AC-3 carry their config in band.
	fn has_sequence_header(self) -> bool {
		matches!(
			self,
			Flavor::Avc | Flavor::Hevc | Flavor::Av1 | Flavor::Aac | Flavor::Opus
		)
	}
}

/// Produce an FLV byte stream from a broadcast, following a catalog stream.
///
/// Use [`poll_next`](Self::poll_next) to pull byte chunks. The first chunk is the FLV file
/// header followed by the AVC/AAC sequence headers; each subsequent chunk is the
/// tag for one media frame. Returns `None` when the broadcast ends. Narrow the
/// renditions first with [`Stream::select`](crate::catalog::Stream::select).
///
/// ## Annex-B sources
///
/// Annex-B H.264 (an empty `description`, whatever the codec string) is accepted: an
/// [`Avc1`](crate::codec::h264::Avc1) transform caches the inline SPS/PPS, builds
/// the avcC for the sequence-header tag, and length-prefixes each sample. The
/// header is deferred until that codec config is available (typically the first
/// keyframe). Only Legacy and LOC container tracks (raw codec payloads) are
/// supported; CMAF tracks are rejected.
pub struct Export<S: Stream> {
	source: crate::Source,
	catalog: Option<S>,
	delay: crate::container::Delay,
	/// Frames as tags, encoded only once released.
	jitter: crate::jitter::Buffer<(u8, usize), Tag>,
	/// Emit every rendition as an enhanced-RTMP multitrack track, rather than only
	/// the best video and audio rendition.
	multitrack: bool,

	video: Vec<FlvTrack>,
	audio: Vec<FlvTrack>,

	/// True once the file header and sequence headers have been emitted.
	header_emitted: bool,
	/// The latest catalog, where a track that failed after the header finds a rendition to
	/// continue on.
	listed: Catalog,
	/// Renditions a track left after theirs failed, never picked again while still listed.
	replaced: std::collections::HashSet<String>,
	/// Milliseconds added to every tag's timestamps, so the decode times a declared reorder
	/// depth puts before a group's earliest presentation still fit FLV's unsigned clock.
	shift: u32,
	/// conservation.tv: the size a single-track stream's picture is drawn at, which picks its video
	/// rendition ([`Self::set_video_target`]).
	target: Option<VideoTarget>,
	/// conservation.tv: a switch to the rendition that suits [`Self::target`], under way.
	switching: Option<Switch>,
	/// conservation.tv: a rendition a switch to was given up on, not tried again until the target
	/// changes.
	abandoned: Option<String>,
	/// conservation.tv: a switch was refused for the codec, which is logged only once.
	unswitchable: bool,
	/// conservation.tv: what the delay counts from ([`Self::with_delay_from`]).
	delay_from: crate::container::DelayFrom,
	/// conservation.tv: counting from capture fell back to arrival for want of a clock, which is
	/// logged once each time it happens.
	unclocked: bool,
	/// conservation.tv: wakes the export when an unlisted track is due to be let go of, even if
	/// nothing else arrives by then.
	withdrawing: Option<std::pin::Pin<Box<kio::clock::Sleep>>>,
}

/// conservation.tv: the size a single-track stream's picture is drawn at, in pixels.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct VideoTarget {
	/// The drawn width.
	pub width: u32,
	/// The drawn height.
	pub height: u32,
}

/// conservation.tv: how long a switch may wait for a keyframe of the rendition it moves to.
const SWITCH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// conservation.tv: how long a track the catalog no longer lists is read on, for the tail of a
/// rendition that retires as its track ends, before it is withdrawn. A rendition that leaves the
/// catalog may stay published for other readers, so its end can't be waited for.
const WITHDRAW_AFTER: std::time::Duration = std::time::Duration::from_secs(2);

/// conservation.tv: a switch of the single video track to another rendition, which the old one
/// carries on feeding until the new one lands on a keyframe.
struct Switch {
	name: String,
	config: hang::catalog::VideoConfig,
	source: ExportSource,
	since: kio::clock::Instant,
	/// The keyframe it lands on, once read, waiting for the old rendition to reach it.
	key: Option<(crate::jitter::Arrival<Frame>, Bill)>,
}

/// A frame waiting to go out as a tag.
struct Tag {
	frame: Frame,
	/// The tag timestamp, the authored DTS for a codec with composition time.
	timestamp: u32,
	/// The presentation time on the tag clock.
	presentation: u32,
	/// The codec config record the frame was read under, which a sequence-header tag must
	/// have announced before it.
	record: Option<Bytes>,
	/// Counts its payload once it goes out.
	bill: Bill,
}

/// A frame read, with the config record it was read under and the bill of
/// the source it was read from.
type Held = (crate::jitter::Arrival<Frame>, Option<Bytes>, Bill);

/// A subscribed rendition feeding the muxer.
struct FlvTrack {
	name: String,
	/// The enhanced-RTMP track id, assigned by bind order within its kind. Only
	/// used when muxing multitrack; a single-track FLV stream carries no id.
	track_id: u8,
	source: ExportSource,
	/// A frame read before the header went out, with the bill of the source it was read from.
	pending: Option<(crate::jitter::Arrival<Frame>, Bill)>,
	/// When the source was last empty, before which no frame it holds can have landed.
	empty: kio::clock::Instant,
	read: Read,
	/// The FLV payload shape (legacy CodecID vs enhanced FourCC) to mux this
	/// track as, fixed from its catalog codec when it's bound.
	flavor: Flavor,
	/// A codec config record synthesized at bind time for the sequence-header
	/// tag, used when the catalog (and thus [`ExportSource::description`]) carries
	/// none. Only AV1 needs this today (its av1C is optional in the catalog).
	fallback_description: Option<Bytes>,
	/// The video rendition's catalog entry as last listed.
	config: Option<hang::catalog::VideoConfig>,
	/// The current group's clock, when its rendition declared `reorder` at the group's start,
	/// holding each frame with the config record it was read under and its source's bill.
	declared: Option<DeclaredClock<Held>>,
	/// How far to run the authored decode clock behind the PTS, in FLV milliseconds.
	dts_reserve: u32,
	/// Last authored video DTS, in FLV milliseconds.
	last_dts: Option<u32>,
	/// The config record the last sequence-header tag announced.
	announced: Option<Bytes>,
	/// conservation.tv: the tag timestamp and presentation time of the last frame released.
	released: Option<(u32, u32)>,
	/// conservation.tv: since when the catalog no longer lists the rendition it reads.
	unlisted: Option<kio::clock::Instant>,
}

/// Whether a track still reads its source.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Read {
	Live,
	/// The track ended, cleanly or as a sibling identity went.
	Finished,
	/// The track itself failed. Another rendition of its kind and codec may continue it.
	Lost,
	/// conservation.tv: the catalog stopped listing its rendition, so it is read no more. Another
	/// listed rendition of its kind and codec continues it, this one too once it is listed again.
	Withdrawn,
	/// The track ended before its codec config, so the header left it out: nothing may continue
	/// it, or the file would carry media its header never declared.
	Omitted,
}

impl FlvTrack {
	/// Read `source`, the track the catalog moved this rendition to.
	fn rebind(&mut self, source: ExportSource) {
		self.source = source.continuing(&self.source);
		self.read = Read::Live;
		self.empty = kio::clock::now();
		self.unlisted = None;
	}

	/// Continue this failed track on rendition `name`, read from `source`, returning the
	/// rendition it read before.
	fn replace(&mut self, name: String, source: ExportSource) -> String {
		tracing::info!(track = %name, replaces = %self.name, "continuing a failed rendition");
		self.rebind(source);
		std::mem::replace(&mut self.name, name)
	}

	/// Nothing more is read: the track ended or failed.
	fn finished(&self) -> bool {
		self.read != Read::Live
	}

	/// The tag timestamp of a frame presented at `pts` on the tag clock, on the inferred clock.
	fn tag_timestamp(&self, pts: u32) -> crate::Result<u32> {
		if self.flavor.has_composition_time() {
			author_dts(pts, self.dts_reserve, self.last_dts)
		} else {
			Ok(pts)
		}
	}

	/// Start a group: queue the last one's frames, settled by `arrived`, the keyframe's arrival,
	/// then clock this one at the depth its rendition declares now, or on the inferred clock.
	fn start_group(
		&mut self,
		key: (u8, usize),
		arrived: kio::clock::Instant,
		shift: u32,
		jitter: &mut crate::jitter::Buffer<(u8, usize), Tag>,
	) -> crate::Result<()> {
		self.release(key, Some(arrived), shift, true, jitter)?;
		let depth = match &self.config {
			Some(config) if self.flavor.has_composition_time() => crate::container::declared::depth(config)?,
			_ => None,
		};
		self.declared = depth.map(DeclaredClock::new);
		Ok(())
	}

	/// Queue each frame the declared clock releases, every one when `flush`. A frame held for a
	/// later one is judged as arriving with it, at `settled`.
	fn release(
		&mut self,
		key: (u8, usize),
		settled: Option<kio::clock::Instant>,
		shift: u32,
		flush: bool,
		jitter: &mut crate::jitter::Buffer<(u8, usize), Tag>,
	) -> crate::Result<()> {
		let Some(mut clock) = self.declared.take() else {
			return Ok(());
		};
		let released = (|| {
			while let Some(((mut arrival, record, bill), dts, pts)) = clock.pop(flush)? {
				// A tie the clock moved presents on the tick it moved to.
				if arrival.item.timestamp.as_millis()? != u128::from(pts) {
					arrival.item.timestamp = moq_net::Timestamp::from_millis(pts)?;
				}
				if let Some(settled) = settled {
					arrival.arrived = arrival.arrived.max(settled);
				}
				let timestamp = u32::try_from(dts + i128::from(shift)).map_err(|_| Error::TimestampRange)?;
				self.queue(key, (arrival, record, bill), timestamp, shift, jitter)?;
			}
			Ok::<_, crate::Error>(())
		})();
		self.declared = Some(clock);
		released
	}

	/// Queue `arrival` as a tag decoding at `timestamp`, under the config `record` it was read with,
	/// counted on the `bill` of the source it was read from.
	fn queue(
		&mut self,
		key: (u8, usize),
		(arrival, record, bill): Held,
		timestamp: u32,
		shift: u32,
		jitter: &mut crate::jitter::Buffer<(u8, usize), Tag>,
	) -> crate::Result<()> {
		if self.flavor.has_composition_time() {
			self.last_dts = Some(timestamp);
		}
		let presentation = frame_timestamp_ms(&arrival.item, shift)?;
		let crate::jitter::Arrival {
			arrived,
			read,
			restart,
			sync,
			leading,
			bytes,
			item,
			..
		} = arrival;
		let pushed = jitter.push(
			key,
			crate::jitter::Arrival {
				arrived,
				read,
				deadline_floor: None,
				decode: moq_net::Timestamp::from_millis(u64::from(timestamp))?.try_into()?,
				restart,
				sync,
				leading,
				bytes,
				item: Tag {
					frame: item,
					timestamp,
					presentation,
					record,
					bill,
				},
			},
		)?;
		if pushed == crate::jitter::Push::Late {
			tracing::warn!(
				kind = key.0,
				index = key.1,
				dropped = jitter.dropped(),
				"frame missed its deadline; dropped"
			);
		}
		Ok(())
	}

	/// The out-of-band config record for this track's sequence-header tag, or
	/// `None` for codecs that carry their config in band.
	fn config_record(&self) -> crate::Result<Option<Bytes>> {
		if !self.flavor.has_sequence_header() {
			return Ok(None);
		}
		let record = self
			.source
			.description()
			.or(self.fallback_description.as_ref())
			.ok_or_else(|| Error::MissingConfigRecord(self.name.clone()))?;
		Ok(Some(record.clone()))
	}
}

impl<S: Stream> Export<S> {
	/// Subscribe to `source` and produce FLV byte chunks, driving track
	/// subscription from `catalog`.
	///
	/// `catalog` is any [`Stream`] of catalog snapshots, typically a
	/// [`catalog::Consumer`](crate::catalog::Consumer) directly, or narrowed to
	/// one rendition set via [`Stream::select`](crate::catalog::Stream::select).
	pub fn new(mut source: crate::Source, catalog: S) -> Self {
		// The jitter buffer drops what a join trims or what arrives late, so only what goes out counts.
		source.bill();
		Self {
			source,
			catalog: Some(catalog),
			delay: crate::container::Delay::default(),
			jitter: crate::jitter::Buffer::new(std::time::Duration::ZERO),
			multitrack: false,
			video: Vec::new(),
			audio: Vec::new(),
			header_emitted: false,
			listed: Catalog::default(),
			replaced: Default::default(),
			shift: 0,
			target: None,
			switching: None,
			withdrawing: None,
			abandoned: None,
			unswitchable: false,
			delay_from: crate::container::DelayFrom::Arrival,
			unclocked: false,
		}
	}

	/// Set how far behind the live edge the export plays.
	///
	/// [`Delay::min`](crate::container::Delay::min) releases each frame that long after its decode
	/// time, dropping frames that arrive later, and is where each per-track source starts. A source
	/// whose clock runs further off ours than the output's may follow fails the export once it has
	/// used half of it. [`Delay::max`](crate::container::Delay::max) is how late a source's group may
	/// fall before it is skipped. Zero for both (the default) releases each frame as soon as it is
	/// read and drops none as late, but a stalled group is still skipped once a newer one is ready.
	pub fn with_delay(mut self, delay: crate::container::Delay) -> Self {
		self.delay = delay;
		// conservation.tv: nothing holds an RTMP receiver's clock to ours, so a stall never ends the push.
		self.jitter = crate::jitter::Buffer::new(delay.min.unwrap_or_default()).resync();
		self
	}

	/// conservation.tv: count the delay from each frame's capture rather than its arrival.
	///
	/// With [`DelayFrom::Capture`](crate::container::DelayFrom::Capture), a frame is due the delay
	/// after the wall-clock time its broadcast's `sync.clock` gives it, read against this host's
	/// wall clock, so exports of different broadcasts with one delay go out in step: the delay is
	/// glass to output, and must exceed the slowest source's real latency, past which frames are
	/// dropped as late. A broadcast that advertises no clock falls back to arrival, with a warning;
	/// a clock that appears later is taken up. A codec that reorders decodes its tags
	/// `dts_reserve` before their presentation, so such a stream goes out that much later than
	/// capture plus the delay. Cameras send no B-frames, where it is exact.
	pub fn with_delay_from(mut self, from: crate::container::DelayFrom) -> Self {
		self.delay_from = from;
		self
	}

	/// conservation.tv: put the jitter buffer on the broadcast's capture clock, as the listed
	/// catalog and the tag shift now place it, when the delay counts from capture.
	fn place_wall(&mut self) {
		if self.delay_from != crate::container::DelayFrom::Capture {
			return;
		}
		let zero = self
			.listed
			.sync
			.clock
			.and_then(|clock| clock.wall_clock(moq_net::Timestamp::from_millis(0).ok()?).ok());
		match zero {
			Some(zero) => {
				if std::mem::take(&mut self.unclocked) {
					tracing::info!("the broadcast advertises its clock; --delay-from capture counts from capture");
				}
				// The tag clock runs `shift` ahead of the media's, so its zero is that much earlier.
				let shift = std::time::Duration::from_millis(u64::from(self.shift));
				self.jitter
					.set_wall(Some(crate::jitter::Wall::at_zero(zero).earlier(shift)));
			}
			None => {
				if !std::mem::replace(&mut self.unclocked, true) {
					tracing::warn!("the broadcast advertises no clock; --delay-from capture falls back to arrival");
				}
				self.jitter.set_wall(None);
			}
		}
	}

	/// Mux every rendition as an enhanced-RTMP multitrack track (one FLV stream
	/// carrying several video and/or audio tracks), rather than only the best
	/// video and audio rendition.
	///
	/// Only enable this for a player that advertised the enhanced-RTMP
	/// `Multitrack` capability in its `connect` `capsEx`; a legacy player can't
	/// parse the multitrack framing. Defaults to off.
	pub fn with_multitrack(mut self, multitrack: bool) -> Self {
		self.multitrack = multitrack;
		self
	}

	/// conservation.tv: send the video rendition that suits `target`, the size the picture is drawn
	/// at (`None`: the best, as without one), now and as it changes.
	///
	/// Before the stream header the suiting rendition is bound in place of the best. After it, the
	/// export switches to it at its first keyframe the old rendition reaches, the old one going out
	/// until then, under a new sequence-header tag; only H.264 to H.264. A single-track stream only:
	/// multitrack sends every rendition, and ignores a target.
	pub fn set_video_target(&mut self, target: Option<VideoTarget>) -> crate::Result<()> {
		if self.multitrack || self.target == target {
			return Ok(());
		}
		self.target = target;
		self.abandoned = None;
		if !self.header_emitted {
			let listed = self.listed.clone();
			self.bind_video(&listed)?;
			self.expect_tracks();
			return Ok(());
		}
		self.retarget()
	}

	/// conservation.tv: open (or close) a switch to the rendition that suits the target, once the
	/// header fixed the single video track's codec.
	fn retarget(&mut self) -> crate::Result<()> {
		let Some(track) = self.video.first() else {
			return Ok(());
		};
		if self.multitrack || track.finished() {
			return Ok(());
		}
		let floor = track.config.as_ref().map(|config| config.preference);
		let Some(chosen) = choose_video(&self.listed, self.target, Some(track.flavor), &self.replaced, floor) else {
			return Ok(());
		};
		if chosen == track.name {
			if let Some(switch) = self.switching.take() {
				tracing::info!(rendition = %switch.name, "rendition switch no longer wanted");
			}
			return Ok(());
		}
		if self.switching.as_ref().is_some_and(|switch| switch.name == chosen)
			|| self.abandoned.as_deref() == Some(chosen.as_str())
		{
			return Ok(());
		}
		if track.flavor != Flavor::Avc {
			if !std::mem::replace(&mut self.unswitchable, true) {
				tracing::warn!(rendition = %track.name, "only H.264 switches rendition for the size drawn; keeping it");
			}
			return Ok(());
		}
		let Some(config) = self.listed.video.renditions.get(&chosen).cloned() else {
			return Ok(());
		};
		let Some(source) = ExportSource::for_video(&self.source, &chosen, &config, self.delay)? else {
			return Ok(());
		};
		tracing::info!(from = %track.name, to = %chosen, target = ?self.target, "switching rendition for the size drawn");
		self.switching = Some(Switch {
			name: chosen,
			config,
			source: source.live(),
			since: kio::clock::now(),
			key: None,
		});
		Ok(())
	}

	/// conservation.tv: read the rendition a switch moves to up to its first keyframe after what
	/// went out, and move the video track onto it once the old rendition reaches that keyframe (or
	/// ends): the old rendition's frames queued from there on are taken back, and the keyframe
	/// queued in their place. Returns whether the track moved, whose new source is yet to be read.
	fn advance_switch(&mut self, waiter: &kio::Waiter) -> crate::Result<bool> {
		let (Some(switch), Some(track)) = (self.switching.as_mut(), self.video.first()) else {
			return Ok(false);
		};
		let gave_up = |reason: &str, switch: &Switch| {
			tracing::warn!(rendition = %switch.name, reason, "rendition switch given up; the current one carries on");
		};
		if kio::clock::now().saturating_duration_since(switch.since) > SWITCH_TIMEOUT {
			gave_up("no keyframe in time", switch);
			self.abandoned = self.switching.take().map(|switch| switch.name);
			return Ok(false);
		}
		while switch.key.is_none() {
			let (frame, arrived) = match switch.source.poll_event(waiter) {
				Poll::Ready(Ok(Some(Event::Frame { frame, arrived }))) => (frame, arrived),
				Poll::Ready(Ok(Some(_))) => continue,
				Poll::Ready(Ok(None)) => {
					gave_up("it ended", switch);
					self.abandoned = self.switching.take().map(|switch| switch.name);
					return Ok(false);
				}
				Poll::Ready(Err(err)) => {
					gave_up(&err.to_string(), switch);
					self.abandoned = self.switching.take().map(|switch| switch.name);
					return Ok(false);
				}
				Poll::Pending => return Ok(false),
			};
			// A keyframe at or behind what already went out cannot follow it: the next one.
			let presentation = frame_timestamp_ms(&frame, self.shift)?;
			if !frame.keyframe
				|| !switch.source.header_ready()
				|| track.released.is_some_and(|(_, released)| presentation <= released)
			{
				continue;
			}
			let arrival = crate::jitter::Arrival {
				arrived,
				read: kio::clock::now(),
				deadline_floor: None,
				decode: frame.timestamp.try_into()?,
				restart: 0,
				sync: true,
				leading: false,
				bytes: frame.payload.len(),
				item: frame,
			};
			switch.key = Some((arrival, switch.source.bill()));
		}
		let Some((arrival, _)) = &switch.key else {
			return Ok(false);
		};
		let at = std::time::Duration::try_from(arrival.item.timestamp)?;
		let presentation = frame_timestamp_ms(&arrival.item, self.shift)?;
		// The old rendition goes out until it reaches the keyframe, so nothing between them is missing.
		if !track.finished() && track.source.latest().is_none_or(|latest| latest < at) {
			return Ok(false);
		}
		// What went out meanwhile may have passed it: the next keyframe, then.
		if track.released.is_some_and(|(_, released)| presentation <= released) {
			switch.key = None;
			return self.advance_switch(waiter);
		}

		let Some(Switch {
			name,
			config,
			mut source,
			key: Some((mut arrival, bill)),
			..
		}) = self.switching.take()
		else {
			unreachable!("checked above");
		};
		let key = (0u8, 0usize);
		let track = &mut self.video[0];
		track.release(key, None, self.shift, true, &mut self.jitter)?;
		let taken = self.jitter.truncate(&key, |tag: &Tag| tag.presentation >= presentation);
		source.switched_from(&track.source);
		arrival.restart = source.markers();
		if track.flavor.has_composition_time() {
			self.shift = self.shift.max(config.reorder.map_or(0, u32::from));
		}
		track.last_dts = self
			.jitter
			.last(&key)
			.map(|tag| tag.timestamp)
			.or(track.released.map(|(timestamp, _)| timestamp));
		track.fallback_description = fallback_description(&config);
		track.dts_reserve = dts_reserve(&config);
		track.config = Some(config);
		track.declared = None;
		track.source = source;
		track.read = Read::Live;
		track.empty = kio::clock::now();
		track.pending = Some((arrival, bill));
		let from = std::mem::replace(&mut track.name, name);
		tracing::info!(%from, to = %track.name, taken, "switched rendition for the size drawn");
		// A deeper shift moves the tag clock's zero.
		self.place_wall();
		Ok(true)
	}

	/// The tracks the clock waits on, as bound now.
	fn expect_tracks(&mut self) {
		self.jitter.expect(
			(0..self.video.len())
				.map(|i| (0, i))
				.chain((0..self.audio.len()).map(|i| (1, i))),
		);
	}

	/// Get the next FLV byte chunk, or `None` once the export ends.
	#[cfg_attr(feature = "async", kio::wrapper)]
	pub fn poll_next(&mut self, waiter: &kio::Waiter) -> Poll<crate::Result<Option<Bytes>>> {
		// 1. Drain catalog updates to discover the track layout.
		while let Some(catalog) = self.catalog.as_mut() {
			match catalog.poll_next(waiter)? {
				Poll::Ready(Some(snapshot)) => self.update_catalog(snapshot.value.without_ext())?,
				Poll::Ready(None) => {
					self.catalog = None;
					break;
				}
				Poll::Pending => break,
			}
		}

		self.fill(waiter)?;

		// 3. Emit the header once every track's codec config has resolved.
		if !self.header_emitted {
			if self.header_ready() {
				let header = self.build_header()?;
				self.header_emitted = true;
				return Poll::Ready(Ok(Some(header)));
			}
			// The catalog closed and nothing more can resolve a codec config (no
			// tracks arrived, or every bound track ended first): there's no header.
			if self.catalog.is_none() && (!self.has_tracks() || self.tracks().all(FlvTrack::finished)) {
				return Poll::Ready(Ok(None));
			}
			return Poll::Pending;
		}

		if let Poll::Ready(ready) = self.jitter.poll_next(waiter) {
			let (kind, index) = ready.track;
			return Poll::Ready(Ok(Some(self.encode_frame(kind == 0, index, ready.item)?)));
		}
		if !self.jitter.is_empty() {
			return Poll::Pending;
		}

		// 5. End-of-stream once every subscribed track is drained.
		if self.has_tracks() && self.tracks().all(|t| t.finished() && t.pending.is_none()) {
			if self.catalog.is_none() {
				return Poll::Ready(Ok(None));
			}
		} else if self.catalog.is_none() && !self.has_tracks() {
			return Poll::Ready(Ok(None));
		}

		Poll::Pending
	}

	/// Iterate the subscribed tracks (video first, then audio).
	fn tracks(&self) -> impl Iterator<Item = &FlvTrack> {
		self.video.iter().chain(self.audio.iter())
	}

	fn has_tracks(&self) -> bool {
		!self.video.is_empty() || !self.audio.is_empty()
	}

	#[cfg(test)]
	pub(super) fn next_deadline(&self) -> Option<kio::clock::Instant> {
		self.jitter.next_deadline()
	}

	/// How many frames the export holds between its sources and the output.
	#[cfg(test)]
	pub(super) fn buffered(&self) -> usize {
		self.jitter.len()
	}

	#[cfg(test)]
	pub(super) fn with_replay(mut self) -> Self {
		self.jitter = self.jitter.replay();
		self
	}

	/// Read each track within its jitter window, preserving ingress timing before buffering.
	fn fill(&mut self, waiter: &kio::Waiter) -> crate::Result<()> {
		let mut lost = Vec::new();
		let resumed = self.header_emitted && self.withdraw_unlisted(waiter)?;
		for kind in [0, 1] {
			let count = if kind == 0 { self.video.len() } else { self.audio.len() };
			for index in 0..count {
				loop {
					let track = if kind == 0 {
						&mut self.video[index]
					} else {
						&mut self.audio[index]
					};
					if self.header_emitted && self.jitter.full(&(kind, index), waiter) {
						let _ = track.source.poll_received(waiter);
						break;
					}
					if !self.header_emitted && track.pending.is_some() {
						break;
					}
					let (arrival, bill) = if let Some(pending) = track.pending.take() {
						pending
					} else {
						if track.finished() {
							break;
						}
						let event = match track.source.poll_event(waiter) {
							Poll::Ready(Err(err)) if track.source.lost() => {
								track.read = Read::Lost;
								lost.push((track.name.clone(), err));
								break;
							}
							event => event?,
						};
						let (frame, landed) = match event {
							Poll::Ready(Some(Event::Frame { frame, arrived })) => (frame, arrived),
							// A group that ended or was cut short holds frames no later one can precede.
							Poll::Ready(Some(Event::GroupEnd | Event::Cut { .. })) => {
								track.release((kind, index), None, self.shift, true, &mut self.jitter)?;
								continue;
							}
							Poll::Ready(Some(Event::FrameEnd { .. })) => continue,
							Poll::Ready(None) => {
								track.read = Read::Finished;
								break;
							}
							Poll::Pending => {
								track.empty = kio::clock::now();
								break;
							}
						};
						// Until its codec config resolves, a frame has no sequence header to follow.
						if !track.source.header_ready() {
							continue;
						}
						let arrival = crate::jitter::Arrival {
							arrived: landed.max(track.empty),
							read: kio::clock::now(),
							deadline_floor: None,
							decode: frame.timestamp.try_into()?,
							restart: track.source.markers(),
							sync: kind == 1 || frame.keyframe,
							leading: false,
							bytes: frame.payload.len(),
							item: frame,
						};
						(arrival, track.source.bill())
					};
					if !self.header_emitted {
						track.pending = Some((arrival, bill));
						break;
					}
					let key = (kind, index);
					let record = track.config_record()?;
					if kind == 0 && arrival.item.keyframe {
						track.start_group(key, arrival.arrived, self.shift, &mut self.jitter)?;
					}
					match &mut track.declared {
						Some(clock) => {
							// Clocked in FLV's milliseconds, so the leading frames step a tag tick apart.
							let source = arrival.item.timestamp;
							let arrived = arrival.arrived;
							clock.push((arrival, record, bill), source.as_millis()? as u64, source)?;
							track.release(key, Some(arrived), self.shift, false, &mut self.jitter)?;
						}
						None => {
							let timestamp = track.tag_timestamp(frame_timestamp_ms(&arrival.item, self.shift)?)?;
							track.queue(key, (arrival, record, bill), timestamp, self.shift, &mut self.jitter)?;
						}
					}
				}
				let track = if kind == 0 {
					&mut self.video[index]
				} else {
					&mut self.audio[index]
				};
				// Nothing settles the frames held when a track ends, so they keep their own arrival.
				if track.finished() && self.header_emitted {
					track.release((kind, index), None, self.shift, true, &mut self.jitter)?;
				}
			}
		}
		let mut continued = resumed;
		for (name, err) in lost {
			continued |= self.survive(&name, err)?;
		}
		// conservation.tv: a switch that lands moves the track onto a source read next.
		if self.header_emitted && !self.multitrack {
			continued |= self.advance_switch(waiter)?;
		}
		// A continued track's new source is read now, since nothing else would wake the export for it.
		if continued {
			return self.fill(waiter);
		}
		Ok(())
	}

	/// conservation.tv: note since when the catalog no longer lists each track's rendition.
	fn note_unlisted(&mut self, catalog: &Catalog) {
		let now = kio::clock::now();
		for track in &mut self.video {
			let listed = catalog.video.renditions.contains_key(&track.name);
			track.unlisted = if listed { None } else { track.unlisted.or(Some(now)) };
		}
		for track in &mut self.audio {
			let listed = catalog.audio.renditions.contains_key(&track.name);
			track.unlisted = if listed { None } else { track.unlisted.or(Some(now)) };
		}
	}

	/// conservation.tv: stop reading each track the catalog stopped listing [`WITHDRAW_AFTER`]
	/// ago, unless a switch is moving it to a listed rendition, and continue it on a listed one of
	/// its kind and codec if there is one. Returns whether a track continued.
	fn withdraw_unlisted(&mut self, waiter: &kio::Waiter) -> crate::Result<bool> {
		let now = kio::clock::now();
		let due = |track: &FlvTrack| {
			track.read == Read::Live
				&& track
					.unlisted
					.is_some_and(|since| now.saturating_duration_since(since) >= WITHDRAW_AFTER)
		};
		let switching = !self.multitrack && self.switching.is_some();
		let mut withdrawn = false;
		for (index, track) in self.video.iter_mut().enumerate() {
			if due(track) && !(switching && index == 0) {
				tracing::info!(track = %track.name, "rendition no longer listed; reading it no more");
				track.source.stop();
				track.read = Read::Withdrawn;
				withdrawn = true;
			}
		}
		for track in &mut self.audio {
			if due(track) {
				tracing::info!(track = %track.name, "rendition no longer listed; reading it no more");
				track.source.stop();
				track.read = Read::Withdrawn;
				withdrawn = true;
			}
		}
		self.wake_to_withdraw(waiter);
		if !withdrawn {
			return Ok(false);
		}
		self.replace_lost()
	}

	/// conservation.tv: arm a wake for when the next unlisted track is due, so a track that is
	/// unlisted and silent is still let go of on time.
	fn wake_to_withdraw(&mut self, waiter: &kio::Waiter) {
		let due = self
			.video
			.iter()
			.chain(&self.audio)
			.filter(|track| track.read == Read::Live)
			.filter_map(|track| track.unlisted)
			.min()
			.map(|since| since.saturating_add(WITHDRAW_AFTER));
		let Some(due) = due else {
			self.withdrawing = None;
			return;
		};
		let timer = self
			.withdrawing
			.get_or_insert_with(|| Box::pin(kio::clock::sleep_until(due)));
		if timer.deadline() != due {
			timer.as_mut().reset(due);
		}
		if waiter.poll_future(timer.as_mut()).is_ready() {
			// Already due, as a switch under way holds it: look again a little later.
			timer
				.as_mut()
				.reset(kio::clock::now().saturating_add(std::time::Duration::from_millis(100)));
			let _ = waiter.poll_future(timer.as_mut());
		}
	}

	/// Whether the export outlives the failure of track `name`, which [`Self::fill`] ended.
	///
	/// A listed rendition of its kind and codec continues it at once. Otherwise, while another
	/// track still reads, only that rendition ends: a publisher that loses a source, such as a
	/// microphone, may list a replacement, which continues it then. With nothing left reading,
	/// the failure is the export's, as before. Returns whether a track continued on another rendition.
	fn survive(&mut self, name: &str, err: crate::Error) -> crate::Result<bool> {
		let continued = self.replace_lost()?;
		// A withdrawn track waits for its catalog to list a rendition again.
		if self
			.tracks()
			.all(|track| track.finished() && track.read != Read::Withdrawn)
		{
			return Err(err);
		}
		if self
			.tracks()
			.any(|track| track.name == name && track.read == Read::Lost)
		{
			tracing::warn!(track = name, %err, "rendition failed; the export keeps its other media");
		}
		Ok(continued)
	}

	/// Continue each track that failed after the header on a listed rendition no track reads,
	/// of its kind and codec, best first: the header fixed the tag shape, so a rendition of
	/// another codec cannot continue it. Returns whether a track continued, whose new source has
	/// yet to be polled.
	///
	/// conservation.tv: so is a withdrawn one, a single video track on the rendition that suits
	/// its target. Only a failed rendition is kept from continuing a track again.
	fn replace_lost(&mut self) -> crate::Result<bool> {
		if !self.header_emitted {
			return Ok(false);
		}
		let mut continued = false;
		for index in 0..self.video.len() {
			let track = &self.video[index];
			if !matches!(track.read, Read::Lost | Read::Withdrawn) {
				continue;
			}
			// Never onto a lower preference than it had, such as a picture for previews alone.
			let floor = track.config.as_ref().map(|config| config.preference);
			let kept = |config: &hang::catalog::VideoConfig| floor.is_none_or(|floor| config.preference >= floor);
			let suited = (!self.multitrack)
				.then(|| choose_video(&self.listed, self.target, Some(track.flavor), &self.replaced, floor))
				.flatten()
				.and_then(|name| {
					let config = self.listed.video.renditions.get(&name)?;
					self.unread(&self.video, &name, &config.container)
						.then(|| (name.clone(), config.clone()))
				});
			let Some((name, config)) = suited.or_else(|| {
				self.listed
					.video
					.ranked()
					.find(|(name, config)| {
						video_flavor(config).ok() == Some(track.flavor)
							&& kept(config) && self.unread(&self.video, name, &config.container)
					})
					.map(|(name, config)| (name.clone(), config.clone()))
			}) else {
				continue;
			};
			let Some(source) = ExportSource::for_video(&self.source, &name, &config, self.delay)? else {
				continue;
			};
			let track = &mut self.video[index];
			// The replacement's declared depth deepens the shift before its first DTS, as a depth
			// declared after the header does ([`Self::update_catalog`]).
			if track.flavor.has_composition_time() {
				self.shift = self.shift.max(config.reorder.map_or(0, u32::from));
			}
			track.fallback_description = fallback_description(&config);
			track.dts_reserve = dts_reserve(&config);
			track.config = Some(config);
			let failed = track.read == Read::Lost;
			let left = track.replace(name, source);
			if failed {
				self.replaced.insert(left);
			}
			continued = true;
		}
		for index in 0..self.audio.len() {
			let track = &self.audio[index];
			if !matches!(track.read, Read::Lost | Read::Withdrawn) {
				continue;
			}
			let Some((name, config)) = self
				.listed
				.audio
				.ranked()
				.find(|(name, config)| {
					audio_flavor(config).ok() == Some(track.flavor) && self.unread(&self.audio, name, &config.container)
				})
				.map(|(name, config)| (name.clone(), config.clone()))
			else {
				continue;
			};
			let Some(source) = ExportSource::for_audio(&self.source, &name, &config, self.delay)? else {
				continue;
			};
			let failed = self.audio[index].read == Read::Lost;
			let left = self.audio[index].replace(name, source);
			if failed {
				self.replaced.insert(left);
			}
			continued = true;
		}
		Ok(continued)
	}

	/// Whether rendition `name`, carried in `container`, is free to continue a failed track among
	/// `tracks`: none reads it, and none left it after it failed.
	fn unread(&self, tracks: &[FlvTrack], name: &str, container: &Container) -> bool {
		matches!(
			container,
			Container::Legacy | Container::Loc | Container::Raw | Container::Cts
		) && !self.replaced.contains(name)
			&& !tracks.iter().any(|track| track.name == name)
	}

	fn update_catalog(&mut self, mut catalog: Catalog) -> crate::Result<()> {
		self.source.retain_selectable(&mut catalog);

		// A single-track FLV stream binds one rendition of each kind; multitrack
		// binds them all.
		//
		// Only bind before the header is emitted: the header announces the stream's
		// tracks, so a rendition first seen afterward is left unmuxed. Until then a
		// single-track stream rebinds to a better-ranked rendition. A bound rendition the
		// catalog moves to another track follows it, under a new sequence-header tag when
		// its config record changes.
		for track in &mut self.video {
			if let Some(config) = catalog.video.renditions.get(&track.name) {
				// A depth declared after the header deepens the shift, so its group's first DTS stays
				// at or past zero. The shift never shrinks, so tag times keep increasing.
				if self.header_emitted && track.flavor.has_composition_time() {
					self.shift = self.shift.max(config.reorder.map_or(0, u32::from));
				}
				track.config = Some(config.clone());
			}
		}
		self.replaced
			.retain(|name| catalog.video.renditions.contains_key(name) || catalog.audio.renditions.contains_key(name));
		self.listed = catalog.clone();
		if !self.header_emitted {
			self.bind_video(&catalog)?;
			self.bind_audio(&catalog)?;
		} else {
			self.note_unlisted(&catalog);
			self.rebind(&catalog)?;
			self.replace_lost()?;
			if self.target.is_some() {
				self.retarget()?;
			}
			if self.multitrack
				&& (catalog.video.renditions.len() > self.video.len()
					|| catalog.audio.renditions.len() > self.audio.len())
			{
				tracing::warn!("ignoring FLV rendition that appeared after the stream header");
			}
		}

		// A bound track leaving the catalog is read to its own end rather than refused. A
		// publisher retires a rendition as its track finishes or drops, and the catalog
		// update races that end on another stream, so only the track's end can say which it
		// was: a finish ends it cleanly, and a drop is the error the export reports.
		// conservation.tv: for [`WITHDRAW_AFTER`] at most, since a rendition can leave one
		// catalog and stay published for another's readers (`Self::withdraw_unlisted`).
		// Only binding adds tracks, so the clock waits on the bound set as of this update.
		self.expect_tracks();
		self.place_wall();
		Ok(())
	}

	/// Move each bound track the catalog moved to another track or broadcast onto it. The tag
	/// shape is fixed by the header, so the new track must carry the same codec.
	fn rebind(&mut self, catalog: &Catalog) -> crate::Result<()> {
		for track in &mut self.video {
			let Some(config) = catalog.video.renditions.get(&track.name) else {
				continue;
			};
			if track.read == Read::Omitted || track.source.reads(&self.source, &track.name, config) {
				continue;
			}
			if video_flavor(config)? != track.flavor {
				return Err(Error::CodecChanged(track.name.clone()).into());
			}
			ensure_legacy(&config.container, "video", &track.name)?;
			if let Some(source) = ExportSource::for_video(&self.source, &track.name, config, self.delay)? {
				track.fallback_description = fallback_description(config);
				track.dts_reserve = dts_reserve(config);
				track.rebind(source);
			}
		}
		for track in &mut self.audio {
			let Some(config) = catalog.audio.renditions.get(&track.name) else {
				continue;
			};
			if track.read == Read::Omitted || track.source.reads(&self.source, &track.name, config) {
				continue;
			}
			if audio_flavor(config)? != track.flavor {
				return Err(Error::CodecChanged(track.name.clone()).into());
			}
			ensure_legacy(&config.container, "audio", &track.name)?;
			if let Some(source) = ExportSource::for_audio(&self.source, &track.name, config, self.delay)? {
				track.rebind(source);
			}
		}
		Ok(())
	}

	fn bind_video(&mut self, catalog: &Catalog) -> crate::Result<()> {
		let renditions: Vec<_> = if self.multitrack {
			// Name order (the catalog is a BTreeMap), so each keeps a stable track id.
			catalog.video.renditions.iter().collect()
		} else {
			// The best rendition FLV can carry, whatever the names. The rest follow in
			// rank order so a catalog with nothing FLV carries fails on its best one.
			let mut ranked: Vec<_> = catalog.video.ranked().collect();
			ranked.sort_by_key(|(_, config)| {
				video_flavor(config).is_err()
					|| !matches!(
						config.container,
						Container::Legacy | Container::Loc | Container::Raw | Container::Cts
					)
			});
			// conservation.tv: the rendition that suits the size drawn first, when one is set.
			if self.target.is_some()
				&& let Some(chosen) = choose_video(catalog, self.target, None, &self.replaced, None)
				&& let Some(at) = ranked.iter().position(|(name, _)| **name == chosen)
			{
				let chosen = ranked.remove(at);
				ranked.insert(0, chosen);
			}
			ranked
		};

		unbind(&mut self.video, &renditions, self.multitrack, &self.source);

		for (name, config) in renditions {
			if !self.multitrack && !self.video.is_empty() {
				break;
			}
			if self.video.iter().any(|t| &t.name == name) {
				continue;
			}
			let flavor = video_flavor(config)?;
			ensure_legacy(&config.container, "video", name)?;
			let fallback_description = fallback_description(config);
			let Some(source) = ExportSource::for_video(&self.source, name, config, self.delay)? else {
				continue;
			};
			let track_id = u8::try_from(self.video.len()).map_err(|_| Error::TooManyTracks("video"))?;
			self.video.push(FlvTrack {
				name: name.clone(),
				track_id,
				source,
				pending: None,
				empty: kio::clock::now(),
				read: Read::Live,
				flavor,
				fallback_description,
				config: Some(config.clone()),
				declared: None,
				dts_reserve: dts_reserve(config),
				last_dts: None,
				announced: None,
				released: None,
				unlisted: None,
			});
		}
		Ok(())
	}

	fn bind_audio(&mut self, catalog: &Catalog) -> crate::Result<()> {
		let renditions: Vec<_> = if self.multitrack {
			// Name order (the catalog is a BTreeMap), so each keeps a stable track id.
			catalog.audio.renditions.iter().collect()
		} else {
			// The best rendition FLV can carry, whatever the names. The rest follow in
			// rank order so a catalog with nothing FLV carries fails on its best one.
			let mut ranked: Vec<_> = catalog.audio.ranked().collect();
			ranked.sort_by_key(|(_, config)| {
				audio_flavor(config).is_err()
					|| !matches!(
						config.container,
						Container::Legacy | Container::Loc | Container::Raw | Container::Cts
					)
			});
			ranked
		};

		unbind(&mut self.audio, &renditions, self.multitrack, &self.source);

		for (name, config) in renditions {
			if !self.multitrack && !self.audio.is_empty() {
				tracing::warn!("FLV export only supports one audio track; ignoring the rest (enable multitrack)");
				break;
			}
			if self.audio.iter().any(|t| &t.name == name) {
				continue;
			}
			let flavor = audio_flavor(config)?;
			ensure_legacy(&config.container, "audio", name)?;
			let Some(source) = ExportSource::for_audio(&self.source, name, config, self.delay)? else {
				continue;
			};
			let track_id = u8::try_from(self.audio.len()).map_err(|_| Error::TooManyTracks("audio"))?;
			self.audio.push(FlvTrack {
				name: name.clone(),
				track_id,
				source,
				pending: None,
				empty: kio::clock::now(),
				read: Read::Live,
				flavor,
				fallback_description: None,
				config: None,
				declared: None,
				dts_reserve: 0,
				last_dts: None,
				announced: None,
				released: None,
				unlisted: None,
			});
		}
		Ok(())
	}

	/// Header is ready once a bound track and every bound track still reading has resolved its
	/// codec config through its [`ExportSource`] (from the catalog `description` or synthesized by
	/// the Avc3 transform).
	fn header_ready(&self) -> bool {
		// A track that ended before its codec config has no sequence header, and holds nothing back.
		self.tracks().any(|t| t.source.header_ready()) && self.tracks().all(|t| t.finished() || t.source.header_ready())
	}

	/// Build the FLV file header plus every bound track's sequence-header tag.
	fn build_header(&mut self) -> crate::Result<Bytes> {
		let mut out = BytesMut::new();

		// FLV file header: signature, version 1, type flags, data offset = 9.
		out.put_slice(b"FLV");
		out.put_u8(1);
		// A track that ended before its codec config is left out: it has nothing to announce.
		let declared = |track: &FlvTrack| !track.finished() || track.source.header_ready();
		let mut flags = 0u8;
		if self.video.iter().any(declared) {
			flags |= 0x01;
		}
		if self.audio.iter().any(declared) {
			flags |= 0x04;
		}
		out.put_u8(flags);
		out.put_u32(9);
		// PreviousTagSize0 is always zero.
		out.put_u32(0);

		for track in self.video.iter().chain(&self.audio).filter(|track| declared(track)) {
			if let Some(config) = track.config_record()? {
				let (tag_type, body) = self.sequence_header(track, &config);
				write_tag(&mut out, tag_type, 0, &body)?;
			}
		}
		for track in self.video.iter_mut().chain(&mut self.audio) {
			match declared(track) {
				true => track.announced = track.config_record()?,
				false => track.read = Read::Omitted,
			}
		}
		// A group decodes its first `reorder` frames a millisecond apart before its earliest
		// presentation, so the deepest declaration bounds how far before zero a DTS can fall.
		self.shift = self
			.video
			.iter()
			.filter(|track| track.flavor.has_composition_time())
			.filter_map(|track| track.config.as_ref()?.reorder)
			.max()
			.map_or(0, u32::from);
		self.place_wall();

		Ok(out.freeze())
	}

	/// Encode one frame as a single FLV tag, after the sequence-header tag announcing its
	/// config record when the last one announced another.
	fn encode_frame(&mut self, is_video: bool, index: usize, tag: Tag) -> crate::Result<Bytes> {
		let Tag {
			frame,
			timestamp: timestamp_ms,
			presentation: pts_ms,
			record,
			bill,
		} = tag;
		let mut out = BytesMut::with_capacity(TAG_HEADER_LEN + frame.payload.len() + 8);
		let track = match is_video {
			true => &self.video[index],
			false => &self.audio[index],
		};
		if let Some(record) = record.filter(|record| track.announced.as_ref() != Some(record)) {
			let (tag_type, body) = self.sequence_header(track, &record);
			write_tag(&mut out, tag_type, timestamp_ms, &body)?;
			let tracks = match is_video {
				true => &mut self.video,
				false => &mut self.audio,
			};
			tracks[index].announced = Some(record);
		}
		let multitrack = self.multitrack;
		if is_video {
			self.video[index].released = Some((timestamp_ms, pts_ms));
			let track = &self.video[index];
			let flavor = track.flavor;
			let track_id = track.track_id;
			let frame_type = if frame.keyframe {
				FRAME_TYPE_KEY
			} else {
				FRAME_TYPE_INTER
			};
			let cts = if flavor.has_composition_time() {
				composition_time(pts_ms, timestamp_ms)?
			} else {
				0
			};
			let mut body = BytesMut::with_capacity(12 + frame.payload.len());
			if multitrack {
				// Enhanced multitrack CodedFrames: ex-header + framing byte + FourCC +
				// track id, then the per-codec composition time (avc1/hvc1) and payload.
				body.put_u8(VIDEO_EX_HEADER | (frame_type << 4) | VIDEO_PACKET_MULTITRACK);
				body.put_u8((MULTITRACK_ONE_TRACK << 4) | VIDEO_PACKET_CODED_FRAMES);
				body.put_slice(&flavor.multitrack_fourcc());
				body.put_u8(track_id);
				if flavor.has_composition_time() {
					write_i24(&mut body, cts)?;
				}
			} else {
				match flavor.fourcc() {
					// Legacy AVC: CodecID + AVCPacketType + signed composition time.
					None => {
						body.put_u8((frame_type << 4) | VIDEO_CODEC_AVC);
						body.put_u8(AVC_NALU);
						write_i24(&mut body, cts)?;
					}
					// Enhanced FourCC CodedFrames. hvc1 keeps the 3-byte composition
					// time; av01/vp09 omit it.
					Some(fourcc) => {
						body.put_u8(VIDEO_EX_HEADER | (frame_type << 4) | VIDEO_PACKET_CODED_FRAMES);
						body.put_slice(&fourcc);
						if flavor == Flavor::Hevc {
							write_i24(&mut body, cts)?;
						}
					}
				}
			}
			body.put_slice(&frame.payload);
			write_tag(&mut out, TAG_VIDEO, timestamp_ms, &body)?;
		} else {
			let track = &self.audio[index];
			let flavor = track.flavor;
			let track_id = track.track_id;
			let mut body = BytesMut::with_capacity(7 + frame.payload.len());
			if multitrack {
				body.put_u8((AUDIO_FORMAT_EX << 4) | AUDIO_PACKET_MULTITRACK);
				body.put_u8((MULTITRACK_ONE_TRACK << 4) | AUDIO_PACKET_CODED_FRAMES);
				body.put_slice(&flavor.multitrack_fourcc());
				body.put_u8(track_id);
			} else {
				match flavor {
					// Legacy AAC: tag header + AACPacketType (raw frame follows).
					Flavor::Aac => {
						body.put_u8(AAC_AUDIO_TAG_HEADER);
						body.put_u8(AAC_RAW);
					}
					// Legacy MP3: tag header only; the raw frame carries its own config.
					Flavor::Mp3 => body.put_u8(MP3_AUDIO_TAG_HEADER),
					// Enhanced FourCC CodedFrames.
					_ => {
						let fourcc = flavor.fourcc().expect("enhanced audio flavor missing FourCC");
						body.put_u8((AUDIO_FORMAT_EX << 4) | AUDIO_PACKET_CODED_FRAMES);
						body.put_slice(&fourcc);
					}
				}
			}
			body.put_slice(&frame.payload);
			write_tag(&mut out, TAG_AUDIO, timestamp_ms, &body)?;
		}
		// Only once encoding can no longer fail, so a frame the export errors on counts nothing.
		bill.deliver(frame.payload.len() as u64);
		Ok(out.freeze())
	}

	/// The tag type and body of the sequence-header tag announcing `config` for `track`.
	fn sequence_header(&self, track: &FlvTrack, config: &[u8]) -> (u8, BytesMut) {
		let tag_type = match track.flavor.is_video() {
			true => TAG_VIDEO,
			false => TAG_AUDIO,
		};
		let mut body = BytesMut::new();
		if self.multitrack {
			ex_multitrack_sequence_start(
				&mut body,
				tag_type,
				&track.flavor.multitrack_fourcc(),
				track.track_id,
				config,
			);
			return (tag_type, body);
		}
		match track.flavor {
			Flavor::Avc => {
				body.put_u8((FRAME_TYPE_KEY << 4) | VIDEO_CODEC_AVC);
				body.put_u8(AVC_SEQUENCE_HEADER);
				body.put_slice(&[0, 0, 0]); // composition time
				body.put_slice(config);
			}
			Flavor::Hevc => ex_video_sequence_start(&mut body, b"hvc1", config),
			Flavor::Av1 => ex_video_sequence_start(&mut body, b"av01", config),
			Flavor::Aac => {
				body.put_u8(AAC_AUDIO_TAG_HEADER);
				body.put_u8(AAC_SEQUENCE_HEADER);
				body.put_slice(config);
			}
			Flavor::Opus => {
				body.put_u8((AUDIO_FORMAT_EX << 4) | AUDIO_PACKET_SEQUENCE_START);
				body.put_slice(b"Opus");
				body.put_slice(config);
			}
			// Codecs with no out-of-band record are filtered out by `config_record`.
			Flavor::Vp9 | Flavor::Mp3 | Flavor::Ac3 | Flavor::Eac3 => {
				unreachable!("no sequence header for {:?}", track.name)
			}
		}
		(tag_type, body)
	}
}

/// Append one FLV tag (header + body + trailing `PreviousTagSize`) to `out`.
///
/// Errors if `body` exceeds FLV's 24-bit `DataSize` field (16 MiB), which would
/// otherwise be silently truncated into a corrupt header.
fn write_tag(out: &mut BytesMut, tag_type: u8, timestamp_ms: u32, body: &[u8]) -> crate::Result<()> {
	let size: u32 = body
		.len()
		.try_into()
		.ok()
		.filter(|n| *n <= 0x00FF_FFFF)
		.ok_or(Error::TagTooLarge(body.len()))?;
	out.put_u8(tag_type);
	out.put_slice(&size.to_be_bytes()[1..]); // 24-bit data size
	out.put_slice(&timestamp_ms.to_be_bytes()[1..]); // 24-bit timestamp (low)
	out.put_u8((timestamp_ms >> 24) as u8); // timestamp extension (high)
	out.put_slice(&[0, 0, 0]); // stream id
	out.put_slice(body);
	out.put_u32(TAG_HEADER_LEN as u32 + size);
	Ok(())
}

fn ensure_legacy(container: &Container, kind: &'static str, name: &str) -> crate::Result<()> {
	match container {
		Container::Legacy | Container::Loc | Container::Raw | Container::Cts => Ok(()),
		Container::Cmaf { .. } => Err(Error::UnsupportedContainer {
			kind,
			name: name.to_string(),
			container: "cmaf".to_string(),
		}
		.into()),
		other => Err(Error::UnsupportedContainer {
			kind,
			name: name.to_string(),
			container: crate::error::container_kind(other),
		}
		.into()),
	}
}

/// AV1's av1C is optional in the catalog, so synthesize one from the codec struct and the
/// enhanced SequenceStart tag always has a config record.
fn fallback_description(config: &hang::catalog::VideoConfig) -> Option<Bytes> {
	match (&config.codec, config.description.as_ref()) {
		(VideoCodec::AV1(av1), None) => Some(Bytes::copy_from_slice(&av1c_bytes(av1))),
		_ => None,
	}
}

/// conservation.tv: the single-track video rendition that suits `target`, the size drawn: among
/// those FLV carries (of `flavor`, once the header fixed it) and not in `skip`, the smallest whose
/// coded width and height are each at least 98% of the target's, else the largest. Without a
/// target, or a rendition whose size is listed, the best of them, as upstream ranks them.
/// `floor`, the preference of the rendition a track already reads, keeps it from moving onto a
/// lower one, such as a picture for previews alone, when the others leave the catalog.
fn choose_video(
	catalog: &Catalog,
	target: Option<VideoTarget>,
	flavor: Option<Flavor>,
	skip: &std::collections::HashSet<String>,
	floor: Option<i32>,
) -> Option<String> {
	let carried: Vec<_> = catalog
		.video
		.ranked()
		.filter(|(name, config)| {
			let shape = video_flavor(config).ok();
			shape.is_some()
				&& flavor.is_none_or(|flavor| shape == Some(flavor))
				&& matches!(
					config.container,
					Container::Legacy | Container::Loc | Container::Raw | Container::Cts
				) && !skip.contains(*name)
				&& floor.is_none_or(|floor| config.preference >= floor)
		})
		.collect();
	// Only among the highest preference it can carry: a lower one is not to be taken unasked.
	let preferred = carried.first().map(|(_, config)| config.preference);
	let carried: Vec<_> = carried
		.into_iter()
		.filter(|(_, config)| Some(config.preference) == preferred)
		.collect();
	let best = carried.first().map(|(name, _)| (*name).clone());
	let Some(target) = target else {
		return best;
	};
	let sized: Vec<(&String, u32, u32)> = carried
		.iter()
		.filter_map(|(name, config)| Some((*name, config.coded_width?, config.coded_height?)))
		.collect();
	let area = |(_, width, height): &(&String, u32, u32)| u64::from(*width) * u64::from(*height);
	let covers = |(_, width, height): &&(&String, u32, u32)| {
		u64::from(*width) * 100 >= u64::from(target.width) * 98
			&& u64::from(*height) * 100 >= u64::from(target.height) * 98
	};
	sized
		.iter()
		.filter(covers)
		.min_by_key(|rendition| area(rendition))
		.or_else(|| sized.iter().max_by_key(|rendition| area(rendition)))
		.map(|(name, ..)| (*name).clone())
		.or(best)
}

/// [`choose_video`] before the header fixes the codec, for the tests.
#[cfg(test)]
pub(super) fn choose_unfixed(
	catalog: &Catalog,
	target: Option<VideoTarget>,
	skip: &std::collections::HashSet<String>,
) -> Option<String> {
	choose_video(catalog, target, None, skip, None)
}

fn video_flavor(config: &hang::catalog::VideoConfig) -> crate::Result<Flavor> {
	match &config.codec {
		VideoCodec::H264(_) => Ok(Flavor::Avc),
		VideoCodec::H265(_) => Ok(Flavor::Hevc),
		VideoCodec::AV1(_) => Ok(Flavor::Av1),
		VideoCodec::VP9(_) => Ok(Flavor::Vp9),
		other => Err(Error::UnsupportedVideoCodec(other.to_string()).into()),
	}
}

fn audio_flavor(config: &hang::catalog::AudioConfig) -> crate::Result<Flavor> {
	match &config.codec {
		AudioCodec::AAC(_) => Ok(Flavor::Aac),
		AudioCodec::Mp3 => Ok(Flavor::Mp3),
		AudioCodec::Opus => Ok(Flavor::Opus),
		AudioCodec::Ac3 => Ok(Flavor::Ac3),
		AudioCodec::Ec3 => Ok(Flavor::Eac3),
		other => Err(Error::UnsupportedAudioCodec(other.to_string()).into()),
	}
}

/// The frame's presentation time on the tag clock, `shift` milliseconds past its own.
fn frame_timestamp_ms(frame: &Frame, shift: u32) -> crate::Result<u32> {
	u32::try_from(frame.timestamp.as_millis()?)
		.ok()
		.and_then(|pts| pts.checked_add(shift))
		.ok_or_else(|| Error::TimestampRange.into())
}

fn composition_time(pts: u32, dts: u32) -> crate::Result<i32> {
	let cts = i64::from(pts) - i64::from(dts);
	i32::try_from(cts)
		.ok()
		.filter(|cts| (-0x80_0000..=0x7f_ffff).contains(cts))
		.ok_or_else(|| Error::CompositionTimeRange.into())
}

fn write_i24(out: &mut BytesMut, value: i32) -> crate::Result<()> {
	if !(-0x80_0000..=0x7f_ffff).contains(&value) {
		return Err(Error::CompositionTimeRange.into());
	}
	out.put_slice(&(value as u32).to_be_bytes()[1..]);
	Ok(())
}

fn author_dts(pts: u32, reserve: u32, last: Option<u32>) -> crate::Result<u32> {
	let mut dts = pts.saturating_sub(reserve);
	if let Some(prev) = last
		&& dts <= prev
	{
		dts = prev.checked_add(1).ok_or(Error::TimestampRange)?;
	}
	Ok(dts)
}

fn dts_reserve(config: &hang::catalog::VideoConfig) -> u32 {
	config
		.jitter
		.and_then(|t| u32::try_from(t.as_millis()).ok())
		.filter(|reserve| *reserve > 0)
		.unwrap_or(1)
}

/// Append an enhanced-RTMP video `SequenceStart` tag body: ex-header + FourCC +
/// the codec config record.
fn ex_video_sequence_start(body: &mut BytesMut, fourcc: &[u8; 4], config: &[u8]) {
	body.put_u8(VIDEO_EX_HEADER | (FRAME_TYPE_KEY << 4) | VIDEO_PACKET_SEQUENCE_START);
	body.put_slice(fourcc);
	body.put_slice(config);
}

/// Append an enhanced-RTMP multitrack `SequenceStart` tag body (a single
/// `OneTrack` record): ex-header + multitrack framing + FourCC + track id + the
/// codec config record. `tag_type` selects the video vs audio ex-header byte.
fn ex_multitrack_sequence_start(body: &mut BytesMut, tag_type: u8, fourcc: &[u8; 4], track_id: u8, config: &[u8]) {
	if tag_type == TAG_VIDEO {
		body.put_u8(VIDEO_EX_HEADER | (FRAME_TYPE_KEY << 4) | VIDEO_PACKET_MULTITRACK);
		body.put_u8((MULTITRACK_ONE_TRACK << 4) | VIDEO_PACKET_SEQUENCE_START);
	} else {
		body.put_u8((AUDIO_FORMAT_EX << 4) | AUDIO_PACKET_MULTITRACK);
		body.put_u8((MULTITRACK_ONE_TRACK << 4) | AUDIO_PACKET_SEQUENCE_START);
	}
	body.put_slice(fourcc);
	body.put_u8(track_id);
	body.put_slice(config);
}

/// Build a minimal `AV1CodecConfigurationRecord` (av1C) from the catalog AV1
/// struct, with an empty `configOBUs` (the sequence header is carried in band).
fn av1c_bytes(av1: &AV1) -> [u8; 4] {
	let high_bitdepth = av1.bit_depth >= 10;
	let twelve_bit = av1.bit_depth >= 12;
	[
		0x81, // marker (1) + version (1)
		((av1.profile & 0x07) << 5) | (av1.level & 0x1f),
		((av1.tier == hang::catalog::Tier::High) as u8) << 7
			| (high_bitdepth as u8) << 6
			| (twelve_bit as u8) << 5
			| (av1.mono_chrome as u8) << 4
			| (av1.chroma_subsampling_x as u8) << 3
			| (av1.chroma_subsampling_y as u8) << 2
			| (av1.chroma_sample_position & 0x03),
		0x00, // no initial presentation delay
	]
}
