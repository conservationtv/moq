//! The `transcode` verb: consume a source broadcast and publish a just-in-time
//! transcoded ladder next to it.
//!
//! The derivative appears at `<broadcast>/transcode.hang` (or `--output`): its
//! catalog references the source renditions directly and adds the lower rungs,
//! which are only decoded and encoded while someone watches (or fetches) them.
//! On an NVIDIA GPU the whole pipeline is GPU-resident (NVDEC -> CUDA resize ->
//! NVENC); otherwise it falls back to software codecs.

use anyhow::Context;

use crate::Net;
use crate::args::MoqSide;

/// Ladder and codec options for the `transcode` verb.
#[derive(usage_rs::Args, Clone)]
#[usage(unknown_flags = "error", args_override_self = false)]
pub struct Args {
	/// The derivative broadcast path. Defaults to `<broadcast>/transcode.hang`.
	#[usage(long)]
	pub output: Option<String>,

	/// A ladder rung as `size:bitrate` (short-side pixels : bits per second), repeatable,
	/// e.g. `--rung 720:2500000 --rung 360:600000`. Short sides and bitrates must
	/// increase together; input order does not matter. Rungs above the source
	/// are dropped; a same-size rung needs a lower known bitrate.
	/// Defaults to a 240p..1080p ladder capped by the default video cap formula.
	#[usage(long = "rung")]
	rungs: Vec<RungArg>,

	/// The video encoder: `auto` (hardware first), `hardware`, `software`, or a
	/// backend name like `nvenc`.
	#[usage(long, default = "auto")]
	pub encoder: String,

	/// The video decoder: `auto` (hardware first), `hardware`, `software`, or a
	/// backend name like `nvdec`.
	#[usage(long, default = "auto")]
	pub decoder: String,

	/// Where decoded frames live: `native` (GPU-backed frames stay resident from
	/// decode through encode) or `cpu` (decode to CPU pixels, resize on the CPU).
	#[usage(long, default = "native")]
	frames: OutputArg,

	/// Encoder sessions that may serve viewers at once, across live rungs and fetched
	/// groups; one more opens briefly to probe a new rung. Hardware encoders cap sessions
	/// per device, so leave room for this plus one. Unlimited by default.
	#[usage(long)]
	encoder_sessions: Option<std::num::NonZeroUsize>,

	/// The render node the decoder and encoders open, such as
	/// `/dev/dri/renderD129`: VA-API opens it, and NVDEC and NVENC the NVIDIA
	/// GPU behind it. Defaults to the first that encodes, decodes, and scales.
	/// Linux only.
	#[usage(
		long,
		env = "MOQ_VAAPI_DEVICE",
		value_hint = usage_rs::ValueHint::FilePath,
		conflicts("--v4l2-encoder", "--v4l2-decoder")
	)]
	pub vaapi_device: Option<std::path::PathBuf>,

	/// The V4L2 M2M encoder node, such as `/dev/video11`. Defaults to the first
	/// that encodes H.264. Linux only.
	#[usage(long, env = "MOQ_V4L2_ENCODER", value_hint = usage_rs::ValueHint::FilePath)]
	pub v4l2_encoder: Option<std::path::PathBuf>,

	/// The V4L2 M2M decoder node, such as `/dev/video10`. Defaults to the first
	/// that decodes H.264. Linux only.
	#[usage(long, env = "MOQ_V4L2_DECODER", value_hint = usage_rs::ValueHint::FilePath)]
	pub v4l2_decoder: Option<std::path::PathBuf>,
}

/// A `size:bitrate` rung, e.g. `720:2500000`.
///
/// A newtype because Usage builds a value through `FromStr`, and `Rung` is not ours.
#[derive(Clone)]
struct RungArg(moq_transcode::Rung);

impl std::str::FromStr for RungArg {
	type Err = String;

	fn from_str(arg: &str) -> Result<Self, Self::Err> {
		let (size, bitrate) = arg
			.split_once(':')
			.ok_or_else(|| format!("expected size:bitrate, got `{arg}`"))?;
		let size: u32 = size.parse().map_err(|e| format!("invalid short side `{size}`: {e}"))?;
		let bitrate: u64 = bitrate
			.parse()
			.map_err(|e| format!("invalid bitrate `{bitrate}`: {e}"))?;
		Ok(Self(moq_transcode::Rung::new(
			size,
			moq_net::bandwidth::Rate::from_bps(bitrate),
		)))
	}
}

#[derive(Clone, Copy)]
struct OutputArg(moq_video::Output);

impl std::str::FromStr for OutputArg {
	type Err = String;

	fn from_str(arg: &str) -> Result<Self, Self::Err> {
		match arg {
			"native" => Ok(Self(moq_video::Output::Native)),
			"cpu" => Ok(Self(moq_video::Output::Cpu)),
			_ => Err(format!("expected native or cpu, got `{arg}`")),
		}
	}
}

/// Run the transcoder: subscribe to the source through the relay, publish the
/// derivative back through the same session, and serve rungs until either ends.
pub async fn run(moq: MoqSide, args: Args, net: Net) -> anyhow::Result<()> {
	let mut config = moq_transcode::Config::default();
	if !args.rungs.is_empty() {
		config.ladder =
			moq_transcode::Ladder::new(args.rungs.iter().map(|rung| rung.0)).context("invalid --rung ladder")?;
	}
	config.encoder.backend = match args.encoder.as_str() {
		"auto" => moq_video::encode::Backend::Auto,
		"hardware" => moq_video::encode::Backend::Hardware,
		"software" => moq_video::encode::Backend::Software,
		name => moq_video::encode::Backend::Named(name.to_string()),
	};
	config.decoder.backend = match args.decoder.as_str() {
		"auto" => moq_video::decode::Backend::Auto,
		"hardware" => moq_video::decode::Backend::Hardware,
		"software" => moq_video::decode::Backend::Software,
		name => moq_video::decode::Backend::Named(name.to_string()),
	};
	config.output = args.frames.0;
	if let Some(serving) = args.encoder_sessions {
		config.sessions = moq_transcode::Sessions::new(serving);
	}
	config.decoder.device = crate::device(&args.vaapi_device, &args.v4l2_decoder);
	config.encoder.device = crate::device(&args.vaapi_device, &args.v4l2_encoder);

	let source_path = moq_net::Path::try_from(
		moq.broadcast
			.clone()
			.context("`transcode` requires the source broadcast: pass --broadcast <name>")?,
	)?;
	if source_path.is_empty() {
		anyhow::bail!("`transcode` requires the source broadcast: pass --broadcast <name>");
	}
	let output_path = moq_net::Path::try_from(
		args.output
			.clone()
			.unwrap_or_else(|| format!("{source_path}/transcode.hang")),
	)?;

	// Point the derivative catalog at the source renditions so players fetch them from the
	// source directly. An empty reference would name the derivative broadcast itself, which
	// publishes the rungs and nothing else.
	let source = source_path
		.relative(&output_path)
		.with_context(|| format!("`{output_path}` cannot reference the source broadcast `{source_path}`"))?;
	config.source = Some(source).filter(|rel| !rel.is_empty());

	// conservation.tv: the relays the agent sends, held as the cluster's peers.
	if let Some(sockets) = crate::socket::Attachment::new(&moq.sockets) {
		return run_held(&moq, sockets, source_path, output_path, config).await;
	}

	// Publish the derivative through one origin and consume the source through
	// another, over a single auto-reconnecting session.
	let url = moq
		.target
		.url
		.clone()
		.context("`transcode` requires a relay: pass --connect <url> or --relays-socket <path>")?;
	let publish = moq_tokio::origin::spawn();
	let remote = moq_tokio::origin::spawn();
	let session = net
		.client(&moq)?
		.with_publisher(&publish)
		.with_subscriber(remote.clone())
		.connect(url)
		.await
		.context("failed to connect")?;

	let following = Following {
		origin: remote.consume(),
		publish,
		source_path,
		output_path,
		config,
	};
	tokio::select! {
		res = following.run() => res,
		res = session.closed() => Ok(res?),
	}
}

/// conservation.tv: transcode over the relays the agent sends (`--relays-socket`): the cluster's one origin both ways,
/// over the links it holds, so the source is read from, and the derivative published to, whichever relay serves.
///
/// One origin for both directions is safe: [`Following`] follows only the source's path, the derivative is at
/// another, and the origin's hop list keeps a route from coming back. With `upstream` on every entry, the source
/// learned from one relay is never offered to the other. Runs until the source's following fails, the cluster fails,
/// or a signal, and closes the links on the way out, so the relays hear a close rather than a timeout.
async fn run_held(
	moq: &MoqSide,
	sockets: crate::socket::Attachment,
	source_path: moq_net::Path,
	output_path: moq_net::Path,
	config: moq_transcode::Config,
) -> anyhow::Result<()> {
	let mut signals = moq_relay::shutdown::Signals::new()?;
	let (cluster, driver) = moq.cluster(Some(sockets.feed.clone()))?;
	let mut tasks: tokio::task::JoinSet<anyhow::Result<()>> = tokio::task::JoinSet::new();
	tasks.spawn(driver.run());
	let cluster = cluster.with_connect(moq.client.clone(), moq.quic.clone());
	let result = async {
		let started = cluster.clone().start().await.context("cluster failed to start")?;
		tasks.spawn(started.run());
		crate::moq::notify_ready();

		let following = Following {
			origin: cluster.origin.consume(),
			publish: cluster.origin.clone(),
			source_path,
			output_path,
			config,
		};
		tokio::select! {
			result = following.run() => result,
			Some(result) = tasks.join_next() => match result {
				Ok(Ok(())) => anyhow::bail!("the relay links stopped"),
				Ok(Err(err)) => Err(err),
				Err(err) => Err(err).context("a relay link task panicked"),
			},
			() = signals.recv() => Ok(()),
		}
	}
	.await;
	cluster.close().await;
	tasks.shutdown().await;
	sockets.close().await;
	result
}

/// Each source identity owns a fresh derivative, so its timestamps and track names never
/// describe another publisher's content on an existing broadcast.
struct Following {
	origin: moq_net::origin::Consumer,
	publish: moq_net::origin::Producer,
	source_path: moq_net::Path,
	output_path: moq_net::Path,
	config: moq_transcode::Config,
}

impl Following {
	async fn run(self) -> anyhow::Result<()> {
		let mut identities = self.origin.follow(&self.source_path, None)?;
		let mut running = None;
		loop {
			tokio::select! {
				event = identities.available() => match event? {
					Some(source) => {
						let output = self.publish.route(&self.output_path, moq_net::origin::RouteOptions::hidden())?;
						let transcoder = moq_transcode::Transcoder::new(source, output.broadcast().clone(), self.config.clone())?;
						output.announce()?;
						// Drop the old ladder, cancelling its pending requests and rung tasks, only
						// once its successor is announced: the path never goes absent, so followers
						// see a Restart rather than an End.
						drop(running.take());
						tracing::info!(source = %self.source_path, output = %self.output_path, "transcoding");
						// The ladder holds its route, so the output stays announced while it runs.
						running = Some(Box::pin(async move {
							let _output = output;
							transcoder.run().await
						}));
					}
					None => tracing::info!(source = %self.source_path, "offline, waiting for it to return"),
				},
				result = async { running.as_mut().expect("guarded").await }, if running.is_some() => {
					running = None;
					match result {
						Ok(()) => {}
						// The identity ended cleanly before advertising anything to transcode.
						Err(moq_transcode::Error::NoSource) => {
							tracing::info!(source = %self.source_path, "ended before its video was ready, waiting for it to return");
						}
						Err(err) => return Err(err).context("transcoding failed"),
					}
				}
			}
		}
	}
}

/// conservation.tv: which H.264 encoder `transcode --encoder auto` would open on this machine, printed as one JSON
/// line, and exit 0 either way: `{"encoder":<name>,"hardware":<bool>}`, or `{"encoder":null,"hardware":false,
/// "error":…}` when none opens. moq-video opens the best it has, hardware before OpenH264, as moq-transcode does for a
/// rung. Opened once, at a small size, and closed again. The agent parses it (`apps/agent/core/src/binaries/encoder.ts`).
pub fn encoder_report() -> anyhow::Result<()> {
	println!("{}", encoder_line(probe_encoder()));
	Ok(())
}

/// What moq-video calls its software encoder.
const SOFTWARE_ENCODER: &str = "openh264";

/// The name of the encoder `Backend::Auto` opens, or why none opens.
fn probe_encoder() -> Result<String, String> {
	let rate = moq_video::FrameRate::new(30, 1).map_err(|err| err.to_string())?;
	let config = moq_video::encode::Config::new(640, 360, rate);
	moq_video::encode::Encoder::new(&config)
		.map(|encoder| encoder.name().to_string())
		.map_err(|err| err.to_string())
}

/// The line `moq encoder` prints for a probe's outcome.
fn encoder_line(probe: Result<String, String>) -> serde_json::Value {
	match probe {
		Ok(name) => serde_json::json!({ "encoder": name, "hardware": name != SOFTWARE_ENCODER }),
		Err(error) => serde_json::json!({ "encoder": null, "hardware": false, "error": error }),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// The agent's schema (`EncoderReportSchema`): a name or null, `hardware` false for OpenH264, and an error only
	/// when none opens.
	#[test]
	fn the_encoder_line_is_what_the_agent_parses() {
		use serde_json::json;
		assert_eq!(
			encoder_line(Ok("videotoolbox".into())),
			json!({ "encoder": "videotoolbox", "hardware": true })
		);
		assert_eq!(
			encoder_line(Ok("openh264".into())),
			json!({ "encoder": "openh264", "hardware": false })
		);
		let failed = encoder_line(Err("no \"encoder\"\nopened".into()));
		assert_eq!(
			failed,
			json!({ "encoder": null, "hardware": false, "error": "no \"encoder\"\nopened" })
		);
		assert!(!failed.to_string().contains('\n'), "one line, whatever the error says");
	}

	/// A pending source catalog is a real run even before an encoder is needed. Replacing
	/// that source must retire the old derivative and announce a fresh identity immediately.
	#[tokio::test(start_paused = true)]
	async fn a_source_restart_replaces_the_derivative_while_its_catalog_is_pending() {
		restart(true).await;
	}

	#[tokio::test(start_paused = true)]
	async fn a_source_restart_under_the_handle_identity_also_creates_a_new_derivative() {
		restart(false).await;
	}

	/// `named` announces each source under an identity its options name, rather than the one
	/// its route mints.
	async fn restart(named: bool) {
		let origin = moq_tokio::origin::spawn();
		let publish = moq_tokio::origin::spawn();
		let options = || {
			let options = moq_net::origin::RouteOptions::default();
			if named {
				options.with_identity(moq_net::Identity::random(), 0)
			} else {
				options
			}
		};
		let old = origin.route("source", options()).unwrap();
		let _old_dynamic = old.broadcast().requests();
		let mut derivatives = publish.consume().follow("derived", None).unwrap();
		let mut routes = publish.consume().routes();
		let following = Following {
			origin: origin.consume(),
			publish: publish.clone(),
			source_path: moq_net::Path::from_static("source"),
			output_path: moq_net::Path::from_static("derived"),
			config: Default::default(),
		};
		let task = tokio::spawn(following.run());
		let first = next(&mut derivatives).await;
		assert_eq!(next_route(&mut routes).await, moq_net::origin::RouteKind::Start);
		let mut old_catalog = first
			.track(hang::Catalog::DEFAULT_NAME)
			.unwrap()
			.subscribe(None)
			.await
			.unwrap();
		let new = origin.route("source", options()).unwrap();
		let _new_dynamic = new.broadcast().requests();
		let second = next(&mut derivatives).await;
		assert!(!first.is_clone(&second));
		assert_ne!(first.info().identity, second.info().identity);
		assert!(first.is_closed(), "the superseded ladder is retired");
		assert_eq!(
			next_route(&mut routes).await,
			moq_net::origin::RouteKind::Restart,
			"the derivative path never goes absent across a source restart"
		);
		// Dropped with its ladder, the retired catalog ends with an error: a clean end would tell
		// readers the content finished rather than moved to the new identity.
		loop {
			match old_catalog.recv_group().await {
				Ok(Some(_)) => continue,
				Err(_) => break,
				Ok(None) => panic!("the retired catalog ended cleanly"),
			}
		}
		assert!(!second.is_closed(), "the new ladder serves immediately");
		assert!(
			!old.broadcast().consume().is_closed(),
			"replacement does not close the source publisher"
		);
		task.abort();
		assert!(task.await.unwrap_err().is_cancelled());
	}

	/// A source that finishes its catalog before advertising any video is a clean end, so the
	/// command keeps following and the next identity still gets a ladder.
	#[tokio::test(start_paused = true)]
	async fn a_source_ending_before_its_video_waits_for_the_next_identity() {
		let origin = moq_tokio::origin::spawn();
		let publish = moq_tokio::origin::spawn();
		let old = origin
			.route("source", moq_net::origin::RouteOptions::default())
			.unwrap();
		let mut catalog = moq_mux::catalog::Producer::new(&mut old.broadcast().clone(), Default::default()).unwrap();
		let mut derivatives = publish.consume().follow("derived", None).unwrap();
		let following = Following {
			origin: origin.consume(),
			publish: publish.clone(),
			source_path: moq_net::Path::from_static("source"),
			output_path: moq_net::Path::from_static("derived"),
			config: Default::default(),
		};
		let task = tokio::spawn(following.run());
		let first = next(&mut derivatives).await;

		catalog.finish().unwrap();
		kio::clock::timeout(std::time::Duration::from_secs(1), first.closed())
			.await
			.expect("the ladder outlived its source's end");
		assert!(!task.is_finished(), "a clean end stopped following");

		let new = origin
			.route("source", moq_net::origin::RouteOptions::default())
			.unwrap();
		let _new_dynamic = new.broadcast().requests();
		let second = next(&mut derivatives).await;
		assert!(!first.is_clone(&second));
		task.abort();
		assert!(task.await.unwrap_err().is_cancelled());
	}

	/// How the next change to the output path's route is announced.
	async fn next_route(routes: &mut moq_net::origin::Routes) -> moq_net::origin::RouteKind {
		let event = kio::clock::timeout(std::time::Duration::from_secs(1), routes.next())
			.await
			.expect("no route change was announced")
			.expect("the route stream ended");
		assert_eq!(event.announce.prefix.as_str(), "derived");
		event.kind
	}

	/// The next derivative identity announced at the output path.
	async fn next(identities: &mut moq_net::origin::Following) -> moq_net::broadcast::Consumer {
		let start = async {
			loop {
				if let Some(broadcast) = identities.available().await.unwrap() {
					return broadcast;
				}
			}
		};
		kio::clock::timeout(std::time::Duration::from_secs(1), start)
			.await
			.expect("no derivative identity was announced")
	}
}
