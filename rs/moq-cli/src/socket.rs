//! conservation.tv: the sockets the agent hosts for this process, from the CLI's side.
//!
//! The agent (`apps/agent/core/src/gateway/streams/sockets.ts` in conservationtv/conservationtv) listens on a Unix
//! socket, or a named pipe on Windows, for each use, and this process connects to it:
//!
//! - `--relays-socket` and `--rendition-selection-socket` are agent → CLI: after the handshake the agent writes its
//!   latest value, if it has one, and each later value, one compact JSON value and `\n` each. [`follow`] keeps the
//!   latest one that parsed.
//! - `--status-socket` is CLI → agent: one JSON object and `\n` per status, under 4,096 bytes. [`report`] sends them,
//!   and the latest one per link again whenever it reconnects, so an agent that restarted hears the current state.
//!
//! Every connection's first write is `MOQ_SOCKET_SECRET` and `\n`; an agent given anything else (or nothing within
//! 5 s) closes the socket. A socket's path is fixed for the life of this process, so a socket that closes or cannot be
//! reached is reconnected forever, backing off from 100 ms to 2 s: an agent that is gone has taken MediaMTX, and with
//! it this process, along.
//!
//! Nothing here logs a line's content or the secret: a relays line carries tokens.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::de::DeserializeOwned;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, watch};

/// The variable the secret is read from.
pub const SECRET_VAR: &str = "MOQ_SOCKET_SECRET";

/// The longest line [`follow`] reads: a relays list is a few hundred bytes per relay.
const MAX_READ_LINE: u64 = 1024 * 1024;

/// The longest line the agent reads from a client (`MAX_LINE_BYTES` in `sockets.ts`), which drops one sending more.
const MAX_WRITE_LINE: usize = 4096;

/// The first wait before reconnecting, doubled up to [`BACKOFF_MAX`].
const BACKOFF_INITIAL: Duration = Duration::from_millis(100);
const BACKOFF_MAX: Duration = Duration::from_secs(2);

/// The sockets the agent hosts for this process (`--relays-socket`, `--status-socket`), and the secret they take.
#[derive(usage_rs::Args, Clone, Default)]
#[usage(unknown_flags = "error", args_override_self = false)]
pub struct Args {
	/// Hold the relays the agent sends on this socket, the whole list each time it changes: a JSON array of
	/// `{"url","cost","token","upstream"}`. In place of --connect.
	#[usage(
		long = "relays-socket",
		env = "MOQ_RELAYS_SOCKET",
		value_name = "PATH",
		help_heading = "conservation.tv"
	)]
	pub relays: Option<PathBuf>,

	/// Tell the agent on this socket how each relay link is doing: `connected`, `refused` (with its kind), `goaway`,
	/// `ended`. Needs --relays-socket.
	#[usage(
		long = "status-socket",
		env = "MOQ_STATUS_SOCKET",
		value_name = "PATH",
		help_heading = "conservation.tv"
	)]
	pub status: Option<PathBuf>,

	/// The secret every socket is sent first. Declared so the parser knows the variable; read from MOQ_SOCKET_SECRET
	/// only, never typed.
	#[usage(long = "socket-secret", env = "MOQ_SOCKET_SECRET", hide = true)]
	secret: Option<String>,
}

impl Args {
	/// The secret, when the environment gives a non-empty one.
	pub fn secret(&self) -> Option<Secret> {
		self.secret.clone().filter(|secret| !secret.is_empty()).map(Secret)
	}
}

/// The agent's socket secret. Never printed: its `Debug` is `…`.
#[derive(Clone)]
pub struct Secret(String);

impl Secret {
	#[cfg(test)]
	pub fn new(secret: impl Into<String>) -> Self {
		Self(secret.into())
	}
}

impl std::fmt::Debug for Secret {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str("…")
	}
}

/// Either half of a connected socket.
trait Duplex: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Duplex for T {}

/// Connect to the agent's socket at `path`: a filesystem path on POSIX, the pipe's full name (`\\.\pipe\ctv-…`) on
/// Windows, exactly as the agent names it.
async fn connect(path: &Path) -> std::io::Result<Box<dyn Duplex>> {
	#[cfg(unix)]
	{
		Ok(Box::new(tokio::net::UnixStream::connect(path).await?))
	}
	#[cfg(windows)]
	{
		// A pipe whose every instance is taken answers busy; the backoff tries it again.
		let pipe = tokio::net::windows::named_pipe::ClientOptions::new().open(path.as_os_str())?;
		Ok(Box::new(pipe))
	}
}

/// Connect, and send the secret line.
async fn handshake(path: &Path, secret: &Secret) -> std::io::Result<Box<dyn Duplex>> {
	let mut stream = connect(path).await?;
	let mut line = Vec::with_capacity(secret.0.len() + 1);
	line.extend_from_slice(secret.0.as_bytes());
	line.push(b'\n');
	stream.write_all(&line).await?;
	stream.flush().await?;
	Ok(stream)
}

/// How long to wait before the next reconnect.
struct Backoff(Duration);

impl Default for Backoff {
	fn default() -> Self {
		Self(BACKOFF_INITIAL)
	}
}

impl Backoff {
	fn next(&mut self) -> Duration {
		let wait = self.0;
		self.0 = (self.0 * 2).min(BACKOFF_MAX);
		wait
	}

	fn reset(&mut self) {
		self.0 = BACKOFF_INITIAL;
	}
}

/// Follow an agent → CLI socket: the latest value it sent that parsed as `T`, kept while the socket is down. `None`
/// until the first. The task ends once every receiver is dropped.
pub fn follow<T>(path: PathBuf, secret: Secret) -> watch::Receiver<Option<T>>
where
	T: DeserializeOwned + Send + Sync + 'static,
{
	let (sender, receiver) = watch::channel(None);
	tokio::spawn(async move {
		let mut backoff = Backoff::default();
		loop {
			tokio::select! {
				() = sender.closed() => return,
				result = follow_once(&path, &secret, &sender, &mut backoff) => match result {
					Ok(()) => tracing::debug!(path = %path.display(), "the agent closed a socket; reconnecting"),
					Err(err) => tracing::debug!(path = %path.display(), %err, "an agent socket is down; reconnecting"),
				},
			}
			tokio::select! {
				() = sender.closed() => return,
				() = kio::clock::sleep(backoff.next()) => {}
			}
		}
	});
	receiver
}

/// One connection of [`follow`]: ends `Ok` at EOF.
async fn follow_once<T: DeserializeOwned>(
	path: &Path,
	secret: &Secret,
	sender: &watch::Sender<Option<T>>,
	backoff: &mut Backoff,
) -> std::io::Result<()> {
	let stream = handshake(path, secret).await?;
	// The write half is held, unused, so the socket stays open both ways.
	let (read, _write) = tokio::io::split(stream);
	let mut reader = BufReader::new(read);
	let mut line = Vec::new();
	loop {
		line.clear();
		let read = (&mut reader)
			.take(MAX_READ_LINE + 1)
			.read_until(b'\n', &mut line)
			.await?;
		if read == 0 {
			return Ok(());
		}
		if line.last() != Some(&b'\n') {
			if line.len() as u64 > MAX_READ_LINE {
				return Err(std::io::Error::new(
					std::io::ErrorKind::InvalidData,
					"a line longer than 1 MiB",
				));
			}
			// The socket closed partway through a line: not a value.
			return Ok(());
		}
		backoff.reset();
		let text = line.strip_suffix(b"\n").unwrap_or(&line);
		let text = text.strip_suffix(b"\r").unwrap_or(text);
		match serde_json::from_slice::<T>(text) {
			Ok(value) => {
				sender.send_replace(Some(value));
			}
			// Never the line itself: it may hold tokens. serde's error names a position, not content, except for an
			// unknown field or variant, which is a name of the schema's.
			Err(err) => tracing::warn!(
				path = %path.display(),
				line = err.line(),
				column = err.column(),
				category = ?err.classify(),
				"the agent sent a line that is not a valid value; keeping the last one"
			),
		}
	}
}

/// A status line for one link, which [`report`] keeps the latest of per link.
#[derive(Clone, Debug, PartialEq)]
pub struct Status {
	/// Which link it is about: the key it is kept under, never sent.
	pub link: String,
	/// The JSON object sent.
	pub value: serde_json::Value,
}

/// What [`report`] sends to.
pub struct StatusSender {
	sender: mpsc::UnboundedSender<Status>,
	task: tokio::task::JoinHandle<()>,
}

impl StatusSender {
	/// Send `status` to the agent, now if the socket is up, else once it reconnects. Never blocks.
	pub fn send(&self, status: Status) {
		let _ = self.sender.send(status);
	}

	/// Stop, giving whatever is queued up to `flush` to be written.
	pub async fn close(self, flush: Duration) {
		let Self { sender, task } = self;
		drop(sender);
		let _ = kio::clock::timeout(flush, task).await;
	}
}

/// Send status lines to a CLI → agent socket. Each link's latest line is sent again after every reconnect, so an agent
/// that restarted hears the current state. The task ends once every sender is dropped and what was queued is written
/// (or the socket is down).
pub fn report(path: PathBuf, secret: Secret) -> StatusSender {
	let (sender, mut receiver) = mpsc::unbounded_channel::<Status>();
	let task = tokio::spawn(async move {
		// In the order each link first reported, so a reconnect repeats them in order.
		let mut latest: Vec<(String, String)> = Vec::new();
		let mut backoff = Backoff::default();
		loop {
			match handshake(&path, &secret).await {
				Ok(stream) => match report_once(stream, &mut receiver, &mut latest, &mut backoff).await {
					Ok(()) => return,
					Err(err) => tracing::debug!(path = %path.display(), %err, "the status socket closed; reconnecting"),
				},
				Err(err) => tracing::debug!(path = %path.display(), %err, "the status socket is down; reconnecting"),
			}
			// Keep taking statuses meanwhile, so the latest one per link is what is sent.
			let wait = kio::clock::sleep(backoff.next());
			tokio::pin!(wait);
			loop {
				tokio::select! {
					() = &mut wait => break,
					status = receiver.recv() => match status {
						Some(status) => {
							remember(&mut latest, status);
						}
						// Nobody left to report, and no socket to flush to.
						None => return,
					},
				}
			}
		}
	});
	StatusSender { sender, task }
}

/// One connection of [`report`]: every link's latest line, then each new one. Ends `Ok` once every sender is
/// dropped, and with an error once the socket fails or the agent closes it, which the read half sees at once,
/// so an agent that restarted is reconnected to even while no status changes.
async fn report_once(
	stream: Box<dyn Duplex>,
	receiver: &mut mpsc::UnboundedReceiver<Status>,
	latest: &mut Vec<(String, String)>,
	backoff: &mut Backoff,
) -> std::io::Result<()> {
	let (mut read, mut write) = tokio::io::split(stream);
	for (_, line) in latest.iter() {
		write.write_all(line.as_bytes()).await?;
	}
	let mut ignored = [0u8; 256];
	loop {
		tokio::select! {
			status = receiver.recv() => {
				let Some(status) = status else {
					write.flush().await?;
					return Ok(());
				};
				let line = remember(latest, status);
				write.write_all(line.as_bytes()).await?;
				backoff.reset();
			}
			// The agent sends nothing here: any read that ends is the socket closing.
			read = read.read(&mut ignored) => {
				if read? == 0 {
					return Err(std::io::ErrorKind::UnexpectedEof.into());
				}
			}
		}
	}
}

/// Keep `status` as its link's latest line, returning the line.
fn remember(latest: &mut Vec<(String, String)>, status: Status) -> String {
	let mut line = status.value.to_string();
	if line.len() >= MAX_WRITE_LINE {
		// Only a URL could make it this long; the state is what the agent acts on.
		if let serde_json::Value::Object(mut object) = status.value {
			object.remove("url");
			line = serde_json::Value::Object(object).to_string();
		}
	}
	line.push('\n');
	match latest.iter_mut().find(|(link, _)| *link == status.link) {
		Some((_, kept)) => kept.clone_from(&line),
		None => latest.push((status.link, line.clone())),
	}
	line
}

/// How long the status writer is given at exit to send the last lines (each serving link's `ended`).
const STATUS_FLUSH: Duration = Duration::from_millis(200);

/// The agent's sockets attached to this process: the cluster's peer feed, and the task turning what each link sees
/// into status lines.
pub struct Attachment {
	/// What the cluster dials and reports to.
	pub feed: moq_relay::cluster::Feed,
	forward: Option<(tokio::sync::oneshot::Sender<()>, tokio::task::JoinHandle<()>)>,
}

impl Attachment {
	/// Follow `--relays-socket` and report on `--status-socket`, when the process is given them. Validated at startup
	/// ([`crate::args::MoqSide::validate`]): the secret is set whenever a socket is.
	pub fn new(args: &Args) -> Option<Self> {
		let relays = args.relays.clone()?;
		let secret = args
			.secret()
			.expect("a socket flag without the secret is refused at startup");
		let peers = follow::<Vec<moq_relay::cluster::Peer>>(relays, secret.clone());
		let (events, forward) = match args.status.clone() {
			Some(path) => {
				let (events, received) = mpsc::unbounded_channel();
				let (stop, stopped) = tokio::sync::oneshot::channel();
				let task = tokio::spawn(forward_statuses(received, report(path, secret), stopped));
				(Some(events), Some((stop, task)))
			}
			None => (None, None),
		};
		Some(Self {
			feed: moq_relay::cluster::Feed {
				peers,
				events,
				uplink: moq_relay::cluster::Uplink::default(),
			},
			forward,
		})
	}

	/// The serving link priced lowest, for `--report`.
	pub fn uplink(&self) -> &moq_relay::cluster::Uplink {
		&self.feed.uplink
	}

	/// Send what the links reported last (call once the cluster is closed, so each serving link has said `ended`),
	/// and give the writer [`STATUS_FLUSH`] to deliver it.
	pub async fn close(self) {
		if let Some((stop, task)) = self.forward {
			let _ = stop.send(());
			let _ = kio::clock::timeout(STATUS_FLUSH * 2, task).await;
		}
	}
}

/// Turn each link's events into status lines until stopped, then flush what is queued.
async fn forward_statuses(
	mut events: mpsc::UnboundedReceiver<moq_relay::cluster::LinkEvent>,
	status: StatusSender,
	mut stop: tokio::sync::oneshot::Receiver<()>,
) {
	loop {
		tokio::select! {
			event = events.recv() => match event {
				Some(event) => status.send(status_of(&event)),
				None => break,
			},
			_ = &mut stop => {
				while let Ok(event) = events.try_recv() {
					status.send(status_of(&event));
				}
				break;
			}
		}
	}
	status.close(STATUS_FLUSH).await;
}

/// The status line for a link's event, in the agent's schema (`MoqStatusSchema`), with the link's URL for its logs.
/// A link that presents no token may carry its credential in its URL, so its URL is left out.
fn status_of(event: &moq_relay::cluster::LinkEvent) -> Status {
	use moq_relay::cluster::LinkState;
	let mut value = match event.state {
		LinkState::Connected => serde_json::json!({ "state": "connected" }),
		LinkState::Refused(kind) => serde_json::json!({ "state": "refused", "kind": kind.as_str() }),
		LinkState::GoingAway => serde_json::json!({ "state": "goaway" }),
		LinkState::Ended => serde_json::json!({ "state": "ended" }),
	};
	if !event.tokenless {
		value["url"] = serde_json::Value::String(event.peer.clone());
	}
	Status {
		link: event.peer.clone(),
		value,
	}
}

#[cfg(all(test, unix))]
mod tests {
	use super::*;
	use tokio::io::AsyncBufReadExt;
	use tokio::net::{UnixListener, UnixStream};

	const SECRET: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
	const WAIT: Duration = Duration::from_secs(5);

	fn listener() -> (tempfile::TempDir, PathBuf, UnixListener) {
		let dir = tempfile::tempdir().unwrap();
		let path = dir.path().join("s.sock");
		let listener = UnixListener::bind(&path).unwrap();
		(dir, path, listener)
	}

	/// Accept a client and read its first line, raw.
	async fn accept(listener: &UnixListener) -> (Vec<u8>, BufReader<UnixStream>) {
		let (stream, _) = kio::clock::timeout(WAIT, listener.accept()).await.unwrap().unwrap();
		let mut stream = BufReader::new(stream);
		let mut first = Vec::new();
		stream.read_until(b'\n', &mut first).await.unwrap();
		(first, stream)
	}

	async fn value<T: Clone>(receiver: &mut watch::Receiver<Option<T>>) -> T {
		kio::clock::timeout(WAIT, receiver.wait_for(Option::is_some))
			.await
			.unwrap()
			.unwrap()
			.clone()
			.unwrap()
	}

	#[test]
	fn a_secret_is_never_printed() {
		assert_eq!(format!("{:?}", Secret::new(SECRET)), "…");
	}

	#[tokio::test]
	async fn the_secret_is_the_first_line_and_the_latest_value_stands() {
		let (_dir, path, listener) = listener();
		let mut values = follow::<Vec<u32>>(path, Secret::new(SECRET));
		let (first, mut stream) = accept(&listener).await;
		assert_eq!(
			first,
			format!("{SECRET}\n").into_bytes(),
			"the secret, byte for byte, first"
		);
		assert_eq!(*values.borrow(), None, "nothing until the first line");

		stream.get_mut().write_all(b"[1]\n").await.unwrap();
		assert_eq!(value(&mut values).await, vec![1]);
		values.mark_unchanged();

		// Not a value: skipped, and the last one stands.
		stream
			.get_mut()
			.write_all(b"{\"token\":\"secret-token\"\n")
			.await
			.unwrap();
		stream.get_mut().write_all(b"[2,3]\n").await.unwrap();
		kio::clock::timeout(WAIT, values.changed()).await.unwrap().unwrap();
		assert_eq!(*values.borrow(), Some(vec![2, 3]));
	}

	#[tokio::test]
	async fn a_closed_socket_is_reconnected_and_given_the_secret_again() {
		let (_dir, path, listener) = listener();
		let mut values = follow::<Option<u32>>(path, Secret::new(SECRET));
		let (_, mut stream) = accept(&listener).await;
		stream.get_mut().write_all(b"7\n").await.unwrap();
		assert_eq!(value(&mut values).await, Some(7));
		drop(stream);

		let (first, mut stream) = accept(&listener).await;
		assert_eq!(first, format!("{SECRET}\n").into_bytes());
		assert_eq!(*values.borrow(), Some(Some(7)), "the value is kept while apart");
		values.mark_unchanged();
		stream.get_mut().write_all(b"null\n").await.unwrap();
		kio::clock::timeout(WAIT, values.changed()).await.unwrap().unwrap();
		assert_eq!(*values.borrow(), Some(None));
	}

	#[tokio::test]
	async fn a_socket_not_there_yet_is_waited_for() {
		let dir = tempfile::tempdir().unwrap();
		let path = dir.path().join("later.sock");
		let mut values = follow::<u32>(path.clone(), Secret::new(SECRET));
		kio::clock::sleep(Duration::from_millis(300)).await;
		let listener = UnixListener::bind(&path).unwrap();
		let (_, mut stream) = accept(&listener).await;
		stream.get_mut().write_all(b"1\n").await.unwrap();
		assert_eq!(value(&mut values).await, 1);
	}

	#[tokio::test]
	async fn the_status_writer_repeats_each_links_latest_line_after_a_reconnect() {
		let (_dir, path, listener) = listener();
		let status = report(path, Secret::new(SECRET));
		let line = |link: &str, state: &str| Status {
			link: link.to_string(),
			value: serde_json::json!({ "state": state }),
		};
		status.send(line("a", "connected"));
		let (first, mut stream) = accept(&listener).await;
		assert_eq!(first, format!("{SECRET}\n").into_bytes());
		let mut got = String::new();
		stream.read_line(&mut got).await.unwrap();
		assert_eq!(got, "{\"state\":\"connected\"}\n");

		status.send(line("b", "connected"));
		status.send(line("a", "goaway"));
		for expected in ["{\"state\":\"connected\"}\n", "{\"state\":\"goaway\"}\n"] {
			got.clear();
			stream.read_line(&mut got).await.unwrap();
			assert_eq!(got, expected);
		}
		drop(stream);

		// Noticed at once, without a status to send: the agent restarted, and hears the current state.
		let (first, mut stream) = accept(&listener).await;
		status.send(line("b", "ended"));
		assert_eq!(first, format!("{SECRET}\n").into_bytes());
		let mut lines = Vec::new();
		for _ in 0..3 {
			got.clear();
			kio::clock::timeout(WAIT, stream.read_line(&mut got))
				.await
				.unwrap()
				.unwrap();
			lines.push(got.clone());
		}
		assert_eq!(
			lines,
			[
				"{\"state\":\"goaway\"}\n",
				"{\"state\":\"connected\"}\n",
				"{\"state\":\"ended\"}\n"
			],
			"each link's latest, a first, then what is new"
		);

		status.close(Duration::from_millis(200)).await;
	}

	#[test]
	fn each_link_state_is_a_line_of_the_agents_schema() {
		use moq_relay::cluster::{LinkEvent, LinkState, Refusal};
		let event = |state, tokenless| LinkEvent {
			peer: "https://moq.gra1.example/staging/org".into(),
			tokenless,
			state,
		};
		let url = "https://moq.gra1.example/staging/org";
		for (state, expected) in [
			(
				LinkState::Connected,
				serde_json::json!({ "state": "connected", "url": url }),
			),
			(
				LinkState::GoingAway,
				serde_json::json!({ "state": "goaway", "url": url }),
			),
			(LinkState::Ended, serde_json::json!({ "state": "ended", "url": url })),
			(
				LinkState::Refused(Refusal::Expired),
				serde_json::json!({ "state": "refused", "kind": "expired", "url": url }),
			),
			(
				LinkState::Refused(Refusal::Forbidden),
				serde_json::json!({ "state": "refused", "kind": "forbidden", "url": url }),
			),
			(
				LinkState::Refused(Refusal::Malformed),
				serde_json::json!({ "state": "refused", "kind": "malformed", "url": url }),
			),
			(
				LinkState::Refused(Refusal::Refused),
				serde_json::json!({ "state": "refused", "kind": "refused", "url": url }),
			),
		] {
			assert_eq!(status_of(&event(state, false)).value, expected);
		}
		// A path-token URL is its credential.
		assert_eq!(
			status_of(&event(LinkState::Connected, true)).value,
			serde_json::json!({ "state": "connected" })
		);
	}

	#[test]
	fn a_line_the_agent_would_drop_loses_its_url() {
		let mut latest = Vec::new();
		let line = remember(
			&mut latest,
			Status {
				link: "a".into(),
				value: serde_json::json!({ "state": "connected", "url": "x".repeat(MAX_WRITE_LINE) }),
			},
		);
		assert_eq!(line, "{\"state\":\"connected\"}\n");
	}
}
