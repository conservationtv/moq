//! conservation.tv: `export rtmp --control URL`, the size an export's picture is drawn at, told by
//! whoever runs the export.
//!
//! The URL serves [Server-Sent Events](https://html.spec.whatwg.org/multipage/server-sent-events.html).
//! Each `target` event's data is the size as JSON, `{"width":1280,"height":720}`, or `null` for
//! the best rendition, and the latest one received stands. Other events and comments are ignored.
//! The stream is reconnected whenever it ends or fails, after the server's `retry:` delay or a
//! backoff, and the size last received holds meanwhile.

use std::time::Duration;

use moq_mux::container::flv::VideoTarget;
use tokio::sync::watch;
use url::Url;

/// How long an export waits for the first size before it starts without one.
const FIRST_TARGET: Duration = Duration::from_secs(1);
const RETRY_MIN: Duration = Duration::from_millis(250);
const RETRY_MAX: Duration = Duration::from_secs(5);

/// Follow the sizes `url` sends, until every receiver is dropped.
pub fn follow(url: Url) -> watch::Receiver<Option<VideoTarget>> {
	let (sender, receiver) = watch::channel(None);
	tokio::spawn(run(url, sender));
	receiver
}

/// Wait for the first size `receiver` is sent, up to a second, so the stream starts on the
/// rendition it will keep rather than switching straight away.
pub async fn first(receiver: &mut watch::Receiver<Option<VideoTarget>>) {
	if tokio::time::timeout(FIRST_TARGET, receiver.changed()).await.is_err() {
		tracing::warn!("no picture size from --control yet; starting with the best rendition");
	}
}

async fn run(url: Url, sender: watch::Sender<Option<VideoTarget>>) {
	let client = reqwest::Client::new();
	let mut retry = RETRY_MIN;
	let mut backoff = RETRY_MIN;
	// The query and path may carry a secret, so only the host is logged.
	let host = url.host_str().unwrap_or_default().to_string();

	while !sender.is_closed() {
		let mut events = Events::default();
		match stream(&client, &url, &sender, &mut events).await {
			Ok(()) => tracing::debug!(%host, "--control stream ended"),
			Err(err) => tracing::warn!(%host, %err, "--control stream failed"),
		}
		if let Some(server) = events.retry {
			retry = server;
		}
		if events.received {
			backoff = retry;
		}
		tokio::select! {
			_ = tokio::time::sleep(backoff) => {}
			_ = sender.closed() => return,
		}
		backoff = (backoff * 2).min(RETRY_MAX.max(retry));
	}
}

async fn stream(
	client: &reqwest::Client,
	url: &Url,
	sender: &watch::Sender<Option<VideoTarget>>,
	events: &mut Events,
) -> anyhow::Result<()> {
	let mut response = client
		.get(url.clone())
		.header(reqwest::header::ACCEPT, "text/event-stream")
		.header(reqwest::header::CACHE_CONTROL, "no-store")
		.send()
		.await?
		.error_for_status()?;

	loop {
		let chunk = tokio::select! {
			chunk = response.chunk() => chunk?,
			_ = sender.closed() => return Ok(()),
		};
		let Some(chunk) = chunk else {
			return Ok(());
		};
		for event in events.push(&chunk) {
			if event.kind != "target" {
				continue;
			}
			match serde_json::from_str::<Option<VideoTarget>>(&event.data) {
				Ok(target) => {
					tracing::info!(?target, "picture size from --control");
					sender.send_replace(target);
				}
				Err(err) => tracing::warn!(%err, data = %event.data, "--control target is not a size"),
			}
		}
	}
}

/// An event as the stream dispatches it.
struct Event {
	kind: String,
	data: String,
}

/// An event stream's parser, by the HTML standard's rules: lines end in CRLF, LF or CR, a line
/// starting with `:` is a comment, and a blank line dispatches the event built so far.
#[derive(Default)]
struct Events {
	/// Bytes of a line not yet ended.
	line: Vec<u8>,
	/// The last chunk ended in CR, so a leading LF finishes that line rather than another.
	after_cr: bool,
	kind: String,
	data: String,
	has_data: bool,
	/// The reconnection delay the server set.
	retry: Option<Duration>,
	/// Whether any event was dispatched.
	received: bool,
}

impl Events {
	fn push(&mut self, chunk: &[u8]) -> Vec<Event> {
		let mut dispatched = Vec::new();
		for &byte in chunk {
			let after_cr = std::mem::take(&mut self.after_cr);
			match byte {
				b'\n' if after_cr => {}
				b'\n' | b'\r' => {
					self.after_cr = byte == b'\r';
					let line = std::mem::take(&mut self.line);
					if let Some(event) = self.line_ended(&String::from_utf8_lossy(&line)) {
						dispatched.push(event);
					}
				}
				_ => self.line.push(byte),
			}
		}
		dispatched
	}

	fn line_ended(&mut self, line: &str) -> Option<Event> {
		if line.is_empty() {
			let kind = std::mem::take(&mut self.kind);
			let data = std::mem::take(&mut self.data);
			if !std::mem::take(&mut self.has_data) {
				return None;
			}
			self.received = true;
			let kind = if kind.is_empty() { "message".to_string() } else { kind };
			return Some(Event { kind, data });
		}
		if line.starts_with(':') {
			return None;
		}
		let (field, value) = match line.split_once(':') {
			Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
			None => (line, ""),
		};
		match field {
			"event" => self.kind = value.to_string(),
			"data" => {
				if self.has_data {
					self.data.push('\n');
				}
				self.data.push_str(value);
				self.has_data = true;
			}
			"retry" => {
				if let Ok(ms) = value.parse::<u64>() {
					self.retry = Some(Duration::from_millis(ms));
				}
			}
			_ => {}
		}
		None
	}
}
