//! conservation.tv: a peer list supplied by the process embedding the cluster, and what its links report.
//!
//! The moq CLI (conservationtv/moq's `--relays-socket`) holds the relays an agent sends it as this cluster's peers:
//! the list reaches the dial set the way a `--cluster-api-url` list does, and each dial tells the embedder how its link
//! is doing ([`LinkEvent`]) and which serving link is the uplink ([`Feed::uplink`]). The deployed relays run
//! upstream's code and never build a [`Feed`].

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use moq_tokio::connection::{Monitor, Observation, Phase};

use super::{Peer, PeerKey};

/// A peer list supplied by the embedding process, and what its links report.
#[derive(Clone)]
pub struct Feed {
	/// The whole list, each time it changes. `None` until the first: nothing is dialed before it.
	pub peers: tokio::sync::watch::Receiver<Option<Vec<Peer>>>,
	/// Told what each link sees. `None` reports nothing.
	pub events: Option<tokio::sync::mpsc::UnboundedSender<LinkEvent>>,
	/// The serving link priced lowest, for a caller that samples the uplink.
	pub uplink: Uplink,
}

/// What one link (a peer of the list, by its URL) saw.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkEvent {
	/// The peer's canonical URL, which keys the link. Never carries a token presented in band; but see
	/// [`Self::tokenless`].
	pub peer: String,
	/// The link presents no token, so its URL may be its credential (a relay that reads its token from the path):
	/// never show [`Self::peer`] anywhere.
	pub tokenless: bool,
	/// What the link saw.
	pub state: LinkState,
}

/// Where a link stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkState {
	/// A session serves.
	Connected,
	/// The relay refused the session, or a token presented on it.
	Refused(Refusal),
	/// The relay is draining the session (GOAWAY); a replacement dials while it serves.
	GoingAway,
	/// The session that served has ended; the link redials.
	Ended,
}

/// Why a relay refused, as far as the wire tells.
///
/// The relay closes with `EXPIRED_AUTH_TOKEN` (0x18) for an expired token, `MALFORMED_AUTH_TOKEN` (0x16) for one it
/// cannot read, and `UNAUTHORIZED` (0x2) for any other refusal, an auth server's `forbidden` and `refused` alike; an
/// HTTP 401 or 403 at the handshake is also [`Self::Forbidden`]. [`Self::Refused`] is what is left: an application
/// code of 401 or 403.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
	/// The token has expired (`EXPIRED_AUTH_TOKEN`).
	Expired,
	/// The relay refused the token (`UNAUTHORIZED`, or HTTP 401 / 403).
	Forbidden,
	/// The relay could not read the token (`MALFORMED_AUTH_TOKEN`).
	Malformed,
	/// An application code of 401 or 403.
	Refused,
}

impl Refusal {
	/// The refusal a session error says, or `None` when it is not one (an auth server that is down, a transport
	/// error, a timeout).
	pub fn of_session(err: &moq_net::Error) -> Option<Self> {
		match moq_net::SessionError::from(err) {
			moq_net::SessionError::Expired => Some(Self::Expired),
			moq_net::SessionError::MalformedAuthToken => Some(Self::Malformed),
			moq_net::SessionError::Unauthorized => Some(Self::Forbidden),
			moq_net::SessionError::App(401 | 403) => Some(Self::Refused),
			_ => None,
		}
	}

	/// The refusal a connection error says, or `None` when it is not one.
	pub fn of(err: &moq_tokio::Error) -> Option<Self> {
		if let moq_tokio::Error::MoqNet(err) = err
			&& let Some(refusal) = Self::of_session(err)
		{
			return Some(refusal);
		}
		match err.connect_error() {
			Some(moq_tokio::ConnectError::Unauthorized | moq_tokio::ConnectError::Forbidden) => Some(Self::Forbidden),
			_ => None,
		}
	}

	/// The kind's name in the agent's schema.
	pub fn as_str(self) -> &'static str {
		match self {
			Self::Expired => "expired",
			Self::Forbidden => "forbidden",
			Self::Malformed => "malformed",
			Self::Refused => "refused",
		}
	}
}

/// The serving link priced lowest: a watch of its connection's [`Monitor`], kept by every link's [`Reporter`].
#[derive(Clone)]
pub struct Uplink {
	sender: Arc<tokio::sync::watch::Sender<Option<Monitor>>>,
	links: Arc<Mutex<HashMap<String, (u64, Monitor)>>>,
}

impl Default for Uplink {
	fn default() -> Self {
		Self {
			sender: Arc::new(tokio::sync::watch::Sender::new(None)),
			links: Arc::default(),
		}
	}
}

impl Uplink {
	/// Follow the uplink's monitor: `None` while no link serves.
	pub fn subscribe(&self) -> tokio::sync::watch::Receiver<Option<Monitor>> {
		self.sender.subscribe()
	}

	/// `peer` serves over `monitor` at `cost`, or no longer serves (`None`).
	fn set(&self, peer: &str, serving: Option<(u64, Monitor)>) {
		let mut links = self.links.lock().unwrap_or_else(PoisonError::into_inner);
		match serving {
			Some(link) => {
				links.insert(peer.to_string(), link);
			}
			None => {
				if links.remove(peer).is_none() {
					return;
				}
			}
		}
		self.sender.send_replace(cheapest(&links));
	}
}

/// The serving link priced lowest, then by key, so a tie always picks the same link.
fn cheapest<T: Clone>(links: &HashMap<String, (u64, T)>) -> Option<T> {
	links
		.iter()
		.min_by(|(a, (a_cost, _)), (b, (b_cost, _))| a_cost.cmp(b_cost).then_with(|| a.cmp(b)))
		.map(|(_, (_, link))| link.clone())
}

/// What one peer dial reports, across every session it runs: each state once, as it changes.
/// A live session's phase, as a link's state follows it.
#[derive(Clone, Copy)]
enum Seen {
	Connecting,
	Connected,
	Migrating,
	Down,
}

pub(crate) struct Reporter {
	peer: String,
	events: Option<tokio::sync::mpsc::UnboundedSender<LinkEvent>>,
	uplink: Option<Uplink>,
	tokenless: bool,
	/// The last state sent, if any.
	last: Option<LinkState>,
	/// The tokens presented last.
	presented: Option<Vec<moq_net::auth::Token>>,
	/// The link has served since it last ended, so its loss is an `ended`.
	served: bool,
	/// The live session serves on, but the relay refused the token presented to replace its own: the refusal stands
	/// until a token is taken, rather than a `connected` for the old session saying the link recovered.
	stale: bool,
}

impl Reporter {
	/// A reporter for `peer`'s dial, reporting nothing without a feed.
	pub(crate) fn new(feed: Option<&Feed>, peer: &PeerKey) -> Self {
		Self {
			peer: peer.to_string(),
			events: feed.and_then(|feed| feed.events.clone()),
			uplink: feed.map(|feed| feed.uplink.clone()),
			tokenless: false,
			last: None,
			presented: None,
			served: false,
			stale: false,
		}
	}

	/// The tokens the link presents from now on. A new token refused again is reported again: a refusal is forgotten.
	/// The same tokens presented again (each dial attempt presents its credential) are not new.
	pub(crate) fn presenting(&mut self, tokens: &[moq_net::auth::Token]) {
		self.tokenless = tokens.is_empty();
		if self.presented.as_deref() == Some(tokens) {
			return;
		}
		self.presented = Some(tokens.to_vec());
		if matches!(self.last, Some(LinkState::Refused(_))) {
			self.last = None;
		}
	}

	/// The live session's latest observation, over `monitor`, priced `cost`.
	pub(crate) fn observe(&mut self, observation: &Observation, monitor: &Monitor, cost: Option<u64>) {
		let refusal = match &observation.phase {
			Phase::Connecting { failure, .. }
			| Phase::Disconnected { failure, .. }
			| Phase::Closed { failure, .. }
			| Phase::Migrating { failure, .. } => failure.as_ref().and_then(Refusal::of),
			_ => None,
		};
		let seen = match observation.phase {
			Phase::Connected { .. } => Seen::Connected,
			Phase::Migrating { .. } => Seen::Migrating,
			Phase::Disconnected { .. } | Phase::Closed { .. } => Seen::Down,
			_ => Seen::Connecting,
		};
		let serving = matches!(seen, Seen::Connected | Seen::Migrating);
		self.serving(serving.then(|| (cost.unwrap_or(1), monitor.clone())));
		self.seen(seen, refusal);
	}

	/// The live session is `seen` so, failing with `refusal` if the relay refused it.
	fn seen(&mut self, seen: Seen, refusal: Option<Refusal>) {
		let state = match (seen, refusal) {
			(_, Some(refusal)) => Some(LinkState::Refused(refusal)),
			(Seen::Connected, None) if self.stale => None,
			(Seen::Connected, None) => Some(LinkState::Connected),
			(Seen::Migrating, None) => Some(LinkState::GoingAway),
			(Seen::Down, None) => self.was_connected().then_some(LinkState::Ended),
			(Seen::Connecting, None) => None,
		};
		if let Some(state) = state {
			self.send(state);
		}
	}

	/// The token presented last was taken: the live session accepted it in band, or a replacement presenting it serves.
	pub(crate) fn accepted(&mut self) {
		self.stale = false;
	}

	/// The live session (or its reconnect loop) failed with `err`.
	pub(crate) fn failed(&mut self, err: &moq_tokio::Error) {
		match Refusal::of(err) {
			Some(refusal) => {
				self.serving(None);
				self.send(LinkState::Refused(refusal));
				self.served = false;
				self.stale = false;
			}
			None => self.ended(),
		}
	}

	/// A replacement session presenting a new token failed with `err`; the live one carries on.
	pub(crate) fn replacement_failed(&mut self, err: &moq_tokio::Error) {
		if let Some(refusal) = Refusal::of(err) {
			self.send(LinkState::Refused(refusal));
			self.stale = self.served;
		}
	}

	/// The live session refused a token presented in band with `err`; the live one carries on.
	pub(crate) fn refused_in_band(&mut self, err: &moq_net::Error) {
		if let Some(refusal) = Refusal::of_session(err) {
			self.send(LinkState::Refused(refusal));
			self.stale = self.served;
		}
	}

	/// A dial attempt is over: a link that was serving has ended.
	pub(crate) fn ended(&mut self) {
		self.serving(None);
		if self.was_connected() {
			self.send(LinkState::Ended);
		}
	}

	fn was_connected(&self) -> bool {
		self.served
	}

	fn serving(&self, serving: Option<(u64, Monitor)>) {
		if let Some(uplink) = &self.uplink {
			uplink.set(&self.peer, serving);
		}
	}

	fn send(&mut self, state: LinkState) {
		if self.last == Some(state) {
			return;
		}
		self.last = Some(state);
		match state {
			LinkState::Connected | LinkState::GoingAway => self.served = true,
			LinkState::Ended => {
				self.served = false;
				self.stale = false;
			}
			LinkState::Refused(_) => {}
		}
		if let Some(events) = &self.events {
			let _ = events.send(LinkEvent {
				peer: self.peer.clone(),
				tokenless: self.tokenless,
				state,
			});
		}
	}
}

impl Drop for Reporter {
	/// A dial released (its peer left the list, or the cluster closed) ends its link.
	fn drop(&mut self) {
		self.ended();
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn reporter() -> (Reporter, tokio::sync::mpsc::UnboundedReceiver<LinkEvent>, Uplink) {
		let (events, received) = tokio::sync::mpsc::unbounded_channel();
		let (_, peers) = tokio::sync::watch::channel(None);
		let feed = Feed {
			peers,
			events: Some(events),
			uplink: Uplink::default(),
		};
		let uplink = feed.uplink.clone();
		let reporter = Reporter::new(Some(&feed), &PeerKey::canonicalize("https://relay.example/org"));
		(reporter, received, uplink)
	}

	fn states(received: &mut tokio::sync::mpsc::UnboundedReceiver<LinkEvent>) -> Vec<LinkState> {
		let mut states = Vec::new();
		while let Ok(event) = received.try_recv() {
			states.push(event.state);
		}
		states
	}

	fn session(err: moq_net::SessionError) -> moq_tokio::Error {
		moq_tokio::Error::MoqNet(moq_net::Error::Session(err))
	}

	/// Every row of the kind table: what the CLI sees, and the kind it reports.
	#[test]
	fn each_error_is_its_kind() {
		use moq_net::SessionError as S;
		for (err, kind) in [
			(session(S::Expired), Some(Refusal::Expired)),
			(session(S::MalformedAuthToken), Some(Refusal::Malformed)),
			(session(S::Unauthorized), Some(Refusal::Forbidden)),
			(
				moq_tokio::Error::MoqNet(moq_net::Error::Stream(moq_net::StreamError::Unauthorized)),
				Some(Refusal::Forbidden),
			),
			(
				moq_tokio::Error::MoqNet(moq_net::Error::Expired),
				Some(Refusal::Expired),
			),
			(moq_tokio::ConnectError::Unauthorized.into(), Some(Refusal::Forbidden)),
			(moq_tokio::ConnectError::Forbidden.into(), Some(Refusal::Forbidden)),
			(session(S::App(401)), Some(Refusal::Refused)),
			(session(S::App(403)), Some(Refusal::Refused)),
			// An auth server that is down, a transport error, a timeout: not a refusal.
			(session(S::App(502)), None),
			(session(S::Timeout), None),
			(
				moq_tokio::Error::MoqNet(moq_net::Error::Transport("reset".into())),
				None,
			),
			(moq_tokio::Error::MoqNet(moq_net::Error::IdleTimeout), None),
		] {
			assert_eq!(Refusal::of(&err), kind, "{err}");
		}
	}

	#[test]
	fn a_refusal_is_sent_once_and_again_for_a_new_token() {
		let (mut reporter, mut received, _) = reporter();
		let token: moq_net::auth::Token = "expired".parse().unwrap();
		// Each dial attempt presents its credential again, the same token.
		reporter.presenting(std::slice::from_ref(&token));
		reporter.failed(&session(moq_net::SessionError::Expired));
		reporter.ended();
		reporter.presenting(std::slice::from_ref(&token));
		reporter.failed(&session(moq_net::SessionError::Expired));
		assert_eq!(
			states(&mut received),
			[LinkState::Refused(Refusal::Expired)],
			"not repeated"
		);

		// A dial attempt ending without having connected ends nothing.
		reporter.ended();
		assert_eq!(states(&mut received), []);

		let token: moq_net::auth::Token = "renewed".parse().unwrap();
		reporter.presenting(&[token]);
		reporter.failed(&session(moq_net::SessionError::Expired));
		assert_eq!(
			states(&mut received),
			[LinkState::Refused(Refusal::Expired)],
			"re-armed by the new token"
		);
	}

	#[test]
	fn a_token_refused_beside_a_serving_session_stands_until_one_is_taken() {
		let (mut reporter, mut received, _) = reporter();
		reporter.seen(Seen::Connected, None);
		reporter.replacement_failed(&session(moq_net::SessionError::Expired));
		// The old session serves on, and is observed again: the refusal still stands.
		reporter.seen(Seen::Connected, None);
		assert_eq!(
			states(&mut received),
			[LinkState::Connected, LinkState::Refused(Refusal::Expired)]
		);

		let token: moq_net::auth::Token = "renewed".parse().unwrap();
		reporter.presenting(&[token]);
		reporter.seen(Seen::Connected, None);
		assert_eq!(
			states(&mut received),
			[],
			"a new token is not a recovery until it is taken"
		);
		reporter.replacement_failed(&session(moq_net::SessionError::Expired));
		assert_eq!(
			states(&mut received),
			[LinkState::Refused(Refusal::Expired)],
			"refused again"
		);

		let token: moq_net::auth::Token = "good".parse().unwrap();
		reporter.presenting(&[token]);
		reporter.accepted();
		reporter.seen(Seen::Connected, None);
		assert_eq!(
			states(&mut received),
			[LinkState::Connected],
			"a token taken is a recovery"
		);

		reporter.refused_in_band(&moq_net::Error::Session(moq_net::SessionError::Unauthorized));
		reporter.seen(Seen::Down, None);
		assert_eq!(
			states(&mut received),
			[LinkState::Refused(Refusal::Forbidden), LinkState::Ended],
			"a refused link that served still ends"
		);
	}

	#[test]
	fn a_renewed_token_on_a_serving_link_says_nothing() {
		let (mut reporter, mut received, _) = reporter();
		reporter.send(LinkState::Connected);
		let token: moq_net::auth::Token = "renewed".parse().unwrap();
		reporter.presenting(&[token]);
		reporter.send(LinkState::Connected);
		assert_eq!(states(&mut received), [LinkState::Connected]);
	}

	#[test]
	fn a_link_that_served_ends_once_and_on_drop() {
		let (mut reporter, mut received, _) = reporter();
		reporter.send(LinkState::Connected);
		reporter.send(LinkState::GoingAway);
		reporter.failed(&moq_tokio::Error::MoqNet(moq_net::Error::IdleTimeout));
		reporter.ended();
		assert_eq!(
			states(&mut received),
			[LinkState::Connected, LinkState::GoingAway, LinkState::Ended]
		);

		reporter.send(LinkState::Connected);
		drop(reporter);
		assert_eq!(states(&mut received), [LinkState::Connected, LinkState::Ended]);
	}

	#[test]
	fn the_uplink_is_the_cheapest_serving_link() {
		let mut links = HashMap::new();
		assert_eq!(cheapest::<&str>(&links), None);
		links.insert("b".to_string(), (100, "standby"));
		assert_eq!(cheapest(&links), Some("standby"));
		links.insert("a".to_string(), (1, "placed"));
		assert_eq!(cheapest(&links), Some("placed"));
		links.insert("c".to_string(), (1, "tie"));
		assert_eq!(cheapest(&links), Some("placed"), "a tie goes to the lower key");
		links.remove("a");
		links.remove("c");
		assert_eq!(
			cheapest(&links),
			Some("standby"),
			"the placed relay down, the standby carries it"
		);
	}

	#[test]
	fn a_link_without_a_token_is_marked() {
		let (mut reporter, mut received, _) = reporter();
		reporter.presenting(&[]);
		reporter.send(LinkState::Connected);
		let event = received.try_recv().unwrap();
		assert!(event.tokenless);
		assert_eq!(event.peer, "https://relay.example/org");
	}
}
