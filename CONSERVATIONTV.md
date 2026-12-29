# conservation.tv's moq

This is conservation.tv's fork of [moq-dev/moq](https://github.com/moq-dev/moq), kept for one binary: the `moq` CLI
(`rs/moq-cli`). The conservation.tv agent runs it for every MoQ job it has:

- publishing an exposure to a MoQ gateway (`import rtsp`, from the agent's MediaMTX)
- making smaller sizes of an exposure while they are watched (`transcode`)
- an OBS output's inputs and previews (`export rtmp`, into the agent's MediaMTX)

## Branches and versions

- `conservationtv` carries our changes on top of the upstream release our relays match. Today that is
  `moq-cli-v0.22.2` (the same commit as `libmoq-v0.22.2`, `3b4a56f2d`), the generation of moq-relay 0.22.1, which the
  relays run unpatched. The 0.14 branch is kept at the tag `v0.14.20-ctv.2`.
- Releases are tagged `v<moq-cli version>`, and that version is upstream's with `-ctv.N` appended, such as
  `v0.22.2-ctv.4`. A tag builds the CLI for Linux (x86_64 and arm64, with VA-API and V4L2), macOS (arm64) and Windows
  (x86_64), and publishes a release with `SHA256SUMS`. The sums go in the agent's manifest,
  `apps/agent/rust/core/src/binaries/manifests.rs` in conservationtv/conservationtv.
- Every build is `--no-default-features --features transcode,openh264` (plus `vaapi,v4l2` on Linux). `openh264` is the
  software H.264 encoder, which a machine with no hardware encoder (a Raspberry Pi 5) needs; at 0.22 `transcode` no
  longer brings it. The default features this drops (`nvidia` and the `s3` / `gcs` / `azure` object stores) are ones
  no agent uses.
- A manual run of the `conservationtv` workflow builds every platform without releasing anything.
- To move to a newer upstream, start a branch at the upstream tag and re-apply the changes below (at 0.22 that was a
  rewrite: most of the files they touch had been restructured), reset the version suffix to `-ctv.1`, and check the
  relays run the same protocol generation.

Upstream's own workflows are removed: they publish upstream's packages.

## Changes

Every change is marked `conservation.tv:` in the code.

### `moq encoder`

`moq encoder` prints the H.264 encoder `transcode --encoder auto` would open on this machine, as one JSON line on
stdout, and exits 0 whether one opens or not:

```json
{"encoder":"videotoolbox","hardware":true}
{"encoder":"openh264","hardware":false}
{"encoder":null,"hardware":false,"error":"…"}
```

It is a local verb: it binds no transport and refuses a typed MoQ side. The agent reports it in `status.get`
(`apps/agent/core/src/binaries/encoder.ts`). The code is `encoder_report` in `rs/moq-cli/src/transcode.rs`.

### The agent's sockets (`--relays-socket`, `--status-socket`, `MOQ_SOCKET_SECRET`)

The agent hosts a local socket per use for each `moq` it runs (`apps/agent/core/src/gateway/streams/sockets.ts`): a
Unix socket on macOS and Linux, a named pipe on Windows. The CLI connects to it (`rs/moq-cli/src/socket.rs`):

| Step | Bytes |
| --- | --- |
| The CLI's first write | `MOQ_SOCKET_SECRET` then `\n`; nothing before it, no `\r` |
| Agent → CLI (`--relays-socket`, `--rendition-selection-socket`) | The agent's latest value at once, if it has one, and each later value: one compact JSON value and `\n`. The CLI keeps the latest that parsed; a line that does not parse is logged (never its content) and skipped. |
| CLI → agent (`--status-socket`) | One JSON object and `\n` per status, under 4,096 bytes. Each link's latest line is sent again on every reconnect, so an agent that restarted hears the current state. |

A socket that closes, or is not there yet, is reconnected forever, backing off from 100 ms to 2 s: its path is fixed for
the process. The flag's value is opened exactly as the agent names it (`MoqSockets.pathOf()`), a path on POSIX and
`\\.\pipe\ctv-…` on Windows, with tokio's own Unix socket and named pipe clients (no `interprocess` dependency).

`--relays-socket` and `--status-socket` (`MOQ_RELAYS_SOCKET`, `MOQ_STATUS_SOCKET`) are MoQ-side flags, written before
the verb. `MOQ_SOCKET_SECRET` is declared as a hidden flag's variable: upstream's parser refuses any `MOQ_*` variable no
flag declares, and the agent puts the secret in the environment of every `moq` it runs, `moq encoder` included. They are
refused, before anything connects, when:

| Condition | Error |
| --- | --- |
| `--relays-socket` with `--connect` (or `MOQ_CONNECT`) | `--relays-socket holds the relays itself: drop --connect …` |
| `--relays-socket` with `--cluster-connect`, `--cluster-api-url` or `--cluster-token` | `--relays-socket is this process's only peer list: drop <flag>` |
| `--status-socket` without `--relays-socket` | `--status-socket reports the sessions --relays-socket holds` |
| a socket flag without a non-empty `MOQ_SOCKET_SECRET` | `MOQ_SOCKET_SECRET is required by --<flag>` |
| `--socket-secret` typed | `the socket secret is read from MOQ_SOCKET_SECRET, never an argument` |

### The relays the agent sends, held as the cluster's peers (`--relays-socket`, `--status-socket`)

Every stage of the CLI already runs over upstream's `moq_relay::cluster::Cluster`. A cluster can now be fed its peer
list by the process embedding it (`moq_relay::cluster::Feed`, `rs/moq-relay/src/cluster/feed.rs`), which reaches the
dial set the way a `--cluster-api-url` list does: each line is the whole list, an entry is dialed with its own `cost`,
`token` and `upstream`, a token-only change is presented in band on the live session (moq-lite-07 `AUTH`), a changed
URL is a new dial, a removed entry is closed, `[]` closes every link, and a line that is not a valid list is skipped
whole. An empty `token` presents none (the path-token case). Nothing is dialed before the first line: an import
publishes with nobody to hear, an export waits for the broadcast, and after 10 s a warning is logged.

A relay that stays in the list while it is down is redialed with backoff from a fresh socket, so the CLI finds it once
it is back. The links ping every 500 ms unless `--quic-ping-interval` is set, as the relays ping their peers, so a link
to a relay that died is given up within a second while the other carries the broadcast.

Each link reports on `--status-socket`, one line per link per change, with the link's URL for the agent's logs (left out
when the entry's token is empty, since a path-token URL is its credential):

```json
{"state":"connected","url":"https://moq.gra1…/staging/org/delivery"}
{"state":"refused","kind":"expired","url":"…"}
{"state":"goaway","url":"…"}
{"state":"ended","url":"…"}
```

A refusal is reported once, and again only after a new token is refused. A token refused while the link's session
serves on (the relay refuses it in band, or refuses the replacement dialed to present it) stands as the link's state:
the old session serving is not reported `connected` again until a token is taken (in band, or by a replacement that
serves), and its loss is still `ended`. A link that is down waits out a backoff between dials (up to 30 s while
the relay keeps refusing), but a new token or cost sent for it is dialed at once. At exit each link that served sends `ended`,
and the writer is given 200 ms to deliver it. The relay closes with `EXPIRED_AUTH_TOKEN` (0x18) → `expired`,
`MALFORMED_AUTH_TOKEN` (0x16) → `malformed`, and `UNAUTHORIZED` (0x2) for any other refusal → `forbidden`
(gatekeeper's `refused` included: the wire does not tell them apart); `refused` is left for an application code of 401
or 403. Anything else (an auth server that is down, a transport error) is not a refusal.

`import --report` samples the serving link priced lowest (`Feed::uplink`), since there is no `--connect` connection, so
the report keeps its RTT, loss and send estimate.

The deployed relays run upstream's image and never build a `Feed`. Path-token entries still appear in the CLI's own
`info` logs (the dialer logs the peer's URL with its path); the Cloudflare gateway is the only one with such URLs.

### A relay's cost changes without dropping its link

Upstream redials a peer whose cost changed: the task holding the live session is cancelled and another started, so the
link stops carrying media until the new one connects. The agent re-prices its relays as they go down and come back,
so a failover would drop the one link still carrying the broadcast. A cost change is now handled as a token the live
session refuses already is: the live dial follows its cost (`DialEntry::switch`, `Credential::cost`), dials a
replacement session priced at it, and drains the old session once the replacement serves, so the broadcast is on both
sessions for a moment and never on neither. Only a change of URL, `upstream` or anything else about the dial still
redials. In `rs/moq-relay/src/cluster.rs`.

### `moq transcode` over the agent's sockets

Upstream's `transcode` dials one `--connect` session and bails without one. With `--relays-socket` it runs over the
cluster's links instead (`run_held` in `rs/moq-cli/src/transcode.rs`): the cluster's one origin both ways, so the
source is read from, and the derivative published to, whichever relay serves; with `upstream` on every entry, a
source learned from one relay is never offered to the other. It stops on a signal and closes its links on the way out.
The `--connect` path is upstream's, unchanged.

```
moq --relays-socket P --status-socket P --connect-version moq-lite-07 --broadcast live.hang transcode --rung 360:600000
```

### `export rtmp --rendition-selection-socket`: the size an OBS input is drawn at

Replaces the 0.14 fork's `--control`. The agent sends the size a show draws an input at on
`--rendition-selection-socket` (`MOQ_RENDITION_SELECTION_SOCKET`), one line per change: `{"width":W,"height":H}`, or
`null` for the best rendition. It needs `MOQ_SOCKET_SECRET` and `--connect` (a listener serves many plays; the socket
names one size), and is refused at startup otherwise. The export waits up to 1 s for the first line before dialing
RTMP, so the first picture is already the right one; no line yet is `null`.

The single-track FLV export (`rs/moq-mux/src/container/flv/export.rs`, `Export::set_video_target`) picks, among the
renditions FLV carries, the smallest whose coded width and height are each at least 98% of the size drawn, else the
largest; without a size, upstream's best. Before the stream header it binds that rendition in place of the best.
After it, it switches, H.264 to H.264 only:

- The rendition switched to is read from its live edge while the current one keeps going out. The switch lands on
  its first keyframe after the last frame already sent, once the current rendition has read up to that keyframe.
- Frames of the current rendition queued from that keyframe on are taken back from the jitter buffer
  (`jitter::Buffer::truncate`), and the keyframe goes out in their place under a new sequence-header tag. Nothing
  between them is missing or sent twice, and timestamps never go back.
- A rendition behind the current one (a `transcode` rung, made from it) therefore lands at once, as long as it is
  less than `--delay` behind. One further behind lands at its next keyframe after what went out.
- A switch whose rendition shows no keyframe within 10 s, ends, or fails is given up, and the current rendition
  carries on. It is not tried again until the size changes. A newer size replaces an open switch.
- A rendition the catalog stops listing is read for 2 s more (`WITHDRAW_AFTER`), unless a switch is moving off it,
  so a publisher that drops it has time to stop; then it is let go of, and a single video track continues on a
  listed rendition of its codec. Neither that nor a switch for the size drawn moves it onto a lower preference than
  it had, such as `video/preview`. Without one,
  the export goes on with its other track until the catalog lists one again.
- Multitrack sends every rendition and ignores the size.

`moq_rtmp::Push::video_target` carries the size as a `watch::Receiver`, and `moq_rtmp::VideoTarget` re-exports the
type.

```
MOQ_SOCKET_SECRET=… moq --relays-socket P --status-socket P --broadcast live.hang/transcode.hang \
  export rtmp --connect rtmp://127.0.0.1/live/input --delay 800ms --rendition-selection-socket P
```

### `import rtsp --camera-size`: a camera's other sizes in one broadcast

Replaces the 0.14 fork's `import rtmp --camera-size`. A camera that encodes more than one size is pulled as one
broadcast:

```
moq --relays-socket P --status-socket P --broadcast cam.hang import rtsp --connect rtsp://cam/main \
  --camera-size 640x360@600000=rtsp://cam/sub
```

- The main session's picture is named for its shorter side as the SDP describes it after DESCRIBE (`video/1080p`),
  or `video/source` when the SDP gives no size. Its sound is `audio/source`.
- Each `--camera-size WxH@BITRATE=rtsp://…` is its own RTSP session, muted (its AAC is never SETUP), published as
  `video/<min(W,H)>p` in the main session's catalog under the same `sync.clock`.
- `--camera-preview WxH@BITRATE=rtsp://…` is one more, for previews alone: `video/preview`, at preference -1 where the
  rest are 0. A player choosing by size or bitrate chooses among the highest preference, and so does `export rtmp`
  following the size drawn, so only a reader naming it gets it. It may be H.265, and of a size another picture has.
- A size is pulled once the main session has published its catalog and for as long as the main session runs. A
  size that cannot be pulled is retried with backoff; one that was listed and then lost stays lost until the main
  session restarts. A jump in the main session's timeline restarts the whole broadcast, sizes included.

#### `--camera-audio`: the sound from a session of its own

```
moq … import rtsp --connect rtsp://cam/main --camera-size 640x360@600000=rtsp://cam/sub \
  --camera-audio 'rtsp://cam/axis-media/media.amp?audio=1&video=0'
```

- `--camera-audio URL` is an RTSP session carrying only the camera's sound (on an Axis camera, the media URL with
  `audio=1&video=0`, whose SDP has only an `m=audio` line). The sound is published from it as `audio/source`, and
  the camera's own session is muted (`Tracks::mute`), so it carries only its picture. Names and catalog shape are
  otherwise those above; on its own (no size, no `--on-demand`) it still names the tracks as `--camera-size` does.
- The sound's session never asks for a picture (`Tracks::blind`, new in `moq-rtsp`): an SDP that also offers video
  publishes the sound alone, and one with no sound at all cannot be published (`NoSupportedStream`, final).
- Without `--on-demand` it is pulled from the start of the run, beside the main session, on the run's one clock. The
  broadcast is announced once the catalog lists the main picture and `audio/source`, so the first catalog still has
  both for `export rtmp`; but if the sound's session ends before it is listed, the broadcast is announced with the
  picture alone rather than held for the sound, which is listed when a later attempt brings it (retried with
  backoff, as a size is). Once listed it is a size: lost for the rest of the run if it ends, and a jump in its
  timeline restarts the run. `ladder::first_listing` is the rule, for both modes.
- With `--on-demand` it is a session of its own, leased only while `audio/source` is wanted, and the main session
  only while its picture is: a reader of `video/360p` opens neither. It is listed with the main session, before the
  announce, by the agent's description of its URL (one with only `audio`) or by pulling it once; the announce waits
  for both, by the same rule. A final error on it leaves the sound unserved for the rest of the run, as on a size.
- Sync: each session lands on the run's clock by wall time, and each stream is placed by its own RTCP sender report
  (or its arrivals) whether or not it shares a session with the picture, so splitting the sound out changes nothing
  where the camera reports. Without reports, the sound and the picture each trail capture by their own path's latency,
  as before; what is new is that they are two RTSP connections, so a stall or a reconnect of one does not move the other.

Without `--on-demand` every size is pulled for as long as the main one: `catalog::Producer::acquire` refuses a name
the catalog already lists (`Duplicate`), so sessions sharing one catalog cannot list a size before it is pulled. The
naming is `moq_rtsp::Tracks` / `moq_rtsp::VideoName` in `rs/moq-rtsp/src/client.rs`; the pairing is
`rs/moq-cli/src/ladder.rs`.

### `import rtsp --on-demand`: RTSP sessions only while watched

```
moq --relays-socket P --status-socket P --broadcast cam.hang import rtsp --connect rtsp://cam/main \
  --camera-size 640x360@600000=rtsp://cam/sub --on-demand
```

The same broadcast as `--camera-size` publishes (same names, one catalog, one `sync.clock`), with or without a size,
but an RTSP session is open only while a reader wants a track it carries. With nobody watching, the broadcast stays
announced, the catalog lists every rendition, and no RTSP session is open. Off by default; without the flag nothing
changes.

- Each session is pulled into a private broadcast, never announced, whose catalog runs on the run's clock, so
  `moq_rtsp::Client::pull` and the codec importers are used as they are. The announced catalog holds a copy of each
  session's entries, written raw, which outlive the session. The private broadcast shares the announced one's cache,
  which its origin sweeps; in a cache of its own a session would keep all it received until it closed.
- The announced broadcast serves its media tracks through `broadcast::Requests`. A request for a listed track is
  accepted at once and opens its session; the session's groups are copied into the track under their own starts.
  Once nobody has wanted the track for 5 s (`LINGER`) it is dropped unfinished, so the next reader asks again, and a
  session none of whose tracks is served closes. The main session carries the picture and `audio/source`, so it is
  open while either is wanted, unless `--camera-audio` gives the sound a session of its own.
- At the start of a run each session is pulled once until its catalog lists its tracks (the main picture's name and
  codec come from the camera), then closed unless someone already reads it. The broadcast is announced once the main
  picture and sound are listed (a `--camera-audio` is listed beside the main session, before it); the sizes are
  listed after it.
- With `--descriptions-socket` (`MOQ_DESCRIPTIONS_SOCKET`), the agent says what each source would send, and a session it
  describes is listed without that first pull: nothing is opened until somebody watches. The socket is agent → CLI like
  `--relays-socket`; a line is an object of each source's codecs and their decoder configuration, keyed by the URL it was
  given on the command line, and is no protocol's own (`rs/moq-cli/src/describe.rs` says the form). A source not in it is
  waited for; `null` is pulled once, as without the socket. A session that sends other than it was described to ends the
  run, and that description is not believed again, so the next run pulls it once.
- With `--serving-socket` (`MOQ_SERVING_SOCKET`), the agent says which tracks may be served: a line is a JSON array of
  track names, such as `["video/720p","audio/source"]`. A request for any other is refused (`NotFound`), so a session
  only those would need is not pulled for them, and a track being served that leaves the list ends. Nothing is served
  until the first line. The catalog still lists every rendition, so what readers may have is the business of catalogs
  that reference this broadcast, and the list makes sure nothing else leaves the machine. It needs `--on-demand` and
  `MOQ_SOCKET_SECRET`.
- A re-pulled session must list the pictures it listed before (same names, codec, size, sound); what a session
  measures (bitrate, frame rate, jitter, delay) is kept from the last session until the new one measures it. Anything
  else ends the run, and the next one publishes under a fresh identity.
- A session that fails, ends, or whose timeline jumps while wanted is pulled again with backoff into the same tracks:
  a new session lands on the run's clock by wall time, and a group at or before the last one copied is not copied
  again. So the broadcast stays announced while the camera is unreachable, unlike the default, where the run ends
  with the main session. A final error on the main session is still fatal; on a size or a
  `--camera-audio` it leaves that track unserved for the rest of the run.
- `catalog::Producer::count` (in `rs/moq-mux/src/catalog/producer.rs`) counts the copied frames, so `--report` covers
  them; the uplink allocator (`with_bandwidth`) is not claimed on.

The code is `rs/moq-cli/src/on_demand.rs`.

### `export rtmp --delay-from capture`: cameras in step

`--delay` counts from each frame's arrival upstream, on a clock acquired from the frames as they reach the export,
so two cameras with different latencies go out that far apart. `--delay-from capture` counts it from each frame's
capture instead, where the broadcast advertises its clock (`sync.clock`): a frame is due `--delay` after the wall-clock
time its catalog gives it, read against this host's wall clock. Two pushes with one delay then go out in step,
however late each camera's frames reach us; `--delay` is glass to OBS and must exceed the slowest camera's real
latency, past which frames are dropped as late (and the track resumes at its next keyframe, as before).

```
moq --relays-socket P --status-socket P --broadcast cam.hang \
  export rtmp --connect rtmp://127.0.0.1/live/input --delay 800ms --delay-from capture
```

- In `rs/moq-mux/src/jitter.rs`, a `Wall` (where decode time zero falls on the host's wall clock) anchors the
  engine's clock when set (`Buffer::set_wall`). A clock acquires at once on it rather than waiting a delay for the
  freshest frame; every steering step (2 s) re-pins onto it instead of measuring a rate, which follows NTP's
  corrections a step at a time. Releases stay in decode order across a re-pin.
- `flv::Export::with_delay_from` (`moq_mux::container::DelayFrom`) reads `sync.clock` from each catalog and places the
  wall, less the tag clock's `shift`. A broadcast without a clock falls back to arrival with a warning, and a clock
  that appears later is taken up. A codec that reorders runs `dts_reserve` later than capture plus the delay;
  cameras send no B-frames.
- `moq_rtmp::Push::delay_from` carries it; only the push (`--connect`) path. `--delay-from capture` with `--listen`,
  or with `--delay 0`, is refused at startup. `arrival` is the default and upstream's behaviour.

### `export rtmp`: a stall never ends the push

Counting from arrival, the jitter clock measures the source's rate against ours and fails the export once it is past
the 30 ppm an MPEG-TS clock may follow. A path that stalls early in a run traces a line that reads as such a source, so
a camera on time over a slow link ended its push every minute or so. An RTMP receiver holds no clock to ours, so the
FLV export acquires its clock again instead (`jitter::Buffer::resync`), as it does where a timeline steps, and says so;
frames go on in decode order. TS exports still fail there.
