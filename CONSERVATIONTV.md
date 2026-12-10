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
  `v0.22.2-ctv.1`. A tag builds the CLI for Linux (x86_64 and arm64, with VA-API and V4L2), macOS (arm64) and Windows
  (x86_64), and publishes a release with `SHA256SUMS`. The sums go in the agent's manifest,
  `apps/agent/core/src/binaries/moq.ts` in conservationtv/conservationtv.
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
