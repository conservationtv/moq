# conservation.tv's moq

This is conservation.tv's fork of [moq-dev/moq](https://github.com/moq-dev/moq), kept for one binary: the `moq` CLI
(`rs/moq-cli`). The conservation.tv agent runs it for every MoQ job it has:

- publishing an exposure to a MoQ gateway (`import rtmp`)
- an OBS output's inputs and previews (`export rtmp`)

## Branches and versions

- `conservationtv` carries our changes on top of the upstream release our relays match. Today that is moq-cli 0.14.20,
  the same generation as moq-relay 0.17.18.
- Releases are tagged `v<moq-cli version>`, and that version is upstream's with `-ctv.N` appended, such as
  `v0.14.20-ctv.1`. A tag builds the CLI for Linux (x86_64 and arm64, with VA-API and V4L2), macOS (arm64) and Windows
  (x86_64), with transcoding on (`--features transcode`), and publishes a release with `SHA256SUMS`. The sums go in
  the agent's manifest, `apps/agent/core/src/binaries/moq.ts` in conservationtv/conservationtv.
- A manual run of the `conservationtv` workflow builds every platform without releasing anything.
- To move to a newer upstream, rebase `conservationtv` onto the upstream tag, reset the version suffix to `-ctv.1`,
  and check the relays run the same protocol generation.

Upstream's own workflows are removed: they publish upstream's packages.

## Changes

### Several pictures of one camera as one broadcast (`import rtmp --connect`)

`--camera-size WIDTHxHEIGHT@BITRATE=URL` and `--size HEIGHT@BITRATE` publish smaller pictures beside the pulled one. They
become renditions of one broadcast with one catalog, in the shape conservation.tv's browser publisher uses: each
picture is `video/<shorter side>p` and the sound is `audio/source`.

- A camera size is one the camera encodes itself. It is listed from the start and pulled over RTMP only while it is
  watched, plus `--linger` (10s by default).
- A made size is transcoded here by moq-transcode while it is watched, in hardware where the machine has an encoder.
- Every input goes on the broadcast's one clock (moq-mux's `SourceMap`).
- The catalog is held back until the camera's own picture, and its sound if it has any, are known. A reader that takes
  its tracks from the first catalog it sees (`export rtmp`) then never sees the sound without the picture.

The code is in `rs/moq-cli/src/ladder.rs`. It needs two small library additions:

- `moq-mux`: `flv::Import::with_names`, which names the FLV import's tracks, and can fill a video bitrate where FLV gives
  none.
- `moq-rtmp`: `Client::pull_into`, with the `TagSink` trait, which pulls a play into something other than an FLV import.

### The picture size an RTMP export sends (`export rtmp --control`)

`export rtmp --connect … --control URL` sends the rendition that suits the size its picture is drawn at, and switches
renditions mid-stream when that size changes, so whoever reads the stream (OBS, through MediaMTX) never reconnects.

- `URL` serves [Server-Sent Events](https://html.spec.whatwg.org/multipage/server-sent-events.html). Each `target`
  event's data is `{"width":W,"height":H}`, or `null` for the best rendition. The latest one stands. The stream is
  reconnected when it ends, after the server's `retry:` or a backoff, and the last size holds meanwhile. The export
  waits up to a second for the first size before it starts.
- The rendition sent is the smallest at least that large in both dimensions (within 2%), or the largest when none is.
- A switch reads the new rendition beside the old one until its first keyframe after what was sent, and carries on
  from there. While the new rendition is close behind (a size made from the stream's), the stream is held back to it,
  so it can catch up. A rendition that stops or fails is given up on, and the old one carries on.
- Only between H.264 renditions of a single-track stream. A keyframe of a rendition switched to carries its SPS and
  PPS in band, so the sequence header sent first needn't change. FFmpeg (so OBS's media source) and MediaMTX follow a
  size change that way.

The code is `Export::set_video_target` in `moq-mux` (`container/flv/export.rs`), `Client::with_export_video_target` in
`moq-rtmp`, and the SSE client in `rs/moq-cli/src/control.rs`.

A made size wanted again no longer has the groups it sent last time forwarded a second time (`ladder.rs`), which took
its track back in time and failed a reader.

### `moq encoder`

`moq encoder` prints the H.264 encoder that `--size` would use, as JSON: `{"encoder":"videotoolbox","hardware":true}`.
The agent reports it in `status.get`.
