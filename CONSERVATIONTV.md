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
