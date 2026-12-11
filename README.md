# outbox

An append-only JSONL outbox for processes and workers on different hosts.
The Go CLI is a single binary. Local operation needs no runtime or network
service. Remote operation uses the system OpenSSH client and server.

## Install

Download the binary for Linux or macOS (amd64 or arm64) and its `SHA256SUMS`
from [GitHub Releases](https://github.com/mizchi/outbox/releases). Check the
download, make it executable, and install it as `outbox` on your PATH.
With Go 1.24 or later you can also run `go install github.com/mizchi/outbox@v0.1.0`.

## Local

```sh
export OUTBOX_DIR=$(mktemp -d)
printf '%s\n' '{"op":"publish","actor":"builder","details":{"type":"build_finished","result":"passed"}}' |
  outbox local "$OUTBOX_DIR"
printf '%s\n' '{"op":"snapshot"}' | outbox local "$OUTBOX_DIR"
```

## SSH

Create a journal directory owned by the account that runs the outbox.
Place a dedicated worker public key in that account's `authorized_keys` with a
forced command and the allowed event types.

```text
restrict,command="/usr/local/bin/outbox serve /srv/outbox builder build_finished" ssh-ed25519 WORKER_PUBLIC_KEY
```

Configure a client SSH alias (for example `team-outbox`) with the dedicated key
and verify the host key. You can use the same JSON requests with
`outbox ssh team-outbox` or `ssh -T team-outbox`. The forced command grants
snapshot and watch access to the entire directory. It accepts publish
requests only for the configured actor and event types. Omit the event
types to grant read access only. Use separate directories for independent
teams or read access boundaries.

## Protocol and storage

- Open one process or SSH session per request. Write a single JSON line
  (at most 64 KiB including its newline) to stdin.
- `{"op":"publish","actor":"builder","details":{"type":"build_finished"}}`
  returns the persisted event. The journal host sets `actor`, a UUID `id`,
  and the integer epoch time `published_at_ms`. The caller owns the payload schema.
- `{"op":"snapshot"}` returns `{"events":[...],"as_of_ms":...}`. The timestamp
  comes from the journal host.
- `{"op":"watch"}` replays complete records and streams new events. Keep
  stdin open to subscribe. Send EOF or close the session to stop. A reconnect
  replays from the start, so consumers can deduplicate by event ID.
- Events are ordered within each actor. Journals are `agent-ACTOR.jsonl`
  and retain the original `main.jsonl` name for the `main` actor. Keep journals
  on a filesystem that supports advisory file locks. A publisher discards an
  incomplete trailing line before appending. Readers ignore incomplete lines.

Existing `agentic-dev-example` journals and JSON requests use this format.
Keep the same journal directory and update the forced command to use the
binary. Stop old publishers during the switch so all writes use the same
locking protocol.

## Development

`just check` runs tests and static checks. `just build` builds locally.
`just release-build v0.1.0` builds the four release binaries and `SHA256SUMS`.
