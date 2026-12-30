# Architecture

## Layers

```
grover CLI ──gRPC──> groverd (every node runs every service)
  internal/cli          internal/server      thin gRPC adapters + logging interceptor
  internal/orchestrate  internal/routes      route definitions (JSON file)
  internal/client       internal/session     prepared sessions on the source node
                        internal/relay       dumb TCP/UDP forwards
                        internal/transfer    jobs, endpoints, receive side, job logs
                        internal/udpdataplane reliable UDP streams (SACK, windows)
                        internal/wire        TCP range framing, UDP control packets
```

There are two layers, kept strictly apart:

1. **Route/session fabric.** Relays and endpoints know addresses, tokens, and
   byte counters. They never see file names.
2. **Transfer jobs.** Jobs know files, ranges, progress, and logs. They run over
   a session (or copy locally) and never create network paths themselves.

The CLI orchestrates across nodes (`internal/orchestrate`) and moves no data.

## Routes and sessions

A route is a two-way path: ends `a` and `b`, relays in order, and optionally the
only end that can dial. `orchestrate.RouteSpec` turns a route plus a direction and
protocol into a one-way `Spec` (reversing the relays, and choosing connect-from
when the receiver must dial). `orchestrate.Acquire` returns an idle session
matching that spec, or opens one. It probes the session first and replaces it if
its far end is gone. Sessions whose receiver dials are not probed.

## Preparing a session

`orchestrate.Prepare` creates everything a session needs and records it on the
**sending** node. If any step fails, the steps already done are rolled back.

**connect-from source** (the source dials):

```
1. destination.PrepareEndpoint(DESTINATION)   -> listener D + token
2. relays, last to first: CreateForward(egress = next)  -> ingress
3. source.CreateSession{data = first ingress (or D), destination token}
data:  source ──dial──> relay1 ──> relay2 ──> D
```

**connect-from destination** (the destination dials; for outbound-only nodes):

```
1. source.PrepareEndpoint(SOURCE)             -> listener S + token
2. relays, first to last: CreateForward(egress = next)  -> ingress
3. destination.PrepareEndpoint(DESTINATION, dial = last ingress, token, N)
   -> destination keeps N connections open to S, redialing when one drops
4. source.CreateSession{source endpoint}
data:  D ──dial──> relayN ──> … ──> S;  bytes then flow S -> D on those connections
```

Each "next" above is an address resolved for that hop (`orchestrate/address.go`):
the listener's addresses on subnets shared with the dialer, narrowest first
(`NodeControl.GetInfo`), then its `data_advertise_host` if set. The dialer
proves the first one that works with `NodeControl.Probe`, which presents a reserved probe token;
the endpoint refuses it, showing that a Grover endpoint is really there. Probes
travel through relays already built, so a ready session has been tested end to end.

Endpoints and forwards have no TTL. They live until `route close`, which deletes
the session record first (refused while a job is running), then the forwards,
then the endpoints. Everything is in memory, so a groverd restart drops its
sessions. The next transfer opens new ones.

## Running a job

`TransferControl.StartJob` on the source node:

1. Plan sources into files (`transfer/plan.go`). Paths are validated so nothing
   can escape the destination directory.
2. Claim the session (`session.Store.Claim`). One job per session at a time.
3. Schedule files with live `concurrency` (`transfer/manager.go`). Each file
   gets a tuning snapshot and goes to an executor:
   - **local** – copy on this node.
   - **tcp** (`tcp_send.go`) – split into `parallelism` ranges. Each range is
     sent on a pooled, authenticated connection and acknowledged by the
     destination after `fsync`. Broken connections are retried on a fresh one.
     Errors the destination reports are not retried.
   - **udp** (`udp_send.go`) – START → READY handshake on a control socket,
     then up to `parallelism` `udpdataplane` streams that take chunks of the
     file (a quarter of a stream's share, 1–64 MiB) from a list they share, so
     a fast stream sends more and none idles while a slow one finishes; then
     START until DONE (the file is synced).
4. Release resources, then publish the terminal state. A client that sees
   DONE can immediately start the next job on the session.

`TuneJob` changes tuning: concurrency applies at once, everything else applies
to files that start afterwards.

## Data-plane wire formats (`internal/wire`)

**TCP**, per connection:

```
dialer → listener   "GRVR" v2 token[16]
listener → dialer   status byte (0 ok)
then repeatedly, source → destination:
   "RNG2" stream u32 | file_size u64 | offset u64 | length u64 |
   len(job) len(route) len(dest_dir) len(rel_path) u16 each | strings | <length bytes>
destination → source: status u8 | msg_len u16 | msg
```

The destination directory travels with each range, so one prepared session can
serve any destination path. The token gates every connection, so an
unauthenticated peer cannot write files.

**UDP.** Each destination endpoint is one data port. On Linux with a port
range it is 8 sockets bound to that port with `SO_REUSEPORT`, so the kernel
spreads sender streams across them; elsewhere it is one socket. Each socket has
its own reader goroutine (`udp_recv.go`), which reads into pooled buffers and
routes each datagram, without copying it, by session key and stream id to a
per-stream queue drained by its own goroutine, so a file's streams use separate cores and many files can be in
flight. On Linux and macOS the streams write the file through a shared mapping
of the whole file (`mmap_unix.go`), so they neither
make a syscall per packet nor take turns on the file's write lock. Control packets (`"GRVRUDP2" kind key …`) are
START (token, size, stream ids, receiver tuning, destination, path), READY,
DONE, and ERROR. A repeated START is answered with the session's current state,
so lost control packets only cost a resend interval. Data and status packets
are `internal/udpwire`.

Relays route UDP replies using only the session key and stream id in headers
(`wire.RoutingKey`, `udpwire`).

## UDP reliability (`internal/udpdataplane`)

Each file answers one question; start with `send.go`.

| File | Question |
|---|---|
| `send.go` | What happens to a packet, in order? |
| `window.go` | How much may be in flight? (`fixed`, `bbr`) |
| `unacked.go` | What is sent but not acknowledged? RTT samples |
| `recovery.go` | What is resent, and when? |
| `receive.go` | What happens to an arriving packet? When is an ACK sent? |
| `writer.go` | How do payloads reach the file? When is it complete? |
| `transport.go` | Sockets |

Around it, `transfer/udp_send.go` starts and finishes a file, and
`transfer/udp_recv.go` reads the socket and queues packets per stream.

- **Sender.**
  - RTT is sampled from the newest never-retransmitted packet per ACK (Karn's rule).
  - A packet is not resent again within ~2×SRTT.
  - A stream fails only after 15 s without any receiver feedback.
- **Receiver.** One `Receive` for any number of streams of a file.
  - Writes go through a coalescing writer that writes out-of-order data where it
    belongs instead of buffering without bound.
  - ACK cadence is set by `udp_ack_every_packets` / `udp_ack_every_ms`.
  - After completion: `OnComplete` (fsync + DONE), then a short linger that
    re-ACKs retransmissions.

Known problems, and where they are:

- `receive.go` `handle`: `gap` compares with the cumulative ACK, so one hole makes
  every later packet send an ACK.
- `recovery.go`: packets skipped for being sent recently still use up
  `maxResendPerAck`.

## Observability

- **Live.** `Job` snapshots (source and destination views), and relay `Forward`
  stats per hop. Current throughput is sampled by one ticker per node, so watching
  a job does not change its numbers.
- **Metrics.** Each `Job` carries `SendMetrics` or `ReceiveMetrics`: where the
  time went, plus window, RTT, resends, drops, and ACK counts. The data paths
  only bump atomics; the CLI fetches both ends and derives the verdict.
- **Logs.** `slog` key/value lines. Every RPC is logged by an interceptor: debug
  on success, warn with code and message on error.
- **History.** Per-job directories plus a continuous node `energy.csv` (see
  README), served read-only by `HistoryControl`.

## Known limits and next steps

- UDP still loses heavily when the first window overruns the receiver (jumbo
  datagrams, large windows). It recovers, but pacing, a startup window, and
  receive-queue backpressure are the next tuning work.
- UDP toward a node that must dial (`connect-from destination`) is not implemented.
- Sessions are not persisted. The next transfer after a groverd restart opens new ones.
- Control-plane TLS authenticates the server only. Any client that can reach the
  control port can drive the node.
