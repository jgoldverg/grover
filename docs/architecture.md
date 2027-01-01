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

**connect-from relay** (a relay dials both ways; for an outbound-only relay,
TCP):

```
1. destination.PrepareEndpoint(DESTINATION)   -> listener D + token
2. relays after R, last to first: CreateForward(egress = next)  -> ingress
3. source.PrepareEndpoint(SOURCE)             -> listener S + token
4. relays before R, first to last: CreateForward(egress = next) -> ingress
5. R: CreateForward(dial_source, source token, egress, destination token, N)
   -> R keeps N pairs open: it dials toward D, then toward S, presents each
      endpoint's token as a dialing endpoint would (relays between pass the
      handshake through), and joins the two connections
6. source.CreateSession{source endpoint}
data:  S <──dial── … R ──dial──> … D;  bytes flow S -> D on the joined pairs
```

Neither end changes: S listens as for connect-from destination, D as for
connect-from source. R has no listening port. The hop is recorded with
`method = "dials-both"`.

Each "next" above is an address resolved for that hop (`orchestrate/address.go`):
the listener's addresses on subnets shared with the dialer, narrowest first
(`NodeControl.GetInfo`), then its `data_advertise_host` if set. The dialer
proves the first one that works with `NodeControl.Probe`, which presents a reserved probe token;
the endpoint refuses it, showing that a Grover endpoint is really there. Probes
travel through relays already built, so a ready session has been tested end to end.

### Punched sessions (NAT traversal, `transfer/punch.go`)

If no address works for a UDP path without relays (or `Spec.Punch` is set),
`orchestrate.punch` opens it through NATs and stateful firewalls. A NAT lets a
packet in only on a socket that has sent to that packet's source, and keys its
mapping on the local address and port. So both ends must send first, to the
other's public address, from the sockets that will carry the data:

```
1. destination.PunchEndpoint(ep)            STUN from the data port -> public D
2. source.PrepareEndpoint(SOURCE, UDP, dial=D, token, n)
     n sockets: bind, STUN each (the first asks every server), close and
     rebind the same port connected to D   -> public S1..Sn
3. destination.PunchEndpoint(ep, peers=S1..Sn)
     PUNCH from the data port to each Si, every 100 ms for 10 s
4. source.PunchEndpoint(sockets)            PING each socket until its PONG
5. session: data = D, source = the punched sockets
```

STUN can't be asked from a connected socket (it would send only to the
destination), hence the rebind in step 2. The data port's readers are already
running in step 1, so a STUN reply reaches them; it begins like a data packet
(`01 01`), and `dispatch` hands packets that match no session to `stun.Pending`.
Known sessions never pay for that check.

Every file of a punched session borrows its data sockets instead of dialing
(`target.udpSockets`). The set starts at the source node's default
concurrency x parallelism; when `StartJob` or `TuneJob` needs more,
`punchedSockets.ensure` opens and STUNs the missing ones and sends
PUNCH_REQ (token, their public addresses) on the control socket, the one socket
files never borrow. The destination punches them and answers PUNCHED; each new
socket must then get a PONG before files may use it. Because sockets are
reused, a stream only accepts status packets with its own session key.

Every 15 s each socket sends a PING, which keeps both NATs' entries alive; the
control socket waits for its PONG, so a lost path is noticed even during a job:
after three rounds without one the sockets refuse new files. `Acquire` probes punched sessions with a PING
on every socket (`ProbeRequest.endpoint_id`) and replaces dead ones. With two
STUN servers, an endpoint whose servers saw different addresses reports
`mapping_varies` (symmetric NAT), and a failed punch names it.

### A destination checking in with its last relay

If a relay cannot reach the destination over UDP (`createForward`), the forward
is created with `egress_from_receiver`: its sending socket is bound from the
data port range and not connected, and the relay makes up a 16-byte secret
(`Forward.check_in`, `check_in_secret`). The CLI passes both to the destination
(`TransferControl.CheckIn`), whose data port then sends check-in packets
(`"GRVRUDP2"`, kind 10, key 0, secret) to the relay at once, every 200 ms for
3 s, then every 15 s. The relay sends to the source address of the latest
check-in carrying the secret, drops other check-ins (counted as errors) and
packets from any other address, and forwards no check-in. The hop is recorded
with `method = "check-in"`; the end-to-end probe from the source proves it.
For TCP the same route has the destination dial (connect-from destination).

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
   - **tcp** (`tcp_send.go`) – `parallelism` workers take pieces of the file
     from its piece list (`pieces.go`; `piece_size`, or automatically a quarter
     of a stream's share of what is left, 4–64 MiB). Each piece is sent on a pooled, authenticated connection and
     acknowledged by the destination after `fsync`. Broken connections are
     retried on a fresh one. Errors the destination reports are not retried.
   - **udp** (`udp_send.go`) – START → READY handshake on the control socket,
     then `parallelism` `udpdataplane` streams, one socket each, that take
     pieces from the file's piece list (automatic size 1–64 MiB), so a fast
     stream sends more and none idles while a slow one finishes; then START
     until DONE (the file is synced). A stopped stream sends nothing new from
     its next packet: it gives the unread rest of its piece back to the list,
     resends until everything it sent is acknowledged, and exits. New streams
     always get an id the file has not used; the receiver creates a stream on
     its first packet (at most 1024 ids per file) and retires one after 30 s
     of silence. While no stream sends (paused), START repeats every 5 s so
     the receiver does not time the file out.
4. Release resources, then publish the terminal state. A client that sees
   DONE can immediately start the next job on the session.

`TuneJob` changes tuning while the job runs. Concurrency, parallelism and
piece size apply at once to files in flight, over TCP and UDP. More
parallelism starts streams; less stops streams (TCP after the piece they are
sending, UDP from the next packet, after draining). Less concurrency pauses
the newest files the same way (state `paused`), and a freed slot resumes a
paused file, where it stopped, before a new file starts. Everything else
applies to files that start afterwards.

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
DONE, and ERROR, plus for punched sessions PUNCH (opens a NAT entry; dropped on
arrival), PING (token; answered with PONG only if it matches), PONG, PUNCH_REQ
(token and up to 200 IPv4 addresses to punch), and PUNCHED.
A repeated START is answered with the session's current state,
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
- NAT traversal is UDP-only and only on paths without relays. Symmetric NAT on
  either end defeats it; that needs a relay both ends dial out to (TURN-like),
  which does not exist yet.
- Sessions are not persisted. The next transfer after a groverd restart opens new ones.
- Control-plane TLS authenticates the server only. Any client that can reach the
  control port can drive the node.
