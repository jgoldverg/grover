# Grover

Grover moves files between machines over TCP or UDP, directly or through relay
nodes, and records per-job throughput and (optionally) RAPL energy for experiments.

- **`groverd`** runs on every node. It owns all data movement: listeners, relay
  forwards, transfer jobs, and job logs.
- **`grover`** is the CLI. It is control-plane only: it tells nodes what to
  prepare and which jobs to run, then shows progress. File bytes never pass
  through it.

See [docs/architecture.md](docs/architecture.md) for how the pieces fit.

## Build

Go 1.26+.

```sh
make            # bin/grover and bin/groverd
make linux      # bin/linux-amd64/* for remote nodes
make test       # unit + in-process integration tests (binds loopback sockets)
```

## Quick start (two nodes on one machine)

```sh
scripts/start-local-groverd-pair.sh            # groverd on :22444 (src) and :22445 (dst)
bin/grover profile set src --server 127.0.0.1:22444 --insecure-control
bin/grover profile set dst --server 127.0.0.1:22445 --insecure-control

bin/grover transfer src:$HOME/data/file.bin dst:/tmp/grover-dst/
bin/grover transfer --protocol udp -P 4 src:synthetic://1073741824/1g.bin dst:/tmp/grover-dst/
kill $(cat .grover-local/*.pid)
```

## Concepts

| Thing | What it is | Where it lives |
|---|---|---|
| **Profile** | A named node: control address + TLS settings. Profile names work as location prefixes (`uc:/data`). | `~/.grover/cli_config.toml` |
| **Route** | A named two-way path between two nodes: the ends, relays (`--via`), and optionally the one node that must open the connections (`--dialer`: an end, or a relay). No direction, protocol, or file paths. | `routes.json` on every node it names; the CLI asks the nodes |
| **Session** | What one direction and protocol of a route has open: endpoints, relay forwards, a token. Opened by the first transfer, reused afterwards, one job at a time. | memory of the sending node |
| **Job** | One transfer: source paths → destination directory, with tuning. | the source node; the destination node reports its receive-side view under the same id |

Each transfer picks its direction (from the nodes it names) and its protocol.

For a node that can only dial out (NAT, private networks), say so on the route:
`--dialer edu`. Uploads and downloads then both work over TCP; UDP can be sent
from the dialing node but not to it.

A relay that can only dial out can be the dialer too: `--dialer <relay>`. The
two ends then both listen, and the relay dials each and joins the connections
(TCP only; `route list` shows `via <relay> (<relay> dials both ends)`). Both
ends must be reachable from the relay.

UDP between two nodes that are both behind NAT or stateful firewalls needs no
route option: when no direct address works, `route prepare` opens the path with
NAT traversal (see [NAT traversal](#nat-traversal-udp)).

## Using it

### Nodes

```sh
grover profile set uc   --server uc.example.edu:22444 --ca-cert ~/.grover/certs/grover-ca.crt
grover profile set tacc --server tacc.example.edu:22444 --ca-cert ~/.grover/certs/grover-ca.crt
grover profile use uc   # default node for commands that don't name one
grover profile list     # with each node's status (--no-check skips asking them)

grover node status      # every profile: up/down and why, RTT, host, build (git commit), uptime, jobs
grover node info uc     # host, CPU, memory, configured folders and their disks, interfaces (MTU,
                        # link speed), data ports and STUN, socket buffers wanted vs granted by the
                        # kernel, RAPL, and the node's default tuning
```

```sh
grover energy watch                  # live chart of every node's power (RAPL), refreshed each second
grover energy watch tacc uc slc      # some nodes; --window 5m for more history, --interval 500ms
grover energy watch tacc -f json     # one JSON object per line per sample instead, to log or plot elsewhere
```

Each node's chart shows total watts over the window (its min and max on the
axis), with now/avg/min/peak and the watts of each RAPL domain. Nodes without
RAPL (macOS, VMs) say so.

`node status` warns when nodes run different builds; all nodes should run the
same one. Host and CPU facts are read once when groverd starts; the rest when
asked.

Global flags: `--profile/-p`, `--server host:port`, `--insecure` (no TLS to any
node), `--log-level debug`, `--format/-f`.

### Output for scripts

Every command prints a human layout by default: details top down in sections
(general first, then each node on the path in order), lists as tables.
`-f json` prints JSON instead (lists are arrays; streams such as `energy
watch` print one object per line). Any other `-f` value is a Go template, run
once per item, with the JSON's field names:

```sh
grover job list -f '{{.jobId}} {{.state}} {{.bytesDone}}'
grover j ls -s running -q | xargs grover job cancel     # -q: ids only
grover job get <id>... -f '{{.source.jobId}}{{range .energy}} {{.node}}={{.joules}}{{end}}'
grover node status -f '{{.name}} {{.up}}'
grover route list -f json | jq -r '.[].name'
```

### One-off transfers

```sh
grover transfer uc:/data/run1 tacc:/scratch/in/        # temporary direct session
grover transfer --via relay1 uc:/data/f tacc:/scratch/  # through a relay
grover transfer /data/a /data/b/                        # local copy on the default node
```

A source file lands at `<dest>/<name>`. A source directory's contents land under
`<dest>/`. Locations are `/abs/path` (default node), `node:/abs/path`,
`host:port:/abs/path`, or `[ipv6]:port:/abs/path`. A source can also be
`synthetic://<bytes>/<name>`, which generates zeros without disk reads, and a
destination can be `node:discard://`, which receives everything and stores
nothing (like `/dev/null`). Together they measure the network and protocol
alone, comparable to iperf3:

```sh
grover transfer --route direct --protocol udp -P 16 \
  grover-a:synthetic://10737418240/10g.bin grover-b:discard://
```

### Routes

```sh
grover route put uc-tacc          --between uc,tacc
grover route put uc-tacc-via-dall --between uc,tacc --via dall
grover route put uc-edu           --between uc,edu --dialer edu
grover route put slc-buff-tacc    --between slc,tacc --via buff --dialer buff   # buff dials both

grover transfer --route uc-tacc -P 8 uc:/data/run1 tacc:/scratch/in
grover transfer --route uc-tacc -P 8 tacc:/scratch/out uc:/data/in       # same route, other way
grover transfer --route uc-tacc --protocol udp uc:/data/run1 tacc:/scratch/in
grover transfer --route uc-tacc --detach uc:/data/run2 tacc:/scratch/in

grover route list
grover route status              # every route: which nodes are up, what is open, how
                                 # each session reaches the other end, and failures
grover route status uc-tacc      # plus data addresses and relay counters
grover route prepare uc-tacc --protocol tcp,udp    # optional: open ahead of timed runs
grover route prepare buff-mini --protocol udp --punch   # force NAT traversal (see below)
grover route close uc-tacc
```

### Jobs

```sh
grover j ls                              # j = job: every profile, newest first
grover j ls -s active                    # running, paused or waiting; also done, failed, canceled, finished
grover j ls 20270101T235239 --since 2h   # a part of an id narrows the list (e.g. one schedule run)
grover j ls --proto udp -l 10 -r uc-tacc # -l: newest 10; -r: one route; -n: one node
grover job watch 203.23                  # follows each until it ends
grover job get 203.23 168.23             # every node on the path: metrics, energy, what limits it
grover job get 203.23 --node tacc        # only the destination's receive-side view
grover job get 203.23 --files
grover job tune -s running -c 16 -P 8    # applies at once, to files in flight too
grover job cancel 'gts-20270101T235239-*'
```

Every command group has a one-letter alias: `j` (job), `r` (route),
`n` (node), `p` (profile), `s` (schedule), `e` (energy); `cp` is transfer.

Every job command asks every profile at once; `--node` or `--route` narrows
that. Name jobs by whole id, by a part that names exactly one job (`203.23`),
or by a glob for several (`'gts-2027*'`). A part that matches several jobs is
an error, so a short typo never cancels many. Without ids, `--state`,
`--since`, `--route` or `--node` pick the jobs. `job history` (`hist`) works
the same way on the job logs, which outlive the hour groverd keeps finished
jobs in memory: `grover j hist get 77.22` prints the same report as `j get`,
from both ends' logs.

### Tuning

Every transfer/tune/schedule command takes the same flags. Zero means "use the
node's default" (from groverd's config or flags).

| Flag | Meaning |
|---|---|
| `-c, --concurrency` | files in flight |
| `-P, --parallelism` | streams per file (byte ranges in parallel) |
| `--chunk-size` | read/write buffer, e.g. `4MiB` |
| `--udp-mtu` | UDP datagram size (1472 for 1500-MTU links, 8972 for jumbo) |
| `--udp-window` | max in-flight packets per stream |
| `--udp-batch` | packets per `sendmmsg`/`recvmmsg` (Linux) |
| `--udp-ack-packets`, `--udp-ack-ms` | receiver ACK cadence |
| `--udp-socket-read`, `--udp-socket-write` | sender socket buffers |
| `--udp-flow` | `fixed` or `bbr` |
| `--udp-gso` | packets per send, cut into datagrams by the kernel (UDP GSO); default automatic: as many as fit in 64 KB on Linux, off elsewhere; `1` = off |
| `--udp-zerocopy` | send without copying (`MSG_ZEROCOPY`): `auto` (default; on Linux when GSO is on), `on`, `off` |

### Schedules (GreenTransferScheduler)

```sh
grover schedule run plan.csv --run-dir runs/agmilp-1 --dry-run   # check routes and nodes first
grover schedule run plan.csv --run-dir runs/agmilp-1             # real time; run it in tmux
grover schedule results runs/agmilp-1                            # + each node's energy per row
```

`schedule run` starts every row at its `start_time_utc`, whatever else is
running (rows the schedule puts at the same time run in parallel, each with its
own session): a
synthetic transfer of `allocated_bytes` with `flow_count` streams from
`source_node` to `destination_node`, over the Grover route named by the row's
`route` (create routes with those names, e.g. `tacc_buff`, `slc_uc_buff`). TCP
by default (`--protocol udp` otherwise); the destination stores nothing unless
`--destination-dir` is set. A row that cannot start on time starts as soon as
it can, with its delay recorded. The run directory holds `manifest.json` and
`results.jsonl` (planned and actual times, Grover job, bytes, state per row);
the same command resumes a stopped run without repeating rows.

`schedule results` reads every node's recorded power over each row (source,
relays, destination) and writes `results.csv`: per role `total_j` (over the job
and `--tail`), `baseline_w` (average power over `--baseline` before it) and
`delta_j` (total minus baseline: the energy above idle), next to the schedule's
own columns (prefixed `planned_`). Rows that ran at the same time share their
nodes' energy; `overlapping_rows` names them. Raw samples go to `power/<node>.csv`.
Energy nodes sample every 100 ms when deployed with `scripts/deploy.py`.

Queued one-off transfers: `grover schedule add <route> <src>... <dst> --in 30m`,
`grover schedule list`, and `grover schedule run-pending --watch`.

## Running groverd

```sh
groverd --config /etc/grover/server.toml
groverd --insecure-control --control-host 127.0.0.1 --data-port-min 30000 --data-port-max 30199
```

Config file (all keys optional; flags override the file, the file overrides defaults):

```toml
port = 22444
insecure_control = false
server_certificate_path = "~/.grover/certs/grover-server.crt"
server_key_path = "~/.grover/certs/grover-server.key"
log_level = "info"          # debug adds file:line to every log line
log_format = "text"         # or json

data_bind_host = "0.0.0.0"
# data_advertise_host = "203.0.113.5"  # only to force one address, e.g. behind NAT
data_port_min = 30000              # 0/0 = OS ephemeral ports
data_port_max = 30199
stun_servers = ["stun.cloudflare.com:3478", "stun.l.google.com:19302"]  # default; [] turns NAT traversal off

route_store_file = "~/.grover/routes.json"
job_log_dir = "/var/log/grover"    # "" disables job logs
energy_monitor = false             # true: sample RAPL; startup fails if unavailable
energy_sample_ms = 1000

[tuning]                           # node defaults for jobs started here
concurrency = 4
parallelism = 1
udp_mtu = 8972
udp_window_packets = 16384
```

Data addresses are chosen per hop, so multi-homed nodes and relays need no
address configuration. `route prepare` picks the listener's address on the
narrowest subnet it shares with the dialing node, and the dialing node tests it.
If two nodes share no subnet (typical across the internet), set
`data_advertise_host` on the listening node to an address the other can dial.
Shared subnets are still tried first, so a node behind NAT can advertise its
public address and still be reached over a LAN or stitched network it shares
with a peer.
With `data_bind_host = "0.0.0.0"` only IPv4 addresses are considered.

### NAT traversal (UDP)

Two nodes behind NAT or stateful firewalls can still send UDP directly to each
other over the public internet, as long as both may send UDP out. When no
direct address works for a UDP path without relays (or with `route prepare
--punch`), `route prepare` punches holes:

1. The destination asks the STUN servers (`stun_servers`) from its data port
   what public address they see.
2. The source opens the session's sockets (a control socket, plus its default
   concurrency x parallelism for data) and points them at the destination's
   public address. A source that can be reached at its `data_advertise_host`
   (a public IP or floating IP) needs nothing more: the destination sends to
   advertised-address:socket-port first, and the source's replies go back
   through the entry that creates. Only a source that cannot be reached asks
   STUN where each socket's packets appear.
3. The CLI gives the destination those addresses, and the destination sends a
   small PUNCH packet from its data port to each, which opens its own NAT or
   firewall for them. The source's sockets have already sent to the
   destination, which opened theirs.
4. Every source socket must then get a PONG from the destination (only a
   Grover endpoint with the session's token answers).

Every file of the session borrows these sockets. When a job starts or is tuned
(`grover job tune`) to more concurrency x parallelism than the session has
sockets, the source opens the missing ones and asks the destination, over the
control socket, to punch them too; the job continues on the sockets it has
meanwhile. Every 15 s each socket sends a ping, which keeps the NAT entries
open; after 45 s without answers on the control socket (an address changed, a
node restarted) the session counts as lost, and the next transfer opens a new
one.

The CLI only exchanges addresses; data never passes through it or through
whatever carries the control connection. What punching cannot cross:

- NAT that gives a socket a different public port for each destination
  (symmetric NAT, common behind enterprise firewalls and some VPNs). With two
  STUN servers groverd notices this and says so; such a path needs a relay.
- Networks that block outbound UDP, or UDP to the STUN servers.
- TCP: NAT traversal is UDP-only. For TCP into a node that cannot be reached,
  give the route `--dialer <node>`: that node opens the connections itself.

**Through relays.** When a relay cannot reach the destination (UDP), the
destination checks in with it: from its data port it sends the relay a 29-byte
packet with a secret the relay made up for this forward (passed to the
destination over the control connections), at once and then every 15 s. The
relay sends the session's data to wherever that packet came from, and ignores
check-ins without the secret. This needs no STUN and works behind any NAT,
because the relay is reachable. `route list` shows such a path as
`via <relay> (destination checked in)`. A route with `--dialer <destination>`
therefore carries both protocols: TCP with the destination dialing, UDP by
punching (direct) or checking in (through relays). Hops between relays, and
relays that are themselves behind NAT, are not traversed yet.

Two nodes behind the same NAT reach each other through its public address only
if the NAT supports hairpinning; shared subnets are tried first anyway.
`udp_mtu` is not adjusted: over the internet the path usually carries 1472-byte
datagrams, so set `--udp-mtu` to avoid fragmentation.

`control_host = "127.0.0.1"` makes the control API reachable only locally. Use
it whenever `insecure_control` is on, and give the CLI profile `--ssh-user` (plus
`--ssh-key`, and `--ssh-jump`/`--ssh-jump-key` for a bastion): each connection
then runs `ssh -W 127.0.0.1:<port>` to the `--server` host, so nothing needs to
stay open between commands.

On testbed nodes, `scripts/deploy.py --inventory <inventory.json>` installs
groverd, saves CLI profiles, and prepares routes. The inventory (nodes, ssh
config, public addresses, measured hardware) comes from whatever reserved the
nodes; the docstring in `scripts/deploy.py` says what it reads.

Unknown keys are logged as warnings at startup, so stale configs show up.
`groverd --help` lists every flag.

TLS: `scripts/generate_grover_certs.sh -n grover -d 365 -s host1,10.0.0.5` creates
a CA and a server cert under `~/.grover/certs`. Point `--server-cert`/`--server-key`
at the server pair and give the CLI the CA with `--ca-cert`. If the certificate
cannot be loaded, groverd refuses to start rather than falling back to plaintext.

## Job logs and energy

With `job_log_dir` set, every job writes:

```
<job_log_dir>/<job_id>/         source side
<job_log_dir>/<job_id>.dest/    destination side
    manifest.json   planned files and tuning
    snapshots.jsonl one line per second
    final.json      final state with every file
    energy.csv      RAPL samples (with --energy-monitor)
<job_log_dir>/energy.csv        continuous node log (appended across restarts); idle rows have no job_id
```

Read them remotely with `grover job history list|get|snapshots|energy --node <n>`
(add `--dest` for the destination-side log).

## Debugging

- `--log-level debug` on groverd logs every RPC with its duration, plus source
  file:line. `--log-format json` gives machine-readable logs.
- `grover job get <id> --route r` shows running and failed files with their errors.
  The same id on the destination node (`--node dst`) shows what actually arrived.
- `grover job get` and `job watch` end with `limited by`: receiver disk or CPU,
  source, UDP window, or network. Sender and receiver times are summed over
  streams, so compare them with each other, not with the clock. Kernel numbers
  (TCP statistics, UDP socket drops) need Linux; elsewhere they read zero. With
  `-f json` each job is an object with its `source` and `destination` views and
  each node's `energy`.
- `grover route status r` shows each relay hop's byte counters, connections, and errors.
- Errors from the destination (bad path, disk full) are reported back on the data
  connection and show up in the job's error text as `destination error: ...`.
- Unreachable nodes fail in seconds with the address that failed and a hint about
  TLS mismatches.

## Development

See [AGENTS.md](AGENTS.md) for the code layout and conventions. `make proto`
regenerates `internal/pb` after editing `api/proto/grover.proto`.
