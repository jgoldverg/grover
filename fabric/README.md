# Grover FABRIC triangle

Reserves VMs and links, configures the network, installs groverd on every node,
and prepares every route. No scheduler checkout is required. It starts no transfers.

| Action | What it does |
|---|---|
| `check` | Read-only capacity check |
| `watch` | Reserve, wait, configure the network, deploy, connect |
| `setup` | Same, for a slice that is already reserved |
| `ssh` | Print SSH commands, discovered from the slice |
| `deploy` | Rebuild and reinstall groverd everywhere, connect (restarts groverd: aborts running jobs) |
| `connect` | Save the nodes as CLI profiles (reached over SSH) and re-prepare routes |

`deploy` and `connect` use the config written by `ssh`/`setup`, so they need no
FABRIC token. They save the nodes as CLI profiles, make `grover-a` the default
(undo with `grover profile use <name>`), and install `grover` in Go's bin directory. Every node runs the same binary, flags and systemd service; the
control API listens on localhost only; each `grover` command reaches it by running
`ssh` through the bastion (settings saved in the profile), so nothing stays open.

```sh
fabric/.venv/bin/python fabric/survey.py deploy --slice-name grover-losa-newy
grover transfer --route via-relay -P 8 \
  grover-a:synthetic://2147483648/2g.bin grover-b:/home/ubuntu/grover-test
```

Routes are `direct` and `via-relay`; each works in both directions over TCP and UDP. Logs: `journalctl -u groverd` on a node.

From the Grover repository root:

```sh
python3 -m venv fabric/.venv
fabric/.venv/bin/python -m pip install -r fabric/requirements.txt
cp fabric/fabric.local.example.json fabric/fabric.local.json
# Edit fabric.local.json with your FABRIC RC, token path, project and bastion user.
fabric/.venv/bin/python fabric/survey.py check
fabric/.venv/bin/python -u fabric/survey.py watch
```

You can reuse an existing account configuration without copying credentials:

```sh
fabric/.venv/bin/python -u fabric/survey.py watch \
  --config ../GreenTransferScheduler/fabric/fabric.local.json
```

`check` reads capacity without submitting a slice. `watch` polls every 60 seconds
until all three sites have capacity in the same lease window, submits once,
waits for activation, configures the network and verifies all six link directions.
Run it in tmux or keep your terminal and machine awake. Capacity checks cannot
guarantee that FABRIC will accept a reservation.

Defaults in `triangle.json`: SALT (`grover-a`), DALL (`grover-relay`), NEWY
(`grover-b`); each VM has 16 cores, 64 GB RAM, 100 GB disk and two shared Basic
NICs. The requested lease is seven days, starting 66 minutes ahead (FABRIC's
minimum for a scheduled start); `watch --now` starts it immediately instead, if
the sites have room right now. Change
`lease_hours` if a shorter experiment is sufficient. `--timeout-hours` controls
capacity polling, not the lease or activation wait. Optional `window_scan` with
`count` and `step_hours` scans later start windows too.

`"whole_host": true` under `vm` (as in `losa-salt-newy.json`) gives each node a
server to itself: only workers with nothing allocated are chosen, and the VM
takes all their cores (and RAM up to FABRIC's 384 GB VM maximum), so no other
VM fits beside it. Workers with more than 64 cores are skipped, since one VM
cannot take them whole. Empty workers are rare, so expect to wait for capacity.

| Link | First address | Second address |
|---|---|---|
| Direct A–B | A: 192.168.100.1 | B: 192.168.100.2 |
| A–relay | A: 192.168.101.1 | relay: 192.168.101.2 |
| relay–B | relay: 192.168.102.1 | B: 192.168.102.2 |

Each link is L2STS with a /30 subnet and MTU 9000. The notebook's TCP buffer,
BBR and fq tuning is applied at post-boot. Each node has two data-plane IPs:
Grover picks the right one per hop. These private
addresses are not directly reachable from your laptop; use management SSH via
the FABRIC bastion. No IP forwarding is enabled: the Grover relay application
will relay transfers between its two interfaces.

The script keeps each slice's state under `experiments/fabric/<slice-name>/`
(created on first use; pick the slice with `--slice-name`):

- `reservation.json`: slice ID, lease, placement and saved profile.
- `endpoints.json`: SSH commands and per-link data addresses.
- `verification.json`: bidirectional jumbo ping results.

Re-running `watch` resumes the recorded slice, regardless of later profile edits.
To retry configuration and link verification only:

```sh
fabric/.venv/bin/python fabric/survey.py setup
```

Print complete SSH commands, discovered from the live
slice (works before `setup` and for any slice you own; writes `fabric/<slice>.ssh`):

```sh
fabric/.venv/bin/python fabric/survey.py ssh --slice-name grover-losa-newy
```

An exclusive local lock prevents concurrent submission for the same slice.
When the recorded slice has ended (lease over, deleted, or dead), `watch` keeps
its state as `reservation.ended-<time>.json` and reserves a new one; `setup`
stops instead. Ambiguous submission failures retain state for portal
reconciliation. A different `--slice-name` is a separate reservation.

Shared NICs and hosts do not imply dedicated bandwidth or
VM-attributable power measurements.

Offline tests (no FABRIC account or client package required):

```sh
python3 -m unittest discover -s fabric -p 'test_survey.py'
```
