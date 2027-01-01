#!/usr/bin/env python3
"""Install groverd on reserved nodes, save CLI profiles, and prepare routes.

The nodes come from an inventory (inventory.json, schema_version 1) and the
ssh config it names: whatever reserved them (the testbed tooling in
~/testbeds) writes both. This script reads nothing else about the testbed.

    scripts/deploy.py --inventory ~/testbeds/runs/far/inventory.json \\
        --route tacc-uc=tacc,uc --route tacc-utah-via-uc=tacc,uc,utah1
    scripts/deploy.py --inventory a/inventory.json --inventory b/inventory.json --no-routes

Several --inventory are deployed in one run: one build, every node installed
at once, node names unique across them. Without --route, every pair of nodes
within each inventory gets a direct route named <a>-<b>; --route routes may
span inventories; --no-routes saves none. Routes live on their nodes and
survive groverd restarts, so a redeploy rarely needs them again.

Every node gets the same binary, flags and service. Nothing here knows which
node is a source, destination or relay: that is per route, and groverd picks
data addresses per hop. Per node, from the inventory:
  public_address           --data-advertise-host (tried after shared subnets)
  requested.energy         energy must be on: needs hardware.bare_metal and
                           hardware.rapl.readable (the inventory's measured
                           facts), or this stops before installing anything

Energy monitoring is on wherever a bare-metal Linux node has RAPL counters,
asked for or not. Testbed accounts (passwordless sudo) get a system service
that loads the driver and opens the counters at every start. Personal
machines (sudo with a password) get groverd in a tmux session from
~/grover/bin, and, once, a root setup over ssh -t (sudo asks for the
password) that opens the counters at every boot. macOS has no RAPL.

Python 3 standard library only.
"""
import argparse
import itertools
import json
import os
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
CONTROL_PORT = 22444
DATA_PORTS = (30000, 30199)
LINUX_BIN = ROOT / "bin/linux-amd64"
LAUNCHD_LABEL = "org.grover.groverd"
# RAPL counters update about every millisecond; 100 ms samples resolve
# transfers of a few seconds (GreenTransferScheduler's are often 2-5 s).
ENERGY_SAMPLE_MS = 100
INVENTORY_VERSION = 1
NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9-]*$")

# Kernel buffers big enough for fast long-distance transfers.
HOST_SYSCTLS = {
    "net.core.rmem_max": 536870912,
    "net.core.wmem_max": 536870912,
    "net.ipv4.tcp_rmem": "4096 87380 536870912",
    "net.ipv4.tcp_wmem": "4096 65536 536870912",
    "net.ipv4.tcp_congestion_control": "bbr",
    "net.core.default_qdisc": "fq",
    "net.ipv4.tcp_mtu_probing": 1,
}

# RAPL counters are root-only on current kernels; groverd runs as the node's
# user, so the service makes them readable when it starts (the "+" runs the
# command as root). Fine on hosts you have to yourself, which energy numbers
# need anyway.
RAPL_READABLE = ("ExecStartPre=+/bin/sh -c 'chmod a+r /sys/class/powercap/intel-rapl*/energy_uj "
                 "/sys/class/powercap/intel-rapl*/intel-rapl*/energy_uj 2>/dev/null || true'")


# The RAPL counters exist only with the driver loaded; load it now and at
# every boot. Reading them as non-root is the unit's ExecStartPre.
RAPL_SETUP = """sudo modprobe intel_rapl_msr 2>/dev/null || true
echo intel_rapl_msr | sudo tee /etc/modules-load.d/grover-rapl.conf >/dev/null
[ -d /sys/class/powercap/intel-rapl ] || { echo "no RAPL counters even with intel_rapl_msr loaded" >&2; exit 1; }
"""


def unit(energy=False, advertise=""):
    """The systemd service, as a shell here-document body: ${USER} and ${HOME}
    are filled in on the node by the account doing the install, so the same
    unit fits ubuntu (FABRIC), cc (Chameleon) and /users/<you> (CloudLab)."""
    extra = f" \\\n  --energy-monitor --energy-sample-ms {ENERGY_SAMPLE_MS}" if energy else ""
    if advertise:
        extra += f" \\\n  --data-advertise-host {advertise}"
    pre = RAPL_READABLE + "\n" if energy else ""
    return f"""[Unit]
Description=Grover data transfer node
After=network-online.target
Wants=network-online.target

[Service]
User=${{USER}}
{pre}ExecStart=/usr/local/bin/groverd --control-host 127.0.0.1 --port {CONTROL_PORT} \\
  --insecure-control --data-port-min {DATA_PORTS[0]} --data-port-max {DATA_PORTS[1]} \\
  --udp-read-buffer 134217728 --udp-write-buffer 134217728 \\
  --job-log-dir ${{HOME}}/grover-jobs --route-store-file ${{HOME}}/.grover/routes.json \\
  --pprof 127.0.0.1:6060{extra}
Restart=on-failure
RestartSec=2
LimitNOFILE=1048576

[Install]
WantedBy=multi-user.target
"""


def install_script(sysctls, energy=False, advertise=""):
    settings = "\n".join(f"{key} = {value}" for key, value in sysctls.items())
    return f"""
# A groverd started by hand would hold the port and hide this deployment.
if pgrep -x groverd >/dev/null && ! systemctl is-active -q groverd; then
  echo "groverd is already running outside systemd: $(pgrep -ax groverd)" >&2; exit 1
fi
cd ~/.grover-deploy
sudo install -m 0755 grover groverd /usr/local/bin/
mkdir -p ~/.grover ~/grover-jobs
sudo tee /etc/sysctl.d/90-grover-tuning.conf >/dev/null <<'GROVER_EOF'
{settings}
GROVER_EOF
sudo sysctl -q -p /etc/sysctl.d/90-grover-tuning.conf
# Peers must reach the data ports. Chameleon's images run firewalld (only ssh
# allowed); some images enable ufw. Whichever is active gets the range opened;
# with neither, nothing filters and nothing is changed.
if command -v firewall-cmd >/dev/null && sudo firewall-cmd --state >/dev/null 2>&1; then
  sudo firewall-cmd -q --permanent --add-port={DATA_PORTS[0]}-{DATA_PORTS[1]}/tcp --add-port={DATA_PORTS[0]}-{DATA_PORTS[1]}/udp
  sudo firewall-cmd -q --reload
fi
if command -v ufw >/dev/null && sudo ufw status 2>/dev/null | grep -q "Status: active"; then
  sudo ufw allow {DATA_PORTS[0]}:{DATA_PORTS[1]}/tcp >/dev/null
  sudo ufw allow {DATA_PORTS[0]}:{DATA_PORTS[1]}/udp >/dev/null
fi
{RAPL_SETUP if energy else ""}
USER=${{USER:-$(id -un)}}
sudo tee /etc/systemd/system/groverd.service >/dev/null <<GROVER_EOF
{unit(energy, advertise)}GROVER_EOF
sudo systemctl daemon-reload
sudo systemctl enable -q groverd
sudo systemctl restart groverd
for _ in $(seq 20); do
  if timeout 1 bash -c '</dev/tcp/127.0.0.1/{CONTROL_PORT}' 2>/dev/null; then exec systemctl is-active groverd; fi
  sleep 0.5
done
journalctl -u groverd -n 20 --no-pager >&2; exit 1
"""


def groverd_args(home, energy=False, advertise=""):
    """groverd's flags, the same on every node; home is how the service
    manager spells the account's home directory."""
    args = ["--control-host", "127.0.0.1", "--port", str(CONTROL_PORT), "--insecure-control",
            "--data-port-min", str(DATA_PORTS[0]), "--data-port-max", str(DATA_PORTS[1]),
            "--udp-read-buffer", "134217728", "--udp-write-buffer", "134217728",
            "--job-log-dir", f"{home}/grover-jobs", "--route-store-file", f"{home}/.grover/routes.json",
            "--pprof", "127.0.0.1:6060"]
    if energy:
        args.append("--energy-monitor")
    if advertise:
        args += ["--data-advertise-host", advertise]
    return args


# A personal machine's config, written only when it has none: the same
# control and data settings as the testbed service's flags.
HOME_CONFIG = f"""port = {CONTROL_PORT}
control_host = "127.0.0.1"     # reached over ssh
insecure_control = true
data_bind_host = "0.0.0.0"
data_port_min = {DATA_PORTS[0]}
data_port_max = {DATA_PORTS[1]}
job_log_dir = "~/.grover/jobs"
route_store_file = "~/.grover/routes.json"
"""


def home_install_script(energy=False):
    """A personal machine (no passwordless sudo; Linux or macOS): the binaries
    go to ~/grover/bin and groverd runs in a tmux session named groverd, with
    ~/.grover/server_config.toml, the same command on every such machine."""
    return f"""
export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"   # tmux from Homebrew on macOS
command -v tmux >/dev/null || {{ echo "tmux is not installed here" >&2; exit 1; }}
# Services an earlier deploy may have left: they would hold the port.
if [ "$(uname -s)" = Darwin ]; then
  launchctl bootout "gui/$(id -u)/{LAUNCHD_LABEL}" 2>/dev/null || true
  rm -f ~/Library/LaunchAgents/{LAUNCHD_LABEL}.plist
elif systemctl --user cat groverd >/dev/null 2>&1; then
  systemctl --user disable --now groverd >/dev/null 2>&1 || true
  rm -f ~/.config/systemd/user/groverd.service
  systemctl --user daemon-reload || true
fi
tmux kill-session -t groverd 2>/dev/null || true
sleep 1
if pgrep -x groverd >/dev/null; then
  echo "groverd is already running outside the groverd tmux session (stop it first): $(pgrep -lx groverd || pgrep -ax groverd)" >&2; exit 1
fi
mkdir -p "$HOME/grover/bin" "$HOME/.grover"
install -m 0755 ~/.grover-deploy/grover ~/.grover-deploy/groverd "$HOME/grover/bin/"
if [ ! -f "$HOME/.grover/server_config.toml" ]; then
  cat > "$HOME/.grover/server_config.toml" <<'GROVER_EOF'
{HOME_CONFIG}GROVER_EOF
  echo "note: wrote $HOME/.grover/server_config.toml"
fi
tmux new-session -d -s groverd "$HOME/grover/bin/groverd --config $HOME/.grover/server_config.toml{f' --energy-monitor --energy-sample-ms {ENERGY_SAMPLE_MS}' if energy else ''} 2>&1 | tee -a $HOME/.grover/groverd.log"
for _ in $(seq 20); do
  if bash -c '</dev/tcp/127.0.0.1/{CONTROL_PORT}' 2>/dev/null; then
    echo "note: running in tmux; attach with: tmux attach -t groverd"; exit 0
  fi
  sleep 0.5
done
tail -20 "$HOME/.grover/groverd.log" >&2; exit 1
"""


# ---------------------------------------------------------------- inventory

def load_inventory(path):
    inventory = json.loads(Path(path).expanduser().read_text())
    if inventory.get("schema_version") != INVENTORY_VERSION:
        raise ValueError(f"{path}: schema_version {inventory.get('schema_version')}, this script reads "
                         f"{INVENTORY_VERSION}")
    if not inventory.get("nodes"):
        raise ValueError(f"{path}: no nodes")
    if not Path(inventory["ssh_config"]).exists():
        raise ValueError(f"{path}: its ssh config {inventory['ssh_config']} is missing")
    return inventory


def energy_nodes(inventory):
    """Nodes whose inventory asks for energy, each confirmed bare metal with
    readable RAPL. One that is not, or was never measured, is an error naming
    it, so a run never silently lacks energy data."""
    out, problems = set(), []
    for name, node in sorted(inventory["nodes"].items()):
        if not (node.get("requested") or {}).get("energy"):
            continue
        hw = node.get("hardware")
        if hw is None:
            problems.append(f"{name}: no hardware facts in the inventory; measure the nodes first")
        elif not hw.get("bare_metal"):
            problems.append(f"{name}: not bare metal ({hw.get('virtualization')})")
        elif not (hw.get("rapl") or {}).get("readable"):
            problems.append(f"{name}: RAPL not readable")
        else:
            out.add(name)
    if problems:
        raise RuntimeError("energy monitoring asked for but unavailable:\n  " + "\n  ".join(problems))
    return out


def parse_routes(specs, names):
    """{route: (a, relay or None, b)} from NAME=a,b or NAME=a,relay,b; every
    pair <a>-<b> when there are none."""
    if not specs:
        return {f"{a}-{b}": (a, None, b) for a, b in itertools.combinations(sorted(names), 2)}
    out = {}
    for spec in specs:
        route, _, path = spec.partition("=")
        nodes = path.split(",")
        if not NAME.match(route) or len(nodes) not in (2, 3):
            raise ValueError(f"--route {spec!r}: give NAME=a,b or NAME=a,relay,b")
        if unknown := [n for n in nodes if n not in names]:
            raise ValueError(f"--route {route}: not in the inventory: {', '.join(unknown)}")
        if len(set(nodes)) != len(nodes):
            raise ValueError(f"--route {route}: a node appears twice")
        out[route] = (nodes[0], nodes[1], nodes[2]) if len(nodes) == 3 else (nodes[0], None, nodes[1])
    return out


# ---------------------------------------------------------------- ssh

def run(*command, **options):
    options.setdefault("check", True)
    return subprocess.run([str(part) for part in command], text=True, **options)


def on_node(config, node, script, **options):
    """Run a bash script on a node, passed on stdin so it needs no quoting."""
    return run("ssh", "-F", config, "-o", "BatchMode=yes", "-o", "ConnectTimeout=30",
               node, "bash -s", input="set -euo pipefail\n" + script, capture_output=True, **options)


def ssh_hosts(config):
    """{host: {option: value}} from an ssh config."""
    hosts, current = {}, None
    for line in Path(config).read_text().splitlines():
        words = line.split(None, 1)
        if len(words) != 2 or words[0].startswith("#"):
            continue
        key, value = words[0].lower(), words[1].strip().strip('"')
        if key == "host":
            current = hosts.setdefault(value, {})
        elif current is not None:
            current[key] = value
    return hosts


# ---------------------------------------------------------------- steps

# What each node is: OS, CPU architecture, whether sudo works without a
# password (testbed accounts) or not (a personal machine), whether it is a VM,
# and its RAPL energy counters: readable by the user, root-only, a driver that
# is not loaded yet, or none (macOS, many VMs).
PROBE = r"""os=$(uname -s); arch=$(uname -m)
sudo=nosudo; sudo -n true 2>/dev/null && sudo=sudo
# systemd-detect-virt prints "none" and exits 1 on bare metal.
virt=none; command -v systemd-detect-virt >/dev/null && virt=$(systemd-detect-virt 2>/dev/null || true)
[ -n "$virt" ] || virt=none
rapl=none
if [ "$os" = Linux ]; then
  if ls -d /sys/class/powercap/intel-rapl:* >/dev/null 2>&1; then
    if cat /sys/class/powercap/intel-rapl:0/energy_uj >/dev/null 2>&1; then rapl=readable; else rapl=root; fi
  elif modinfo intel_rapl_msr >/dev/null 2>&1 || [ -e "/lib/modules/$(uname -r)/kernel/drivers/powercap" ]; then
    rapl=module
  fi
fi
echo "$os $arch $sudo $virt $rapl"
"""
GOOS = {"Linux": "linux", "Darwin": "darwin"}
GOARCH = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}

# Run once as root on a machine without passwordless sudo, so its own account
# can read RAPL: load the driver at every boot, and make the counters readable
# at every boot (tmpfiles.d). No single quotes: it is passed inside them.
RAPL_ROOT_SETUP = (
    "set -e; echo intel_rapl_msr > /etc/modules-load.d/grover-rapl.conf; modprobe intel_rapl_msr || true; "
    'echo "z /sys/class/powercap/intel-rapl*/energy_uj 0444 - - -" > /etc/tmpfiles.d/grover-rapl.conf; '
    'echo "z /sys/class/powercap/intel-rapl*/intel-rapl*/energy_uj 0444 - - -" >> /etc/tmpfiles.d/grover-rapl.conf; '
    "systemd-tmpfiles --create /etc/tmpfiles.d/grover-rapl.conf")


def probe(config, name):
    """(goos, goarch, has passwordless sudo, virtualization, rapl) of a node."""
    try:
        answer = on_node(config, name, PROBE).stdout.strip()
    except subprocess.CalledProcessError as error:
        reason = ((error.stderr or "").strip().splitlines() or [f"ssh exited with status {error.returncode}"])[-1]
        raise RuntimeError(f"ssh failed: {reason}") from None
    words = answer.split()
    if len(words) != 5 or words[0] not in GOOS or words[1] not in GOARCH:
        raise RuntimeError(f"unsupported platform or unexpected probe answer: {answer!r}")
    return GOOS[words[0]], GOARCH[words[1]], words[2] == "sudo", words[3], words[4]


def energy_plan(platforms, required):
    """Which nodes get energy monitoring: every bare-metal node with RAPL
    (a VM's counters measure its whole host). Returns (on, need_root_setup):
    nodes without passwordless sudo whose counters root must open once. A
    node in required without RAPL is an error."""
    on, setup, problems = set(), [], []
    for name, (goos, _, sudo, virt, rapl) in sorted(platforms.items()):
        available = rapl != "none" and virt == "none"
        if not available:
            if name in required:
                problems.append(f"{name}: no RAPL counters" + (f" ({virt} VM)" if virt != "none" else ""))
            continue
        on.add(name)
        if not sudo and rapl != "readable":
            setup.append(name)
    if problems:
        raise RuntimeError("energy monitoring asked for but unavailable:\n  " + "\n  ".join(problems))
    return on, setup


def open_rapl(config, name):
    """The one-time root setup on a machine without passwordless sudo: ssh
    with a terminal, so sudo asks for the password here."""
    if not sys.stdin.isatty():
        raise RuntimeError(f"{name}: RAPL needs a one-time root setup, and sudo there needs a password; run deploy "
                           f"from a terminal, or on {name}: sudo sh -c '{RAPL_ROOT_SETUP}'")
    print(f"{name}: RAPL counters are root-only; setting them up once (sudo asks for your password on {name})", flush=True)
    run("ssh", "-t", "-F", config, name, f"sudo sh -c '{RAPL_ROOT_SETUP}'")


def bin_dir(goos, goarch):
    return ROOT / f"bin/{goos}-{goarch}"


def build(platforms=()):
    """The local CLI and linux/amd64 nodes always; other node platforms as
    needed. A stray vendor/ directory must not change what gets built."""
    env = {**os.environ, "GOFLAGS": "-mod=readonly"}
    run("make", "-s", "build", "linux", "install", cwd=ROOT, env=env)
    for goos, goarch in sorted(set(platforms) - {("linux", "amd64")}):
        for cmd in ("grover", "groverd"):
            # Stripped like the Makefile's builds: a third smaller, so faster to copy.
            run("go", "build", "-ldflags", "-s -w", "-o", bin_dir(goos, goarch) / cmd, f"./cmd/{cmd}", cwd=ROOT,
                env={**env, "CGO_ENABLED": "0", "GOOS": goos, "GOARCH": goarch})


def install_for(platform, node, energy):
    """The install script for a node's platform."""
    goos, _, sudo = platform[:3]
    if goos == "linux" and sudo:
        return install_script(HOST_SYSCTLS, energy, node.get("public_address") or "")
    return home_install_script(energy)


def install(config, name, node, energy, platform):
    """Copy the binaries to one node and install the service there. Returns
    the notes the install printed."""
    script = install_for(platform, node, energy)
    on_node(config, name, "mkdir -p ~/.grover-deploy")
    binaries = bin_dir(platform[0], platform[1])
    run("scp", "-q", "-F", config, binaries / "grover", binaries / "groverd", f"{name}:.grover-deploy/",
        capture_output=True)
    result = on_node(config, name, script, check=False)
    if result.returncode:
        raise RuntimeError(f"groverd on {name} did not start:\n{result.stderr.strip()}")
    return [line.removeprefix("note: ") for line in result.stdout.splitlines() if line.startswith("note: ")]


def ssh_configs(inventories):
    """{node: the ssh config that reaches it}, across inventories."""
    return {name: inv["ssh_config"] for inv in inventories for name in inv["nodes"]}


def deploy(inventories, required):
    """Find each node's platform and energy counters, build once per
    platform, then install groverd on every node of every inventory at the
    same time. Energy monitoring is on wherever RAPL is (required: nodes that
    must have it)."""
    from concurrent.futures import ThreadPoolExecutor
    configs = ssh_configs(inventories)
    nodes = sorted((name, node) for inv in inventories for name, node in inv["nodes"].items())
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        probes = {name: pool.submit(probe, configs[name], name) for name, _ in nodes}
    platforms, failed = {}, []
    for name, job in probes.items():
        try:
            platforms[name] = job.result()
        except Exception as error:
            failed.append(f"{name}: {error}")
    if failed:
        raise RuntimeError("cannot reach or identify:\n  " + "\n  ".join(failed))
    energy, setup = energy_plan(platforms, required)
    for name in setup:  # one at a time: each may ask for a password
        open_rapl(configs[name], name)
        if probe(configs[name], name)[4] != "readable":
            raise RuntimeError(f"{name}: RAPL counters still not readable after the root setup")
    build({p[:2] for p in platforms.values()})
    print(f"installing on {', '.join(name for name, _ in nodes)}", flush=True)
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        jobs = {name: pool.submit(install, configs[name], name, node, name in energy, platforms[name]) for name, node in nodes}
        for name, job in jobs.items():
            try:
                notes = job.result()
                goos, goarch, sudo = platforms[name][:3]
                kind = "" if goos == "linux" and sudo else " (tmux session groverd)"
                print(f"  {name}: running on {goos}/{goarch}{kind}" + (" with energy monitor" if name in energy else ""), flush=True)
                for note in notes:
                    print(f"    {note}", flush=True)
            except Exception as error:
                failed.append(f"{name}: {error}")
    if failed:
        raise RuntimeError("install failed on:\n  " + "\n  ".join(failed))


def connect(inventory, options=()):
    """Save each node as a grover CLI profile that reaches groverd over ssh,
    through the bastion if there is one. Other profiles, and which one is the
    default, are left alone."""
    hosts = ssh_hosts(inventory["ssh_config"])
    bastion = hosts.get("bastion")
    grover = [ROOT / "bin/grover", *options]
    names = sorted(inventory["nodes"])
    for name in names:
        node = hosts[name]
        address = node["hostname"]
        server = f"[{address}]:{CONTROL_PORT}" if ":" in address else f"{address}:{CONTROL_PORT}"
        flags = ["--server", server, "--insecure-control", "--ssh-user", node.get("user", "ubuntu")]
        if "identityfile" in node:
            flags += ["--ssh-key", node["identityfile"]]
        if bastion and node.get("proxyjump") == "bastion":
            flags += ["--ssh-jump", f"{bastion['user']}@{bastion.get('hostkeyalias', bastion['hostname'])}"]
            if "identityfile" in bastion:
                flags += ["--ssh-jump-key", bastion["identityfile"]]
            if "hostkeyalias" in bastion and bastion["hostkeyalias"] != bastion["hostname"]:
                flags += ["--ssh-jump-addr", bastion["hostname"]]
        run(*grover, "profile", "set", name, *flags, stdout=subprocess.DEVNULL)


def prepare_routes(paths):
    """Save routes ({name: (a, relay or None, b)}) and open their sessions,
    all routes at once: each is independent, and each grover command spends
    most of its time on ssh handshakes."""
    from concurrent.futures import ThreadPoolExecutor
    grover = [ROOT / "bin/grover"]
    stored = json.loads(run(*grover, "-f", "json", "route", "list", stdout=subprocess.PIPE).stdout)
    existing = {route["name"] for route in stored}

    def one(name, a, via, b):
        notes = []
        if name in existing:
            # A route saved with addresses that no longer work cannot be
            # closed; route put below replaces it either way.
            closed = run(*grover, "route", "close", name, check=False, capture_output=True)
            if closed.returncode:
                notes.append(f"could not close old route {name} (replacing it anyway): "
                             + ((closed.stderr.strip().splitlines() or [""])[0]))
        run(*grover, "route", "put", name, "--between", f"{a},{b}",
            *(("--via", via) if via else ()), capture_output=True)
        # A protocol that cannot be opened is a note, not a failed deploy.
        for protocol in ("tcp", "udp"):
            opened = run(*grover, "route", "prepare", name, "--protocol", protocol, check=False, capture_output=True)
            if opened.returncode:
                notes.append(f"{name} over {protocol} not opened: " + ((opened.stderr.strip().splitlines() or ["failed"])[-1]))
        return notes

    failed = []
    with ThreadPoolExecutor(max_workers=min(len(paths), 16) or 1) as pool:
        jobs = {name: pool.submit(one, name, a, via, b) for name, (a, via, b) in paths.items()}
        for name, job in jobs.items():
            try:
                for note in job.result():
                    print(f"note: {note}", flush=True)
            except subprocess.CalledProcessError as error:
                failed.append(f"{name}: {(error.stderr or '').strip() or error}")
    if failed:
        raise RuntimeError("routes not saved:\n  " + "\n  ".join(failed))
    run(*grover, "route", "list")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--inventory", required=True, type=Path, action="append",
                   help="inventory.json of reserved nodes (repeatable: several are deployed in one run)")
    p.add_argument("--route", action="append", default=[], metavar="NAME=a,b|NAME=a,relay,b",
                   help="a route to save and prepare (repeatable; may span inventories); "
                        "default: every pair within each inventory, named <a>-<b>")
    p.add_argument("--no-routes", action="store_true", help="save no routes (install and save profiles only)")
    p.add_argument("--skip", action="append", default=[], metavar="NODE",
                   help="leave this node out (repeatable), e.g. one that is down")
    p.add_argument("--no-install", action="store_true",
                   help="only save CLI profiles and prepare routes (groverd already installed)")
    args = p.parse_args(argv)
    try:
        if args.no_routes and args.route:
            raise ValueError("--no-routes and --route contradict each other")
        inventories = [load_inventory(path) for path in args.inventory]
        known = {name for inv in inventories for name in inv["nodes"]}
        if unknown := sorted(set(args.skip) - known):
            raise ValueError(f"--skip: not in the inventories: {', '.join(unknown)}")
        for inv in inventories:
            inv["nodes"] = {n: v for n, v in inv["nodes"].items() if n not in args.skip}
        inventories = [inv for inv in inventories if inv["nodes"]]
        names = [name for inv in inventories for name in inv["nodes"]]
        if dupes := sorted({n for n in names if names.count(n) > 1}):
            raise ValueError(f"nodes named in more than one inventory: {', '.join(dupes)} (profiles are named after nodes)")
        if args.no_routes:
            routes = {}
        elif args.route:
            routes = parse_routes(args.route, set(names))
        else:
            routes = {}
            for inv in inventories:
                routes.update(parse_routes([], inv["nodes"]))
        if not args.no_install:
            required = set().union(*(energy_nodes(inv) for inv in inventories))
            deploy(inventories, required)
        print("Saving CLI profiles (the grover CLI reaches each node over ssh)", flush=True)
        for inv in inventories:
            connect(inv)
        if routes:
            print(f"Preparing routes: {', '.join(routes)}", flush=True)
            prepare_routes(routes)
    except (RuntimeError, ValueError, OSError, subprocess.CalledProcessError) as error:
        print(f"deploy: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
