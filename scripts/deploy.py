#!/usr/bin/env python3
"""Install groverd on reserved nodes, save CLI profiles, and prepare routes.

The nodes come from an inventory (inventory.json, schema_version 1) and the
ssh config it names: whatever reserved them (the testbed tooling in
~/testbeds) writes both. This script reads nothing else about the testbed.

    scripts/deploy.py --inventory ~/testbeds/runs/far/inventory.json \\
        --route tacc-uc=tacc,uc --route tacc-utah-via-uc=tacc,uc,utah1

Without --route, every pair of nodes gets a direct route named <a>-<b>.

Every node gets the same binary, flags and service. Nothing here knows which
node is a source, destination or relay: that is per route, and groverd picks
data addresses per hop. Per node, from the inventory:
  public_address           --data-advertise-host (tried after shared subnets)
  requested.energy         --energy-monitor; needs hardware.bare_metal and
                           hardware.rapl.readable (the inventory's measured
                           facts), or this stops before installing anything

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
    extra = " \\\n  --energy-monitor" if energy else ""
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
  --udp-mtu 8972 --udp-read-buffer 134217728 --udp-write-buffer 134217728 \\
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

def build():
    # A stray vendor/ directory must not change what gets built.
    run("make", "-s", "build", "linux", "install", cwd=ROOT, env={**os.environ, "GOFLAGS": "-mod=readonly"})


def install(config, name, node, energy):
    """Copy the binaries to one node and install the service there."""
    on_node(config, name, "mkdir -p ~/.grover-deploy")
    run("scp", "-q", "-F", config, LINUX_BIN / "grover", LINUX_BIN / "groverd", f"{name}:.grover-deploy/",
        capture_output=True)
    result = on_node(config, name, install_script(HOST_SYSCTLS, energy, node.get("public_address") or ""),
                     check=False)
    if result.returncode:
        raise RuntimeError(f"groverd on {name} did not start:\n{result.stderr.strip()}")


def deploy(inventory, energy):
    """Build once, then install groverd on every node at the same time."""
    from concurrent.futures import ThreadPoolExecutor
    config = inventory["ssh_config"]
    build()
    nodes = sorted(inventory["nodes"].items())
    print(f"installing on {', '.join(name for name, _ in nodes)}", flush=True)
    failed = []
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        jobs = {name: pool.submit(install, config, name, node, name in energy) for name, node in nodes}
        for name, job in jobs.items():
            try:
                job.result()
                print(f"  {name}: running" + (" (energy monitor on)" if name in energy else ""), flush=True)
            except Exception as error:
                failed.append(f"{name}: {error}")
    if failed:
        raise RuntimeError("install failed on:\n  " + "\n  ".join(failed))


def connect(inventory, options=()):
    """Save each node as a grover CLI profile that reaches groverd over ssh,
    through the bastion if there is one. The first node becomes the default,
    which is where routes are stored. Other profiles are left alone."""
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
    run(*grover, "profile", "use", names[0])


def prepare_routes(paths):
    """Save routes ({name: (a, relay or None, b)}) and open their sessions."""
    grover = [ROOT / "bin/grover"]
    stored = json.loads(run(*grover, "--json", "route", "list", stdout=subprocess.PIPE).stdout)
    for name in {route["name"] for route in stored["routes"]} & set(paths):
        # A route saved with addresses that no longer work cannot be closed;
        # route put below replaces it either way.
        closed = run(*grover, "route", "close", name, check=False, capture_output=True)
        if closed.returncode:
            print(f"note: could not close old route {name} (replacing it anyway):",
                  closed.stderr.strip().splitlines()[0] if closed.stderr.strip() else "", flush=True)
    for name, (a, via, b) in paths.items():
        run(*grover, "route", "put", name, "--between", f"{a},{b}",
            *(("--via", via) if via else ()), stdout=subprocess.DEVNULL)
        run(*grover, "route", "prepare", name, "--protocol", "tcp,udp", stdout=subprocess.DEVNULL)
    run(*grover, "route", "list")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--inventory", required=True, type=Path, help="inventory.json of the reserved nodes")
    p.add_argument("--route", action="append", default=[], metavar="NAME=a,b|NAME=a,relay,b",
                   help="a route to save and prepare (repeatable); default: every pair, named <a>-<b>")
    p.add_argument("--no-install", action="store_true",
                   help="only save CLI profiles and prepare routes (groverd already installed)")
    args = p.parse_args(argv)
    try:
        inventory = load_inventory(args.inventory)
        routes = parse_routes(args.route, inventory["nodes"])
        if not args.no_install:
            deploy(inventory, energy_nodes(inventory))
        print("Saving CLI profiles (the grover CLI reaches each node over ssh)", flush=True)
        connect(inventory)
        print(f"Preparing routes: {', '.join(routes)}", flush=True)
        prepare_routes(routes)
    except (RuntimeError, ValueError, OSError, subprocess.CalledProcessError) as error:
        print(f"deploy: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
