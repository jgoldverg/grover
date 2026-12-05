"""Install and start groverd on every node of a slice, then connect this machine.

Every node gets the same binary, the same flags and the same service. Nothing
here knows which node is a source, destination or relay: that is decided per
route, and groverd picks data addresses per hop.
"""
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
CONTROL_PORT = 22444
FIRST_TUNNEL_PORT = 22451
DATA_PORTS = (30000, 30199)
LINUX_BIN = ROOT / "bin/linux-amd64"

UNIT = f"""[Unit]
Description=Grover data transfer node
After=network-online.target
Wants=network-online.target

[Service]
User=ubuntu
ExecStart=/usr/local/bin/groverd --control-host 127.0.0.1 --port {CONTROL_PORT} \\
  --insecure-control --data-port-min {DATA_PORTS[0]} --data-port-max {DATA_PORTS[1]} \\
  --udp-mtu 8972 --udp-read-buffer 134217728 --udp-write-buffer 134217728 \\
  --job-log-dir /home/ubuntu/grover-jobs --route-store-file /home/ubuntu/.grover/routes.json
Restart=on-failure
RestartSec=2
LimitNOFILE=1048576

[Install]
WantedBy=multi-user.target
"""


def nodes_in(config):
    """Node names in a config written by `survey.py ssh`, sorted."""
    names = re.findall(r"^Host (\S+)$", Path(config).read_text(), re.M)
    return sorted(name for name in names if name != "bastion")


def run(*command, **options):
    options.setdefault("check", True)
    return subprocess.run([str(part) for part in command], text=True, **options)


def on_node(config, node, script, **options):
    """Run a bash script on a node, passed on stdin so it needs no quoting."""
    return run("ssh", "-F", config, "-o", "BatchMode=yes", "-o", "ConnectTimeout=30",
               node, "bash -s", input="set -euo pipefail\n" + script, capture_output=True, **options)


def build():
    # A stray vendor/ directory must not change what gets built.
    run("make", "-s", "build", "linux", "install", cwd=ROOT, env={**os.environ, "GOFLAGS": "-mod=readonly"})


def install_script(sysctls):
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
sudo tee /etc/systemd/system/groverd.service >/dev/null <<'GROVER_EOF'
{UNIT}GROVER_EOF
sudo systemctl daemon-reload
sudo systemctl enable -q groverd
sudo systemctl restart groverd
for _ in $(seq 20); do
  if timeout 1 bash -c '</dev/tcp/127.0.0.1/{CONTROL_PORT}' 2>/dev/null; then exec systemctl is-active groverd; fi
  sleep 0.5
done
journalctl -u groverd -n 20 --no-pager >&2; exit 1
"""


def deploy(config, sysctls):
    build()
    for node in nodes_in(config):
        print(f"{node}: installing", end=" ", flush=True)
        on_node(config, node, "mkdir -p ~/.grover-deploy")
        run("scp", "-q", "-F", config, LINUX_BIN / "grover", LINUX_BIN / "groverd", f"{node}:.grover-deploy/")
        result = on_node(config, node, install_script(sysctls), check=False)
        if result.returncode:
            raise RuntimeError(f"groverd on {node} did not start:\n{result.stderr.strip()}")
        print("running")


def tunnel_socket(config, node):
    return Path(config).parent / f".{Path(config).stem}-{node}.ctl"


def connect(config):
    """Open control tunnels and save each node as a grover CLI profile."""
    ports = {node: FIRST_TUNNEL_PORT + i for i, node in enumerate(nodes_in(config))}
    for node, port in ports.items():
        control = tunnel_socket(config, node)
        run("ssh", "-F", config, "-S", control, "-O", "exit", node, check=False, capture_output=True)
        run("ssh", "-F", config, "-M", "-S", control, "-o", "ExitOnForwardFailure=yes",
            "-o", "BatchMode=yes", "-fNL", f"127.0.0.1:{port}:127.0.0.1:{CONTROL_PORT}", node,
            stderr=subprocess.DEVNULL)
        wait_for_port(port)
    save_profiles(ports)


def save_profiles(ports, options=()):
    """Add the nodes to the normal CLI config; the first becomes the default,
    which is where routes are stored. Other profiles are left alone."""
    grover = [ROOT / "bin/grover", *options]
    for node, port in ports.items():
        run(*grover, "profile", "set", node, "--server", f"127.0.0.1:{port}",
            "--insecure-control", stdout=subprocess.DEVNULL)
    run(*grover, "profile", "use", next(iter(ports)))


def wait_for_port(port, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            socket.create_connection(("127.0.0.1", port), 1).close()
            return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"Tunnel on port {port} did not open.")


def routes(a, relay, b):
    """The two paths through a triangle. Each works in both directions."""
    return {"direct": (a, None, b), "via-relay": (a, relay, b)}


def prepare_routes(paths):
    grover = [ROOT / "bin/grover"]
    stored = json.loads(run(*grover, "--json", "route", "list", stdout=subprocess.PIPE).stdout)
    for name in {route["name"] for route in stored["routes"]} & set(paths):
        run(*grover, "route", "close", name, stdout=subprocess.DEVNULL)
    for name, (a, via, b) in paths.items():
        run(*grover, "route", "put", name, "--between", f"{a},{b}",
            *(("--via", via) if via else ()), stdout=subprocess.DEVNULL)
        run(*grover, "route", "prepare", name, "--protocol", "tcp,udp", stdout=subprocess.DEVNULL)
    run(*grover, "route", "list")
