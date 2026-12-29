"""Install and start groverd on every node of a slice, then connect this machine.

Every node gets the same binary, the same flags and the same service. Nothing
here knows which node is a source, destination or relay: that is decided per
route, and groverd picks data addresses per hop.
"""
import json
import os
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
CONTROL_PORT = 22444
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
  --job-log-dir /home/ubuntu/grover-jobs --route-store-file /home/ubuntu/.grover/routes.json \\
  --pprof 127.0.0.1:6060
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


def ssh_hosts(config):
    """{host: {option: value}} from a config written by `survey.py ssh`."""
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


def connect(config, options=()):
    """Save each node as a grover CLI profile that reaches groverd over ssh,
    through the bastion. The first node becomes the default, which is where
    routes are stored. Other profiles are left alone; nothing stays open."""
    hosts = ssh_hosts(config)
    bastion = hosts.get("bastion")
    grover = [ROOT / "bin/grover", *options]
    names = nodes_in(config)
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


def routes(a, relay, b):
    """The two paths through a triangle. Each works in both directions."""
    return {"direct": (a, None, b), "via-relay": (a, relay, b)}


def prepare_routes(paths):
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
