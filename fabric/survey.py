"""Reserve and configure the Grover FABRIC L2STS triangle (no transfers started)."""
import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import shlex
import socket
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import deploy as grover_deploy

ROOT = Path(__file__).resolve().parents[1]
MIN_SCHEDULE_DELAY_HOURS = 1.05
DEFAULT_SLICE_NAME = "grover-l2sts-triangle"
GROVERD_PORT = grover_deploy.CONTROL_PORT
SSH_CONFIG_DIR = ROOT / "fabric"
STATE_DIR = ROOT / "experiments" / "fabric"


def state_path_for(slice_name):
    """Where the script keeps a slice's reservation state; it is created on
    first use."""
    return STATE_DIR / slice_name / "reservation.json"

def now():
    return datetime.now(timezone.utc)


def starts_now(profile):
    """start_delay_hours 0 asks FABRIC for an immediate slice instead of a
    scheduled one; it only succeeds if the hosts have room right now."""
    return float(profile["start_delay_hours"]) == 0


def reservation_window(profile, reference=None):
    lease = float(profile["lease_hours"])
    delay = float(profile["start_delay_hours"])
    if not math.isfinite(lease) or lease <= 0 or not lease.is_integer():
        raise ValueError("Use a positive whole-number lease_hours value (FABRIC lifetime is in hours).")
    if not math.isfinite(delay) or (delay != 0 and delay < MIN_SCHEDULE_DELAY_HOURS):
        raise ValueError(
            "Use start_delay_hours 0 (start now) or >= "
            f"{MIN_SCHEDULE_DELAY_HOURS:.2f} (FABRIC's 63-minute minimum for scheduled starts)."
        )
    start = (reference or now()) + timedelta(hours=delay)
    return start, start + timedelta(hours=lease)


def reservation_windows(profile, reference=None):
    start, end = reservation_window(profile, reference)
    scan = {} if starts_now(profile) else profile.get("window_scan", {})
    count = scan.get("count", 1)
    step = float(scan.get("step_hours", 3))
    if type(count) is not int or not 1 <= count <= 24 or not math.isfinite(step) or step <= 0:
        raise ValueError("window_scan requires count 1-24 and positive finite step_hours.")
    return [(start + timedelta(hours=index * step), end + timedelta(hours=index * step))
            for index in range(count)]


def save_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, default=str) + "\n")
    temporary.replace(path)


def load_manager(config):
    from fabrictestbed_extensions.fablib.fablib import FablibManager

    settings = json.loads(Path(config).expanduser().read_text())
    for field in ("fabric_rc", "token_location"):
        settings[field] = str(Path(settings[field]).expanduser().resolve(strict=True))
    return FablibManager(**{key: settings[key] for key in
                           ("fabric_rc", "token_location", "project_id", "bastion_username")})


# FABRIC creates VMs only in fixed sizes (fim/slivers/data/instance_sizes.json)
# and rounds a request up to the next one, so a request must already be a size
# the worker can hold. A worker with more cores than MAX_VM_CORES cannot be
# taken whole by one VM.
MAX_VM_CORES = 64
VM_RAM_SIZES_GB = (2, 4, 8, 16, 32, 64, 128, 256)
VM_DISK_SIZES_GB = (10, 100, 500, 1000)
MAX_VM_RAM_GB = VM_RAM_SIZES_GB[-1]


def flavor_ram(gb):
    """The largest VM RAM size not above gb, or 0."""
    return max((size for size in VM_RAM_SIZES_GB if size <= gb), default=0)


def host_is_empty(record):
    """Nothing is allocated on the worker. Unknown counts as not empty."""
    for resource in ("cores", "ram"):
        allocated = record.get(f"{resource}_allocated")
        if allocated is None and f"{resource}_capacity" in record:
            allocated = float(record[f"{resource}_capacity"]) - float(record[f"{resource}_available"])
        if allocated is None or float(allocated) != 0:
            return False
    return True


def eligible_workers(records, profile):
    """Workers that can hold one node. With vm.whole_host, only empty workers
    whose every core one VM can take, so no one else's VM fits beside it."""
    vm = profile["vm"]
    whole_host = vm.get("whole_host", False)
    if vm["nic_model"] != "NIC_Basic":
        raise ValueError("The triangle requires shared NIC_Basic interfaces.")
    if not (0 < vm["min_cores"] <= vm["cores"] <= MAX_VM_CORES
            and 0 < vm["min_ram_gb"] <= vm["ram_gb"] <= MAX_VM_RAM_GB
            and vm["disk_gb"] in VM_DISK_SIZES_GB and vm["disk_gb"] >= 100):
        raise ValueError(f"Invalid VM limits: at most {MAX_VM_CORES} cores and {MAX_VM_RAM_GB} GB RAM; "
                         f"disk one of {VM_DISK_SIZES_GB[1:]} GB.")
    candidates = []
    for record in records:
        free = {field: float(record[field]) for field in
                ("cores_available", "ram_available", "disk_available", "nic_basic_available")}
        if not all(math.isfinite(value) for value in free.values()):
            continue
        if record["name"] in profile.get("avoid_hosts", ()):
            continue
        if whole_host and not (host_is_empty(record) and free["cores_available"] <= MAX_VM_CORES):
            continue
        if (str(record["state"]).lower() == "active"
                and free["cores_available"] >= vm["min_cores"]
                and free["ram_available"] >= vm["min_ram_gb"]
                and free["disk_available"] >= vm["disk_gb"]
                and free["nic_basic_available"] >= 2):
            cores, ram = vm["cores"], vm["ram_gb"]
            if whole_host:
                cores, ram = MAX_VM_CORES, MAX_VM_RAM_GB
            requested_ram = flavor_ram(min(ram, free["ram_available"]))
            if requested_ram < vm["min_ram_gb"]:
                continue
            candidates.append(dict(record,
                site=record["name"].split("-")[0].upper(),
                requested_cores=min(cores, int(free["cores_available"])) // 2 * 2,
                requested_ram_gb=requested_ram,
                requested_disk_gb=vm["disk_gb"]))
    return sorted(candidates, key=lambda worker: (
        -worker["requested_cores"], -worker["requested_ram_gb"], worker["name"]))


def select_workers(records, profile):
    regions = profile["region_candidates"]
    if not isinstance(regions, dict) or len(regions) < 2:
        raise ValueError("Configure at least two nonempty site/region groups.")
    for name, sites in regions.items():
        if (not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9-]+", name)
                or not isinstance(sites, list) or not sites
                or any(not isinstance(site, str) or not re.fullmatch(r"[A-Z0-9]+", site) for site in sites)):
            raise ValueError("Use safe group names and nonempty lists of uppercase site codes.")
    candidates = eligible_workers(records, profile)
    workers = {}
    for name, sites in regions.items():
        for site in sites:
            matches = [worker for worker in candidates if worker["site"] == site
                       and site not in {chosen["site"] for chosen in workers.values()}]
            if matches:
                workers[name] = dict(matches[0])
                break
    # Every node gets the same size: the largest all chosen workers can fit.
    if workers:
        cores = min(worker["requested_cores"] for worker in workers.values())
        ram = min(worker["requested_ram_gb"] for worker in workers.values())
        for worker in workers.values():
            worker["requested_cores"], worker["requested_ram_gb"] = cores, ram
    return workers


def find_capacity_window(manager, profile):
    select_workers([], profile)
    best = None
    for start, end in reservation_windows(profile):
        workers = select_workers(inventory_for_window(
            manager, *((None, None) if starts_now(profile) else (start, end))), profile)
        if best is None or len(workers) > len(best[2]):
            best = (start, end, workers)
        if len(workers) == len(profile["region_candidates"]):
            return start, end, workers
    return best


def watch_capacity(manager, profile, state_path, name, interval, timeout_hours):
    reservation_windows(profile)
    validate_profile(profile)
    select_workers([], profile)
    deadline = time.monotonic() + timeout_hours * 3600
    while time.monotonic() < deadline:
        try:
            start, end, workers = find_capacity_window(manager, profile)
        except Exception as error:
            print(now().isoformat(), "Inventory query failed:", type(error).__name__,
                  "— retrying; no submission attempted.", flush=True)
        else:
            if len(workers) == len(profile["region_candidates"]):
                print("Reservation window:", start.isoformat(), "to", end.isoformat(), flush=True)
                print("Reserving:", {name: (worker["site"], worker["requested_cores"],
                                           worker["requested_ram_gb"])
                                     for name, worker in workers.items()}, flush=True)
                return reserve(manager, profile, workers, start, end, state_path, name)
            print(now().isoformat(), "Unavailable regions:",
                  sorted(set(profile["region_candidates"]) - set(workers)),
                  "in best checked window", start.isoformat(), "— nothing reserved", flush=True)
        time.sleep(min(interval, max(0, deadline - time.monotonic())))
    raise RuntimeError("Watcher timed out; no reservation submitted.")


def inventory_for_window(manager, start, end):
    result = manager.list_hosts(output="json", quiet=True, pretty_names=False,
                                update=True, start=start, end=end)
    records = json.loads(result) if isinstance(result, str) else result
    if not isinstance(records, list):
        raise RuntimeError("FABRIC returned invalid host inventory, not zero availability.")
    return records


def reserve(manager, profile, workers, start, end, state_path, name):
    lease_hours = (end - start).total_seconds() / 3600
    if lease_hours <= 0 or not lease_hours.is_integer():
        raise ValueError("Reservation window must span a positive whole number of hours.")
    if Path(state_path).exists():
        raise RuntimeError("Reservation state already exists; resume instead of submitting again.")
    if any(existing.get_name() == name for existing in manager.get_slices()):
        raise RuntimeError(f"Slice {name} already exists. Reconcile it before reserving again.")
    regions = profile["region_candidates"]
    if (set(workers) != set(regions)
            or len({worker["site"] for worker in workers.values()}) != len(regions)
            or any(worker["site"] not in regions[node_name] for node_name, worker in workers.items())):
        raise ValueError("All configured groups must have distinct eligible sites before reserving.")
    survey = manager.new_slice(name=name)
    validate_profile(profile)
    interfaces = {}
    for node_name, worker in workers.items():
        node = survey.add_node(name=node_name, site=worker["site"], host=worker["name"],
                               image=profile["vm"]["image"], cores=worker["requested_cores"],
                               ram=worker["requested_ram_gb"], disk=worker["requested_disk_gb"])
        for setting, value in HOST_SYSCTLS.items():
            node.add_post_boot_execute(f"sudo sysctl -w {setting}='{value}'")
        for number in (1, 2):
            interfaces[node_name, number] = node.add_component(
                model="NIC_Basic", name=f"grover-nic-{number}").get_interfaces()[0]
    for link in LINKS:
        ends = [interfaces[node_name, number] for node_name, number, _ in link["ends"]]
        # The interfaces must belong to the network before fablib can assign
        # addresses from its subnet.
        survey.add_l2network(name=link["name"], interfaces=ends, type="L2STS",
                             subnet=ipaddress.IPv4Network(link["subnet"]))
        for interface, (_, _, address) in zip(ends, link["ends"]):
            interface.set_mode("config")
            interface.set_ip_addr(ipaddress.IPv4Address(address))
    state = dict(status="submitting", slice_name=name, requested_start=start.isoformat(),
                 requested_end=end.isoformat(), workers=workers, profile=profile)
    save_json(state_path, state)
    try:
        if starts_now(profile):
            slice_id = survey.submit(wait=False, progress=False, validate=True,
                                     lease_in_hours=int(lease_hours))
        else:
            slice_id = survey.submit(wait=False, progress=False, validate=True,
                                     lease_start_time=start, lease_end_time=end,
                                     lease_in_hours=int(lease_hours))
    except Exception as error:
        status_code = getattr(error, "status_code", None)
        state["error"] = str(error)
        if isinstance(status_code, int) and 400 <= status_code < 500:
            state["status"] = "rejected"
            rejected_path = Path(state_path).with_name(
                Path(state_path).stem + ".rejected.json"
            )
            save_json(rejected_path, state)
            Path(state_path).unlink(missing_ok=True)
        else:
            state["status"] = "submission_uncertain"
            save_json(state_path, state)
        raise
    state.update(status="reserved", slice_id=slice_id)
    save_json(state_path, state)
    return state



HOST_SYSCTLS = {
    "net.core.rmem_max": 536870912,
    "net.core.wmem_max": 536870912,
    "net.ipv4.tcp_rmem": "4096 87380 536870912",
    "net.ipv4.tcp_wmem": "4096 65536 536870912",
    "net.ipv4.tcp_congestion_control": "bbr",
    "net.ipv4.tcp_mtu_probing": 1,
    "net.core.default_qdisc": "fq",
}

LINKS = [
    {"name": "grover-l2sts-ab", "subnet": "192.168.100.0/30", "ends": [("grover-a", 1, "192.168.100.1"), ("grover-b", 1, "192.168.100.2")]},
    {"name": "grover-l2sts-ar", "subnet": "192.168.101.0/30", "ends": [("grover-a", 2, "192.168.101.1"), ("grover-relay", 1, "192.168.101.2")]},
    {"name": "grover-l2sts-rb", "subnet": "192.168.102.0/30", "ends": [("grover-relay", 2, "192.168.102.1"), ("grover-b", 2, "192.168.102.2")]},
]


def validate_profile(profile):
    if set(profile["region_candidates"]) != {"grover-a", "grover-relay", "grover-b"}:
        raise ValueError("Triangle needs grover-a, grover-relay and grover-b groups.")
    reservation_windows(profile)
    select_workers([], profile)


def public_keys(text):
    """(type, key) pairs from known_hosts or ssh-keyscan output."""
    rows = [line.split() for line in text.splitlines() if not line.startswith(("#", "@"))]
    return {(row[1], row[2]) for row in rows if len(row) >= 3}


def trusted_bastion_address(host):
    """A bastion server whose host key known_hosts already trusts, else None.

    The FABRIC bastion name resolves to several servers with different host
    keys, so connecting by name fails on whichever ones were never recorded.
    ssh still verifies the key (HostKeyAlias); this only chooses the server.
    """
    def output(*command):
        try:
            return subprocess.run(command, capture_output=True, text=True, timeout=20).stdout
        except (OSError, subprocess.TimeoutExpired):
            return ""
    trusted = public_keys(output("ssh-keygen", "-F", host))
    if not trusted:
        return None
    try:
        records = socket.getaddrinfo(host, 22, socket.AF_INET, socket.SOCK_STREAM)
    except OSError:
        return None
    for address in sorted({record[4][0] for record in records}):
        offered = public_keys(output("ssh-keyscan", "-T", "5", address))
        if offered and offered <= trusted:
            return address
    return None


def write_ssh_config(manager, survey):
    """Write an ssh config for the slice; node names become ssh hosts."""
    lines = ["# Generated by survey.py", "LogLevel ERROR", "", "Host bastion",
             f"  HostName {trusted_bastion_address(manager.get_bastion_host()) or manager.get_bastion_host()}",
             f"  HostKeyAlias {manager.get_bastion_host()}",
             f"  User {manager.get_bastion_username()}",
             f'  IdentityFile "{manager.get_bastion_key_location()}"',
             "  IdentitiesOnly yes", ""]
    for node in survey.get_nodes():
        if node.get_management_ip():
            lines += [f"Host {node.get_name()}",
                      f"  HostName {node.get_management_ip()}",
                      f"  User {node.get_username() or 'ubuntu'}",
                      f'  IdentityFile "{node.get_private_key_file()}"',
                      "  IdentitiesOnly yes", "  StrictHostKeyChecking accept-new",
                      "  ServerAliveInterval 30", "  ProxyJump bastion", ""]
    path = SSH_CONFIG_DIR / f"{survey.get_name()}.ssh"
    path.write_text("\n".join(lines))
    path.chmod(0o600)
    return path


def ssh_command(config, name, options=()):
    return shlex.join(["ssh", "-F", str(config), *options, name])


def print_ssh(manager, slice_id=None, slice_name=None):
    """Discover the slice's nodes and print short ssh commands for each one."""
    survey = (manager.get_slice(slice_id=slice_id) if slice_id
              else manager.get_slice(name=slice_name))
    config = write_ssh_config(manager, survey)
    if config.is_relative_to(Path.cwd()):
        config = config.relative_to(Path.cwd())
    print(f"\n{survey.get_name()}: {survey.get_state()}, lease ends {survey.get_lease_end()}\n")
    ready, missing = [], []
    for node in sorted(survey.get_nodes(), key=lambda node: node.get_name()):
        name, ip = node.get_name(), node.get_management_ip()
        print(f"  {name:<13}{node.get_site():<6}{node.get_reservation_state() or '-':<9}{ip or 'no management IP yet'}")
        (ready if ip else missing).append(name)
        if not ip and node.get_error_message():
            print("   ", node.get_error_message())
    print("\nLog in:")
    for name in ready:
        print(" ", ssh_command(config, name))
    print(f"\nCopy files:\n  scp -F {shlex.quote(str(config))} FILE NODE:")
    return 2 if missing else 0


def configure_interface(node, device, address, prefix):
    """Idempotently set a link's address and jumbo MTU, failing on any error."""
    if not device:
        raise RuntimeError(f"No OS interface found for {address} on {node.get_name()}.")
    device = shlex.quote(device)
    stdout, stderr = node.execute(
        f"sudo ip link set dev {device} mtu 9000 up"
        f" && sudo ip addr replace {address}/{prefix} dev {device}"
        " && echo GROVER_LINK_OK", quiet=True)
    if "GROVER_LINK_OK" not in stdout:
        raise RuntimeError(f"Configuring {device} on {node.get_name()} failed: {stderr.strip()}")


def waiting_message(slice_state, start, current, nodes=""):
    """One line saying what the slice is waiting on, for the activation loop.
    nodes is each VM's own state, e.g. "grover-a Active, grover-b Ticketed"."""
    at = start.astimezone(timezone.utc).strftime("%H:%M UTC")
    if slice_state in ("Nascent", "Configuring"):
        detail = f"; VMs: {nodes}" if nodes else ""
        return (f"FABRIC is creating the VMs and the links between sites"
                f" (Ticketed = waiting, Active = up){detail}")
    if slice_state == "AllocatedOK" and current < start:
        minutes = math.ceil((start - current).total_seconds() / 60)
        return f"Reserved; the lease starts at {at} (in {minutes} min). Nothing to do until then"
    if slice_state == "AllocatedOK":
        return f"Lease started at {at}; FABRIC is booting the VMs"
    return f"Waiting for the slice to become ready (FABRIC state: {slice_state})"


def node_states(survey):
    try:
        return ", ".join(f"{node.get_name()} {node.get_reservation_state()}"
                         for node in survey.get_nodes())
    except Exception:  # progress text only; never stop the wait over it
        return ""


class SliceFailed(RuntimeError):
    """FABRIC could not build the slice; hosts are where VMs failed."""
    def __init__(self, message, hosts):
        super().__init__(message)
        self.hosts = hosts


def discard(manager, state_path, wait=30, timeout=timedelta(minutes=30)):
    """Delete the recorded slice and set its state file aside, so the next
    watch reserves from scratch instead of resuming it. FABRIC refuses to
    delete a slice while its other VMs are still being created, so this
    retries every `wait` seconds until it is accepted or `timeout` passes."""
    state = json.loads(state_path.read_text())
    give_up = now() + timeout
    while state.get("slice_id"):
        try:
            manager.get_slice(slice_id=state["slice_id"]).delete()
            break
        except Exception as error:
            message = str(error).lower()
            if "not found" in message:
                break
            if "not yet stable" not in message or now() >= give_up:
                raise
            print(f"[{now():%H:%M:%S}] FABRIC is still creating the other VMs and won't delete "
                  f"the slice yet; retrying in {wait}s", flush=True)
            time.sleep(wait)
    # A new slice may not reuse the name until FABRIC shows this one closing.
    for _ in range(30):
        if not any(existing.get_name() == state.get("slice_name") for existing in manager.get_slices()):
            break
        time.sleep(2)
    kept = state_path.with_name(f"{state_path.stem}.deleted-{now():%Y%m%dT%H%M%S}.json")
    state_path.replace(kept)
    print(f"Deleted slice {state.get('slice_name')} ({state.get('slice_id')}); state kept in {kept}",
          flush=True)


def set_aside_if_gone(manager, state_path):
    """If the recorded slice has ended (expired, deleted, or dead), keep its
    state under another name so watch reserves a new one. Returns whether it
    did."""
    if not state_path.exists():
        return False
    state = json.loads(state_path.read_text())
    if not state.get("slice_id"):
        return False  # submission uncertain; configure says so
    try:
        gone = manager.get_slice(slice_id=state["slice_id"]).is_dead_or_closing()
    except Exception as error:
        if "not found" not in str(error).lower():
            raise
        gone = True
    if not gone:
        return False
    kept = state_path.with_name(f"{state_path.stem}.ended-{now():%Y%m%dT%H%M%S}.json")
    state_path.replace(kept)
    print(f"Slice {state.get('slice_name')} has ended; its state is kept in {kept}.", flush=True)
    return True


def failure_report(survey):
    """Which node failed, on which host, and FABRIC's reason."""
    lines = []
    for error in survey.get_error_messages():
        sliver, where = error["sliver"], "slice"
        if hasattr(sliver, "get_host"):
            where = f"{sliver.get_name()} on {sliver.get_host()}"
        elif hasattr(sliver, "get_name"):
            where = sliver.get_name()
        lines.append(f"  {where}: {error['notice'].strip()}")
    return "\n".join(lines) or "  FABRIC gave no reason."


def failed_hosts(survey, failed):
    """Hosts to avoid next time: those of failed VMs, and of any VM FABRIC
    reported an error for (e.g. Insufficient Resources on a closing slice)."""
    hosts = [node.get_host() for node in failed]
    for error in survey.get_error_messages():
        sliver = error["sliver"]
        if hasattr(sliver, "get_host") and error["notice"].strip():
            hosts.append(sliver.get_host())
    return list(dict.fromkeys(host for host in hosts if host))


def configure(manager, state_path, interval):
    state = json.loads(state_path.read_text())
    if not state.get("slice_id"):
        raise RuntimeError("Submission outcome uncertain; reconcile in FABRIC portal before retrying.")
    validate_profile(state["profile"])
    survey = manager.get_slice(slice_id=state["slice_id"])
    while True:
        survey.update()
        failed = [node for node in survey.get_nodes() if node.get_reservation_state() == "Failed"]
        if failed or survey.is_dead_or_closing() or survey.get_state() == "StableError":
            raise SliceFailed(f"Slice is {survey.get_state()}"
                              + "".join(f"; {node.get_name()} failed on {node.get_host()}"
                                        for node in failed)
                              + "\n" + failure_report(survey),
                              failed_hosts(survey, failed))
        if survey.isReady():
            break
        print(f"[{now():%H:%M:%S}]", waiting_message(survey.get_state(),
              datetime.fromisoformat(state["requested_start"]), now(), node_states(survey)),
              flush=True)
        time.sleep(interval)
    print("VMs are up. Waiting for SSH on every node", flush=True)
    survey.wait_ssh(timeout=300, progress=False)
    if not state.get("post_boot_configured"):
        print("Running FABRIC post-boot configuration", flush=True)
        survey.post_boot_config()
        state["post_boot_configured"] = True
        save_json(state_path, state)
    ssh_config = write_ssh_config(manager, survey)
    endpoints = {}
    for name, worker in state["workers"].items():
        node = survey.get_node(name=name)
        if node.get_site() != worker["site"] or node.get_host() != worker["name"]:
            raise RuntimeError(f"Unexpected placement for {name}")
        endpoints[name] = dict(site=node.get_site(), host=node.get_host(),
            management_ip=str(node.get_management_ip()), username=node.get_username(),
            identity_file=node.get_private_key_file(), ssh_command=ssh_command(ssh_config, name),
            data_interfaces={})
    for link in LINKS:
        print(f"Configuring link {link['name']}", flush=True)
        for name, number, address in link["ends"]:
            interface = survey.get_node(name=name).get_interface(network_name=link["name"])
            configure_interface(survey.get_node(name=name), interface.get_device_name(),
                                address, ipaddress.IPv4Network(link["subnet"]).prefixlen)
            endpoints[name]["data_interfaces"][link["name"]] = address
    save_json(state_path.parent / "endpoints.json", endpoints)
    # Check both directions of every link, including jumbo-frame delivery.
    print("Checking every link in both directions with jumbo pings", flush=True)
    checks = []
    for link in LINKS:
        for source, destination in (link["ends"], list(reversed(link["ends"]))):
            name, _, source_ip = source
            target = destination[2]
            stdout, stderr = survey.get_node(name=name).execute(
                f"ping -I {source_ip} -M do -s 8972 -c 3 -W 3 {target} "
                "; result=$?; echo GROVER_VERIFY_EXIT=$result", quiet=True)
            checks.append(dict(source=name, target=target, stdout=stdout, stderr=stderr,
                               success="GROVER_VERIFY_EXIT=0" in stdout))
    save_json(state_path.parent / "verification.json", checks)
    if not all(check["success"] for check in checks):
        raise RuntimeError("Link verification failed; inspect verification.json and rerun setup.")
    state["status"] = "ready"
    save_json(state_path, state)
    print("Network ready. SSH and per-link addresses:", state_path.parent / "endpoints.json")
    for name, endpoint in endpoints.items():
        print(name, endpoint["ssh_command"])
    return ssh_config


def existing_ssh_config(slice_name):
    """The config written by ssh/setup; using it needs no FABRIC token."""
    config = SSH_CONFIG_DIR / f"{slice_name}.ssh"
    if not config.exists():
        raise SystemExit(f"{config} not found; run `survey.py ssh --slice-name NAME` first.")
    return config


def bring_up(ssh_config, install=True):
    """Deploy groverd everywhere, connect this machine, and prepare every route."""
    if install:
        print("Building grover and installing groverd on every node", flush=True)
        grover_deploy.deploy(ssh_config, HOST_SYSCTLS)
    print("Saving CLI profiles (the grover CLI reaches each node over ssh)", flush=True)
    grover_deploy.connect(ssh_config)
    print("Preparing routes", flush=True)
    grover_deploy.prepare_routes(grover_deploy.routes("grover-a", "grover-relay", "grover-b"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["check", "watch", "setup", "ssh", "deploy", "connect",
                                           "delete"])
    parser.add_argument("--config", type=Path, default=Path(os.environ.get(
        "GROVER_FABRIC_CONFIG", str(ROOT / "fabric/fabric.local.json"))))
    parser.add_argument("--profile", type=Path, default=ROOT / "fabric/triangle.json")
    parser.add_argument("--slice-name", default=DEFAULT_SLICE_NAME,
                        help="the slice to reserve or use; the script keeps its state in "
                             "experiments/fabric/<name>/")
    parser.add_argument("--no-deploy", action="store_true",
                        help="watch/setup: stop after the network is verified")
    parser.add_argument("--now", action="store_true",
                        help="watch: start the lease now (needs free capacity now) instead of "
                             "scheduling it start_delay_hours ahead")
    parser.add_argument("--avoid-host", action="append", default=[], metavar="HOST",
                        help="watch/check: never place a node on this worker, e.g. "
                             "losa-w2.fabric-testbed.net (repeatable)")
    parser.add_argument("--retries", type=int, default=3,
                        help="watch: when a VM fails, delete the slice and reserve again "
                             "away from that host, up to this many times")
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--timeout-hours", type=float, default=168)
    args = parser.parse_args()
    if args.interval < 30 or not math.isfinite(args.timeout_hours) or args.timeout_hours <= 0:
        parser.error("Use interval >=30 and a positive finite timeout-hours.")
    state_path = state_path_for(args.slice_name)
    if args.action == "ssh":
        try:
            return print_ssh(load_manager(args.config), None, args.slice_name)
        except Exception as error:
            if "Token" in str(error):
                parser.exit(1, f"FABRIC token rejected; download a new one to the token_location in {args.config}.\n{error}\n")
            raise
    if args.action in ("deploy", "connect"):
        bring_up(existing_ssh_config(args.slice_name), args.action == "deploy")
        return 0
    profile = json.loads(args.profile.read_text())
    if args.now:
        profile["start_delay_hours"] = 0
    profile["avoid_hosts"] = args.avoid_host
    validate_profile(profile)
    manager = load_manager(args.config)
    if args.action == "check":
        start, end, workers = find_capacity_window(manager, profile)
        missing = sorted(set(profile["region_candidates"]) - set(workers))
        print(json.dumps(dict(window_start=start.isoformat(), window_end=end.isoformat(),
            selected=workers, missing_nodes=missing), indent=2))
        return 2 if missing else 0
    state_path.parent.mkdir(parents=True, exist_ok=True)
    with state_path.with_suffix(".lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.action == "delete":
            if not state_path.exists():
                parser.error(f"No reservation state at {state_path}.")
            discard(manager, state_path)
            return 0
        if args.action == "watch":
            set_aside_if_gone(manager, state_path)
        elif args.action == "setup" and set_aside_if_gone(manager, state_path):
            parser.error(f"{args.slice_name} has ended; run watch to reserve a new one.")
        retries = args.retries
        while True:
            if not state_path.exists():
                if args.action == "setup":
                    parser.error("No reservation state; run watch first.")
                watch_capacity(manager, profile, state_path, args.slice_name,
                               args.interval, args.timeout_hours)
            try:
                ssh_config = configure(manager, state_path, args.interval)
                break
            except SliceFailed as failure:
                if args.action != "watch" or retries <= 0:
                    raise
                retries -= 1
                print(failure, flush=True)
                discard(manager, state_path)
                profile["avoid_hosts"] = [*profile["avoid_hosts"], *failure.hosts]
                print("Reserving again, avoiding:", ", ".join(profile["avoid_hosts"]) or "nothing",
                      f"({retries} retries left)", flush=True)
    if not args.no_deploy:
        bring_up(ssh_config)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
