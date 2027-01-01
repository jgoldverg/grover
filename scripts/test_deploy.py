"""Tests for scripts/deploy.py. Offline; Python 3 standard library.

    python3 -m unittest discover -s scripts -p 'test_*.py'
"""
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import deploy

SSH_CONFIG = ('# Generated\nLogLevel ERROR\n\nHost bastion\n  HostName 192.0.2.9\n'
              '  HostKeyAlias bastion.fabric-testbed.net\n  User me_1\n  IdentityFile "/k/bastion key"\n\n'
              'Host b\n  HostName 10.0.0.2\n  User ubuntu\n  IdentityFile "/k/s"\n  ProxyJump bastion\n\n'
              'Host a\n  HostName 2001:db8::1\n  User ubuntu\n  IdentityFile "/k/s"\n  ProxyJump bastion\n')


def metal(rapl=True, bare=True):
    return {"bare_metal": bare, "virtualization": "none" if bare else "kvm", "rapl": {"readable": rapl}}


class Base(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        (self.dir / "ssh_config").write_text(SSH_CONFIG)
        self.inventory = {
            "schema_version": 1, "ssh_config": str(self.dir / "ssh_config"),
            "nodes": {"a": {"requested": {"energy": True}, "hardware": metal(), "public_address": None},
                      "b": {"requested": {"energy": False}, "public_address": "198.51.100.2"},
                      "r": {"requested": {"energy": True}, "hardware": metal()}}}

    def write(self):
        path = self.dir / "inventory.json"
        path.write_text(json.dumps(self.inventory))
        return path


class InventoryTests(Base):
    def test_load_checks_version_and_ssh_config(self):
        self.assertEqual(sorted(deploy.load_inventory(self.write())["nodes"]), ["a", "b", "r"])
        self.inventory["schema_version"] = 2
        with self.assertRaisesRegex(ValueError, "schema_version 2"):
            deploy.load_inventory(self.write())
        self.inventory.update(schema_version=1, ssh_config=str(self.dir / "missing"))
        with self.assertRaisesRegex(ValueError, "ssh config .* is missing"):
            deploy.load_inventory(self.write())

    def test_energy_only_where_asked_and_confirmed(self):
        self.assertEqual(deploy.energy_nodes(self.inventory), {"a", "r"})
        self.inventory["nodes"]["r"]["hardware"] = metal(bare=False)
        del self.inventory["nodes"]["a"]["hardware"]
        with self.assertRaises(RuntimeError) as caught:
            deploy.energy_nodes(self.inventory)
        self.assertIn("a: no hardware facts in the inventory; measure the nodes first", str(caught.exception))
        self.assertIn("r: not bare metal (kvm)", str(caught.exception))
        self.inventory["nodes"]["r"]["hardware"] = metal(rapl=False)
        self.inventory["nodes"]["a"]["hardware"] = metal()
        with self.assertRaisesRegex(RuntimeError, "r: RAPL not readable"):
            deploy.energy_nodes(self.inventory)

    def test_routes(self):
        names = self.inventory["nodes"]
        self.assertEqual(deploy.parse_routes([], names),
                         {"a-b": ("a", None, "b"), "a-r": ("a", None, "r"), "b-r": ("b", None, "r")})
        self.assertEqual(deploy.parse_routes(["direct=a,b", "via-relay=a,r,b"], names),
                         {"direct": ("a", None, "b"), "via-relay": ("a", "r", "b")})
        for bad, why in [("x=a", "NAME=a,b"), ("x=a,z", "not in the inventory: z"), ("x=a,a", "twice"),
                         ("bad name=a,b", "NAME=a,b")]:
            with self.assertRaisesRegex(ValueError, why):
                deploy.parse_routes([bad], names)


class InstallTests(Base):
    def test_every_node_gets_the_same_service(self):
        script = deploy.install_script({"net.core.rmem_max": 1})
        self.assertNotIn("advertise", script)
        self.assertNotIn("relay", script)
        self.assertIn("--control-host 127.0.0.1", script)
        self.assertEqual(subprocess.run(["bash", "-n"], input=script, text=True).returncode, 0)

    def test_energy_and_public_address_flags(self):
        script = deploy.install_script({}, energy=True, advertise="198.51.100.2")
        self.assertIn("--energy-monitor --energy-sample-ms 100", script)
        self.assertIn("--data-advertise-host 198.51.100.2", script)
        self.assertIn("chmod a+r /sys/class/powercap", script)
        self.assertIn("modprobe intel_rapl_msr", script)            # driver loaded now
        self.assertIn("/etc/modules-load.d/grover-rapl.conf", script)  # and at boot
        self.assertIn("ufw allow 30000:30199/udp", script)
        self.assertIn("firewall-cmd", script)
        self.assertEqual(subprocess.run(["bash", "-n"], input=script, text=True).returncode, 0)
        self.assertNotIn("modprobe", deploy.install_script({}))  # only where energy is asked for

    def test_deploy_passes_each_nodes_settings(self):
        scripts = {}

        def on_node(config, node, script, **_):
            if script == deploy.PROBE:  # a has RAPL counters, b does not
                rapl = "root" if node == "a" else "none"
                return subprocess.CompletedProcess([], 0, f"Linux x86_64 sudo none {rapl}\n", "")
            scripts.setdefault(node, []).append(script)
            return subprocess.CompletedProcess([], 0, "", "")
        with patch.object(deploy, "build"), patch.object(deploy, "run"), patch.object(deploy, "on_node", on_node), \
                contextlib.redirect_stdout(io.StringIO()):
            deploy.deploy([self.inventory], {"a"})
        self.assertIn("--energy-monitor", scripts["a"][-1])
        self.assertNotIn("--energy-monitor", scripts["b"][-1])
        self.assertIn("--data-advertise-host 198.51.100.2", scripts["b"][-1])
        self.assertNotIn("--data-advertise-host", scripts["a"][-1])


class PlatformTests(Base):
    """Personal machines: Linux without passwordless sudo, and macOS."""

    def probe(self, answer):
        with patch.object(deploy, "on_node", return_value=subprocess.CompletedProcess([], 0, answer, "")):
            return deploy.probe("cfg", "n")

    def test_probe(self):
        self.assertEqual(self.probe("Linux x86_64 sudo none root\n"), ("linux", "amd64", True, "none", "root"))
        self.assertEqual(self.probe("Darwin arm64 nosudo none none\n"), ("darwin", "arm64", False, "none", "none"))
        self.assertEqual(self.probe("Linux aarch64 nosudo kvm none\n"), ("linux", "arm64", False, "kvm", "none"))
        with self.assertRaisesRegex(RuntimeError, "unexpected probe answer: 'FreeBSD amd64"):
            self.probe("FreeBSD amd64 sudo none none\n")
        self.assertEqual(subprocess.run(["bash", "-n"], input=deploy.PROBE, text=True).returncode, 0)

    def test_probe_on_bare_metal_linux(self):
        # systemd-detect-virt prints "none" and exits 1 on bare metal; under
        # set -euo pipefail (as on_node runs scripts) the answer must still be
        # five words.
        with tempfile.TemporaryDirectory() as bin_dir:
            fake = Path(bin_dir) / "systemd-detect-virt"
            fake.write_text("#!/bin/sh\necho none\nexit 1\n")
            fake.chmod(0o755)
            env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}
            out = subprocess.run(["bash", "-c", "set -euo pipefail\n" + deploy.PROBE], text=True,
                                 capture_output=True, env=env)
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertEqual(len(out.stdout.split()), 5, out.stdout)
        self.assertEqual(out.stdout.split()[3], "none")

    def test_energy_wherever_rapl_is(self):
        platforms = {
            "tacc": ("linux", "amd64", True, "none", "module"),     # testbed: the service loads the driver
            "buff": ("linux", "amd64", False, "none", "root"),      # personal: root opens it once
            "buff2": ("linux", "amd64", False, "none", "readable"),  # already opened
            "mini": ("darwin", "arm64", False, "none", "none"),     # no RAPL on macOS
            "fab": ("linux", "amd64", True, "kvm", "readable"),     # a VM's counters are its host's
        }
        on, setup = deploy.energy_plan(platforms, required={"tacc"})
        self.assertEqual(on, {"tacc", "buff", "buff2"})
        self.assertEqual(setup, ["buff"])
        with self.assertRaisesRegex(RuntimeError, "fab: no RAPL counters \\(kvm VM\\)"):
            deploy.energy_plan(platforms, required={"fab"})

    def test_root_setup_needs_a_terminal(self):
        with patch.object(deploy.sys.stdin, "isatty", return_value=False), \
                self.assertRaisesRegex(RuntimeError, "sudo sh -c"):
            deploy.open_rapl("cfg", "buff")
        self.assertNotIn("'", deploy.RAPL_ROOT_SETUP)  # it is passed inside single quotes
        self.assertEqual(subprocess.run(["sh", "-n", "-c", deploy.RAPL_ROOT_SETUP]).returncode, 0)

    def test_each_platform_gets_its_service(self):
        root = deploy.install_for(("linux", "amd64", True), {}, False)
        user = deploy.install_for(("linux", "amd64", False), {}, False)
        mac = deploy.install_for(("darwin", "arm64", False), {"public_address": "198.51.100.7"}, False)
        self.assertIn("/etc/systemd/system/groverd.service", root)
        self.assertEqual(user, mac)  # personal machines: the same command everywhere
        self.assertIn('tmux new-session -d -s groverd "$HOME/grover/bin/groverd --config $HOME/.grover/server_config.toml', mac)
        self.assertIn('if [ ! -f "$HOME/.grover/server_config.toml" ]', mac)  # an existing config is kept
        self.assertNotIn("--energy-monitor", mac)
        self.assertIn("server_config.toml --energy-monitor", deploy.install_for(("linux", "amd64", False), {}, True))
        self.assertNotIn("sudo", mac)
        for script in (root, mac):
            self.assertEqual(subprocess.run(["bash", "-n"], input=script, text=True).returncode, 0)

    def test_notes_are_reported(self):
        out = subprocess.CompletedProcess([], 0, "ok\nnote: no passwordless sudo, so ...\n", "")
        with patch.object(deploy, "on_node", return_value=out), patch.object(deploy, "run"):
            notes = deploy.install("cfg", "buff", {}, False, ("linux", "amd64", False))
        self.assertEqual(notes, ["no passwordless sudo, so ..."])

    def test_a_protocol_that_cannot_open_is_a_note(self):
        def run(*command, **_):
            if "-f" in command:
                return subprocess.CompletedProcess([], 0, '[]', "")
            if "prepare" in command and "tcp" in command:
                return subprocess.CompletedProcess([], 1, "", "error: buff cannot reach mini directly\n")
            return subprocess.CompletedProcess([], 0, "", "")
        out = io.StringIO()
        with patch.object(deploy, "run", run), contextlib.redirect_stdout(out):
            deploy.prepare_routes({"buff-mini": ("buff", None, "mini")})
        self.assertIn("note: buff-mini over tcp not opened: error: buff cannot reach mini directly", out.getvalue())
        self.assertNotIn("over udp", out.getvalue())


class ConnectTests(Base):
    def test_profiles_reach_nodes_over_ssh_through_the_bastion(self):
        self.inventory["nodes"] = {"a": {}, "b": {}}
        with patch.object(deploy, "run") as run:
            deploy.connect(self.inventory)
        calls = [call.args[1:] for call in run.call_args_list]
        jump = ("--ssh-jump", "me_1@bastion.fabric-testbed.net", "--ssh-jump-key", "/k/bastion key",
                "--ssh-jump-addr", "192.0.2.9")
        self.assertEqual(calls, [
            ("profile", "set", "a", "--server", "[2001:db8::1]:22444", "--insecure-control",
             "--ssh-user", "ubuntu", "--ssh-key", "/k/s", *jump),
            ("profile", "set", "b", "--server", "10.0.0.2:22444", "--insecure-control",
             "--ssh-user", "ubuntu", "--ssh-key", "/k/s", *jump)])  # the default profile is left alone


class MainTests(Base):
    def test_stops_before_installing_when_energy_is_unavailable(self):
        self.inventory["nodes"]["r"]["hardware"] = metal(rapl=False)
        err = io.StringIO()
        with patch.object(deploy, "deploy") as install, patch.object(deploy, "connect") as connect, \
                contextlib.redirect_stderr(err):
            self.assertEqual(deploy.main(["--inventory", str(self.write())]), 1)
        install.assert_not_called()
        connect.assert_not_called()
        self.assertIn("r: RAPL not readable", err.getvalue())

    def test_no_install_connects_and_prepares_given_routes(self):
        with patch.object(deploy, "deploy") as install, patch.object(deploy, "connect") as connect, \
                patch.object(deploy, "prepare_routes") as routes, contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(deploy.main(["--inventory", str(self.write()), "--no-install",
                                          "--route", "via=a,r,b"]), 0)
        install.assert_not_called()
        connect.assert_called_once()
        routes.assert_called_once_with({"via": ("a", "r", "b")})


if __name__ == "__main__":
    unittest.main()


class MultipleInventoryTests(Base):
    def write_second(self, nodes):
        path = self.dir / "second.json"
        ssh = self.dir / "second.ssh"
        ssh.write_text("".join(f"Host {n}\n  HostName {n}.example\n  User u\n" for n in nodes))
        path.write_text(json.dumps({"schema_version": 1, "ssh_config": str(ssh),
                                    "nodes": {n: {"requested": {"energy": False}} for n in nodes}}))
        return path

    def run_main(self, *argv):
        err = io.StringIO()
        with patch.object(deploy, "deploy") as install, patch.object(deploy, "connect") as connect, \
                patch.object(deploy, "prepare_routes") as routes, contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(err):
            code = deploy.main(list(argv))
        return code, install, connect, routes, err.getvalue()

    def test_one_run_installs_every_inventory(self):
        first, second = str(self.write()), str(self.write_second(["buff", "mini"]))
        code, install, connect, routes, err = self.run_main("--inventory", first, "--inventory", second)
        self.assertEqual(code, 0, err)
        inventories = install.call_args.args[0]
        self.assertEqual(len(inventories), 2)
        self.assertEqual(connect.call_count, 2)
        made = routes.call_args.args[0]
        self.assertIn("buff-mini", made)          # pairs within each inventory
        self.assertNotIn("a-buff", made)          # but not across them
        code, _, _, routes, err = self.run_main("--inventory", first, "--inventory", second, "--route", "x=a,buff")
        self.assertEqual((code, list(routes.call_args.args[0])), (0, ["x"]), err)  # given routes may span them
        code, _, _, routes, _ = self.run_main("--inventory", first, "--inventory", second, "--no-routes")
        self.assertEqual(code, 0)
        routes.assert_not_called()

    def test_node_names_must_be_unique(self):
        first = str(self.write())
        code, install, *_, err = self.run_main("--inventory", first, "--inventory", str(self.write_second(["a"])))
        self.assertEqual(code, 1)
        install.assert_not_called()
        self.assertIn("nodes named in more than one inventory: a", err)

    def test_ssh_config_per_node(self):
        self.assertEqual(deploy.ssh_configs([{"ssh_config": "x", "nodes": {"a": {}}}, {"ssh_config": "y", "nodes": {"b": {}}}]),
                         {"a": "x", "b": "y"})


class SkipTests(Base):
    def test_skip_leaves_a_node_out(self):
        with patch.object(deploy, "deploy") as install, patch.object(deploy, "connect"), \
                patch.object(deploy, "prepare_routes"), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(deploy.main(["--inventory", str(self.write()), "--skip", "r", "--no-routes"]), 0)
        self.assertEqual(sorted(install.call_args.args[0][0]["nodes"]), ["a", "b"])

    def test_probe_reports_ssh_errors(self):
        failure = subprocess.CalledProcessError(255, ["ssh"], output="", stderr="ssh: connect to host clem port 22: Connection timed out\n")
        with patch.object(deploy, "on_node", side_effect=failure), \
                self.assertRaisesRegex(RuntimeError, "ssh failed: ssh: connect to host clem port 22: Connection timed out"):
            deploy.probe("cfg", "clem")
