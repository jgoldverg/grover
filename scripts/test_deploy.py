"""Tests for scripts/deploy.py. Offline; Python 3 standard library.

    python3 -m unittest discover -s scripts -p 'test_*.py'
"""
import contextlib
import io
import json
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
        self.assertIn("--energy-monitor", script)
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
            scripts.setdefault(node, []).append(script)
            return subprocess.CompletedProcess([], 0, "", "")
        with patch.object(deploy, "build"), patch.object(deploy, "run"), patch.object(deploy, "on_node", on_node), \
                contextlib.redirect_stdout(io.StringIO()):
            deploy.deploy(self.inventory, {"a"})
        self.assertIn("--energy-monitor", scripts["a"][-1])
        self.assertNotIn("--energy-monitor", scripts["b"][-1])
        self.assertIn("--data-advertise-host 198.51.100.2", scripts["b"][-1])
        self.assertNotIn("--data-advertise-host", scripts["a"][-1])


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
             "--ssh-user", "ubuntu", "--ssh-key", "/k/s", *jump),
            ("profile", "use", "a")])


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
