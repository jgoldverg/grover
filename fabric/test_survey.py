import contextlib
import io
import json
import subprocess
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch
import deploy
import survey


class ReservationTests(unittest.TestCase):
    def setUp(self):
        self.profile = json.loads(Path(__file__).with_name('triangle.json').read_text())
        self.records = [dict(name=site.lower()+'-w1', state='Active', cores_available=32,
            ram_available=128, disk_available=1000, nic_basic_available=2)
            for site in ['SALT', 'DALL', 'NEWY']]

    def test_requires_two_nics_and_all_sites(self):
        self.records[0]['nic_basic_available'] = 1
        workers = survey.select_workers(self.records, self.profile)
        self.assertNotIn('grover-a', workers)
        manager = MagicMock()
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(ValueError):
                survey.reserve(manager, self.profile, workers,
                    *survey.reservation_window(self.profile), Path(d)/'state.json', 'triangle')
        manager.new_slice.assert_not_called()

    def test_triangle_submission_and_resume_guard(self):
        manager = MagicMock()
        manager.get_slices.return_value = []
        manager.new_slice.return_value.submit.return_value = 'slice-id'
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/'state.json'
            args = (manager, self.profile, survey.select_workers(self.records, self.profile),
                    *survey.reservation_window(self.profile), path, 'triangle')
            survey.reserve(*args)
            sl = manager.new_slice.return_value
            self.assertEqual(sl.add_node.call_count, 3)
            self.assertEqual(sl.add_node.return_value.add_component.call_count, 6)
            self.assertEqual(sl.add_l2network.call_count, 3)
            self.assertEqual(sl.submit.call_args.kwargs['lease_in_hours'], 168)
            self.assertEqual(json.loads(path.read_text())['slice_id'], 'slice-id')
            with self.assertRaises(RuntimeError):
                survey.reserve(*args)
            self.assertEqual(sl.submit.call_count, 1)

    def test_uncertain_submission_keeps_state(self):
        manager = MagicMock()
        manager.get_slices.return_value = []
        manager.new_slice.return_value.submit.side_effect = TimeoutError('timeout')
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/'state.json'
            with self.assertRaises(TimeoutError):
                survey.reserve(manager, self.profile, survey.select_workers(self.records, self.profile),
                    *survey.reservation_window(self.profile), path, 'triangle')
            self.assertEqual(json.loads(path.read_text())['status'], 'submission_uncertain')


class LinkTests(unittest.TestCase):
    def test_configures_address_and_mtu_or_fails(self):
        node = MagicMock()
        node.execute.return_value = ('GROVER_LINK_OK\n', '')
        survey.configure_interface(node, 'enp7s0', '192.168.100.1', 30)
        command = node.execute.call_args.args[0]
        self.assertIn('ip link set dev enp7s0 mtu 9000 up', command)
        self.assertIn('ip addr replace 192.168.100.1/30 dev enp7s0', command)
        node.execute.return_value = ('', 'boom')
        with self.assertRaises(RuntimeError):
            survey.configure_interface(node, 'enp7s0', '192.168.100.1', 30)
        with self.assertRaises(RuntimeError):
            survey.configure_interface(node, None, '192.168.100.1', 30)


class DeployTests(unittest.TestCase):
    def test_every_node_gets_the_same_service(self):
        script = deploy.install_script({'net.core.rmem_max': 1})
        self.assertNotIn('advertise', script)
        self.assertNotIn('relay', script)
        self.assertIn('--control-host 127.0.0.1', script)
        self.assertEqual(subprocess.run(['bash', '-n'], input=script, text=True).returncode, 0)

    def test_saves_profiles_and_makes_the_first_the_default(self):
        with patch.object(deploy, 'run') as run:
            deploy.save_profiles({'grover-a': 22451, 'grover-b': 22452})
        calls = [call.args[1:] for call in run.call_args_list]
        self.assertEqual(calls, [
            ('profile', 'set', 'grover-a', '--server', '127.0.0.1:22451', '--insecure-control'),
            ('profile', 'set', 'grover-b', '--server', '127.0.0.1:22452', '--insecure-control'),
            ('profile', 'use', 'grover-a')])

    def test_nodes_ports_and_routes(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 's.ssh'
            path.write_text('Host bastion\n  HostName x\nHost grover-b\nHost grover-a\n')
            self.assertEqual(deploy.nodes_in(path), ['grover-a', 'grover-b'])
        routes = deploy.routes('a', 'r', 'b')
        self.assertEqual(routes, {'direct': ('a', None, 'b'), 'via-relay': ('a', 'r', 'b')})


class SSHTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        patcher = patch.object(survey, 'SSH_CONFIG_DIR', Path(self.dir.name))
        patcher.start()
        self.addCleanup(patcher.stop)
        self.manager = MagicMock()
        self.manager.get_bastion_key_location.return_value = '/keys/bastion'
        self.manager.get_bastion_username.return_value = 'me_1'
        self.manager.get_bastion_host.return_value = 'bastion.example'
        self.node = MagicMock()
        self.node.get_name.return_value = 'grover-a'
        self.node.get_site.return_value = 'LOSA'
        self.node.get_reservation_state.return_value = 'Active'
        self.node.get_error_message.return_value = ''
        self.node.get_private_key_file.return_value = '/keys/sliver'
        self.node.get_username.return_value = None
        self.node.get_management_ip.return_value = '2001:db8::1'
        self.slice = self.manager.get_slice.return_value
        self.slice.get_name.return_value = 's'
        self.slice.get_nodes.return_value = [self.node]

    def test_bastion_choice_requires_a_trusted_key(self):
        def run(command, **_):
            keys = {'10.0.0.1': 'OTHER', '10.0.0.2': 'GOOD'}
            if command[0] == 'ssh-keygen':
                out = '# Host b found: line 1\nb ssh-ed25519 GOOD\n'
            else:
                out = f'{command[-1]} ssh-ed25519 {keys[command[-1]]}\n'
            return MagicMock(stdout=out)
        records = [(0, 0, 0, '', (ip, 22)) for ip in ('10.0.0.1', '10.0.0.2')]
        with patch.object(survey.subprocess, 'run', run), \
                patch.object(survey.socket, 'getaddrinfo', return_value=records) as dns:
            self.assertEqual(survey.trusted_bastion_address('b'), '10.0.0.2')
            dns.return_value = records[:1]
            self.assertIsNone(survey.trusted_bastion_address('b'))

    def run_ssh(self, **kwargs):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = survey.print_ssh(self.manager, **kwargs)
        return code, out.getvalue()

    def test_config_and_commands(self):
        code, out = self.run_ssh(slice_name='s')
        self.assertEqual(code, 0)
        self.manager.get_slice.assert_called_with(name='s')
        self.assertIn('22451:127.0.0.1:22444 grover-a', out)
        path = Path(self.dir.name) / 's.ssh'
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        # OpenSSH itself must accept the file and resolve it as intended.
        resolved = subprocess.run(['ssh', '-G', '-F', path, 'grover-a'], check=True,
                                  capture_output=True, text=True).stdout.splitlines()
        for line in ('hostname 2001:db8::1', 'user ubuntu', 'proxyjump bastion'):
            self.assertIn(line, resolved)

    def test_missing_ip(self):
        self.node.get_management_ip.return_value = None
        code, out = self.run_ssh(slice_id='id')
        self.assertEqual(code, 2)
        self.assertIn('no management IP yet', out)
        self.manager.get_slice.assert_called_with(slice_id='id')


if __name__ == '__main__':
    unittest.main()
