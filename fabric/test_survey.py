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

    def test_start_now_checks_current_capacity_and_submits_without_a_start(self):
        profile = dict(self.profile, start_delay_hours=0)
        manager = MagicMock()
        manager.get_slices.return_value = []
        manager.list_hosts.return_value = self.records
        start, end, workers = survey.find_capacity_window(manager, profile)
        self.assertEqual(manager.list_hosts.call_count, 1)
        self.assertIsNone(manager.list_hosts.call_args.kwargs['start'])
        with tempfile.TemporaryDirectory() as d:
            survey.reserve(manager, profile, workers, start, end, Path(d)/'state.json', 'triangle')
        submit = manager.new_slice.return_value.submit.call_args.kwargs
        self.assertNotIn('lease_start_time', submit)
        self.assertEqual(submit['lease_in_hours'], 168)
        with self.assertRaises(ValueError):
            survey.reservation_window(dict(self.profile, start_delay_hours=0.5))

    def test_whole_host_takes_only_empty_workers_and_all_their_cores(self):
        profile = json.loads(json.dumps(self.profile))
        profile['vm']['whole_host'] = True
        records = [
            dict(name='salt-w1', state='Active', cores_capacity=64, cores_available=32,
                 ram_capacity=512, ram_available=256, disk_available=1000, nic_basic_available=2),
            dict(name='salt-w2', state='Active', cores_capacity=64, cores_available=64,
                 ram_capacity=512, ram_available=512, disk_available=1000, nic_basic_available=2),
            dict(name='dall-w1', state='Active', cores_allocated=0, cores_available=128,
                 ram_allocated=0, ram_available=512, disk_available=1000, nic_basic_available=2),
            dict(name='newy-w1', state='Active', cores_available=64,
                 ram_available=512, disk_available=1000, nic_basic_available=2),
        ]
        workers = survey.eligible_workers(records, profile)
        # salt-w1 has other VMs; dall-w1 has more cores than one VM can take;
        # newy-w1 reports no allocation, so it cannot be shown to be empty.
        self.assertEqual([w['name'] for w in workers], ['salt-w2'])
        self.assertEqual(workers[0]['requested_cores'], 64)
        self.assertEqual(workers[0]['requested_ram_gb'], 256)

    def test_every_node_gets_the_same_size(self):
        profile = json.loads(json.dumps(self.profile))
        profile['vm'].update(cores=64, min_cores=16, ram_gb=256, min_ram_gb=64)
        self.records[0].update(cores_available=64, ram_available=300)
        self.records[1].update(cores_available=24, ram_available=100)
        self.records[2].update(cores_available=48, ram_available=256)
        workers = survey.select_workers(self.records, profile)
        self.assertEqual({w['requested_cores'] for w in workers.values()}, {24})
        # RAM is rounded down to a VM size FABRIC has: 100 GB free -> 64.
        self.assertEqual({w['requested_ram_gb'] for w in workers.values()}, {64})

    def test_ram_requests_are_fabric_sizes_that_fit(self):
        profile = json.loads(json.dumps(self.profile))
        profile['vm'].update(cores=64, min_cores=16, ram_gb=256, min_ram_gb=64)
        for record, free in zip(self.records, (286, 182, 300)):
            record.update(cores_available=64, ram_available=free)
        workers = survey.select_workers(self.records, profile)
        # 182 GB free would round up to 256 and be refused; 128 fits.
        self.assertEqual({w['requested_ram_gb'] for w in workers.values()}, {128})

    def test_avoided_hosts_are_never_chosen(self):
        profile = dict(self.profile, avoid_hosts=['salt-w1'])
        self.assertNotIn('grover-a', survey.select_workers(self.records, profile))

    def test_failed_slice_names_the_node_and_host(self):
        node = MagicMock()
        node.get_name.return_value, node.get_host.return_value = 'grover-b', 'newy-w3'
        survey_slice = MagicMock()
        survey_slice.get_error_messages.return_value = [
            dict(reservation_id='r', notice='Error in creating the server ', sliver=node)]
        self.assertEqual(survey.failure_report(survey_slice),
                         '  grover-b on newy-w3: Error in creating the server')

    def test_failed_vm_stops_the_wait_and_discard_deletes_the_slice(self):
        node = MagicMock()
        node.get_name.return_value, node.get_host.return_value = 'grover-relay', 'salt-w2'
        node.get_reservation_state.return_value = 'Failed'
        manager = MagicMock()
        sl = manager.get_slice.return_value
        sl.get_nodes.return_value = [node]
        sl.is_dead_or_closing.return_value = False
        sl.get_state.return_value = 'Configuring'
        sl.get_error_messages.return_value = []
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/'reservation.json'
            survey.save_json(path, dict(slice_id='s1', slice_name='x', profile=self.profile,
                requested_start='2026-12-05T20:00:00+00:00', requested_end='2099-01-01T00:00:00+00:00'))
            with self.assertRaises(survey.SliceFailed) as failure:
                survey.configure(manager, path, 30)
            self.assertEqual(failure.exception.hosts, ['salt-w2'])
            self.assertIn('grover-relay failed on salt-w2', str(failure.exception))
            with contextlib.redirect_stdout(io.StringIO()):
                survey.discard(manager, path)
            sl.delete.assert_called_once()
            self.assertFalse(path.exists())
            self.assertEqual(len(list(Path(d).glob('reservation.deleted-*.json'))), 1)

    def test_discard_waits_until_fabric_accepts_the_delete(self):
        manager = MagicMock()
        manager.get_slice.return_value.delete.side_effect = [
            Exception("Unable to delete Slices ['s1'] that are not yet stable, try again later"),
            Exception("Unable to delete Slices ['s1'] that are not yet stable, try again later"),
            None]
        manager.get_slices.return_value = []
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/'reservation.json'
            survey.save_json(path, dict(slice_id='s1', slice_name='x'))
            with patch('survey.time.sleep') as sleep, contextlib.redirect_stdout(io.StringIO()):
                survey.discard(manager, path)
            self.assertEqual(manager.get_slice.return_value.delete.call_count, 3)
            self.assertEqual(sleep.call_count, 2)
            self.assertFalse(path.exists())

    def test_discard_gives_up_on_other_errors(self):
        manager = MagicMock()
        manager.get_slice.return_value.delete.side_effect = Exception('permission denied')
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/'reservation.json'
            survey.save_json(path, dict(slice_id='s1', slice_name='x'))
            with self.assertRaises(Exception):
                survey.discard(manager, path)
            self.assertTrue(path.exists())

    def test_insufficient_resources_host_is_avoided_next_time(self):
        node = MagicMock()
        node.get_name.return_value, node.get_host.return_value = 'grover-b', 'newy-w1'
        node.get_reservation_state.return_value = None
        manager = MagicMock()
        sl = manager.get_slice.return_value
        sl.get_nodes.return_value = [node]
        sl.is_dead_or_closing.return_value = True
        sl.get_state.return_value = 'Closing'
        sl.get_error_messages.return_value = [dict(sliver=node,
            notice='Insufficient Resources: newy-w1 cannot serve the requested sliver')]
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/'reservation.json'
            survey.save_json(path, dict(slice_id='s1', slice_name='x', profile=self.profile))
            with self.assertRaises(survey.SliceFailed) as failure:
                survey.configure(manager, path, 30)
        self.assertEqual(failure.exception.hosts, ['newy-w1'])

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

    def test_profiles_reach_nodes_over_ssh_through_the_bastion(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 's.ssh'
            path.write_text('# Generated\nLogLevel ERROR\n\nHost bastion\n  HostName 192.0.2.9\n'
                '  HostKeyAlias bastion.fabric-testbed.net\n  User me_1\n  IdentityFile "/k/bastion key"\n\n'
                'Host grover-b\n  HostName 10.0.0.2\n  User ubuntu\n  IdentityFile "/k/s"\n  ProxyJump bastion\n\n'
                'Host grover-a\n  HostName 2001:db8::1\n  User ubuntu\n  IdentityFile "/k/s"\n  ProxyJump bastion\n')
            with patch.object(deploy, 'run') as run:
                deploy.connect(path)
        calls = [call.args[1:] for call in run.call_args_list]
        jump = ('--ssh-jump', 'me_1@bastion.fabric-testbed.net', '--ssh-jump-key', '/k/bastion key',
                '--ssh-jump-addr', '192.0.2.9')
        self.assertEqual(calls, [
            ('profile', 'set', 'grover-a', '--server', '[2001:db8::1]:22444', '--insecure-control',
             '--ssh-user', 'ubuntu', '--ssh-key', '/k/s', *jump),
            ('profile', 'set', 'grover-b', '--server', '10.0.0.2:22444', '--insecure-control',
             '--ssh-user', 'ubuntu', '--ssh-key', '/k/s', *jump),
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


class WaitingMessageTests(unittest.TestCase):
    def test_says_what_the_slice_waits_on(self):
        from datetime import datetime, timedelta, timezone
        start = datetime(2026, 12, 5, 21, 8, tzinfo=timezone.utc)
        early = survey.waiting_message('AllocatedOK', start, start - timedelta(minutes=41, seconds=30))
        self.assertIn('starts at 21:08 UTC (in 42 min)', early)
        self.assertIn('booting the VMs', survey.waiting_message('AllocatedOK', start, start))
        self.assertIn('VMs: grover-a Active', survey.waiting_message(
            'Configuring', start, start, 'grover-a Active, grover-b Ticketed'))
        self.assertIn('ModifyOK', survey.waiting_message('ModifyOK', start, start))


class StateTest(unittest.TestCase):
    def test_state_lives_under_the_slice_name(self):
        self.assertEqual(survey.state_path_for('grover-x'),
                         survey.ROOT/'experiments'/'fabric'/'grover-x'/'reservation.json')

    def test_ended_slice_is_set_aside(self):
        manager = MagicMock()
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/'reservation.json'
            survey.save_json(path, dict(slice_id='s1', slice_name='x'))
            manager.get_slice.return_value.is_dead_or_closing.return_value = False
            self.assertFalse(survey.set_aside_if_gone(manager, path))
            self.assertTrue(path.exists())
            manager.get_slice.side_effect = Exception('Slice not found: s1')
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertTrue(survey.set_aside_if_gone(manager, path))
            self.assertFalse(path.exists())
            self.assertEqual(len(list(Path(d).glob('reservation.ended-*.json'))), 1)

    def test_uncertain_submission_is_kept(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/'reservation.json'
            survey.save_json(path, dict(slice_name='x'))
            self.assertFalse(survey.set_aside_if_gone(MagicMock(), path))
            self.assertTrue(path.exists())


if __name__ == '__main__':
    unittest.main()
