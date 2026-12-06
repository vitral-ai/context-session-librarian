import base64
import json
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from csl_bridge_store import BridgeError, encode
from csl_nats_machine import read_private, write_private

try:
    import nkeys
except ImportError:
    nkeys = None


@unittest.skipUnless(nkeys, 'NKeys SDK is required')
class MachineProvisionMigrationTests(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name)
        script = Path(__file__).resolve().parents[1] / 'scripts/migrate-machine-provision.py'
        self.ops = runpy.run_path(str(script))
        self.args = SimpleNamespace(machine='laptop', state=root / 'staged', metadata=root / 'machine.json',
                                    units=root / 'units', owner_response=root / 'owner-response.json')
        self.baseline = '{"machine":"laptop","launcher":"/existing/csl"}\n'
        write_private(self.args.metadata, self.baseline)
        self.request = self.ops['request_key'](self.args.state, 'vi', 'laptop')

    def response(self, subject='csl.vi.adapter.laptop.provision'):
        payload = {
            'sub': self.request['public_key'], 'name': 'csl-adapter-laptop-provision',
            'nats': {'sub': {'allow': [subject]}, 'resp': {'max': 1, 'ttl': 15_000_000_000}},
        }
        jwt = 'e30.' + base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip('=') + '.test'
        write_private(self.args.owner_response, encode({
            'machine': 'laptop', 'public_key': self.request['public_key'], 'machine_jwt': jwt,
        }))

    def test_stage_and_rollback_preserve_pins_and_reuse_local_key(self):
        self.assertEqual(self.ops['request_key'](self.args.state, 'vi', 'laptop'), self.request)
        signer = nkeys.from_seed((self.args.state / 'machine.seed').read_bytes().strip())
        try:
            fields = ('csl-machine-provision-v1', 'vi', 'laptop', self.request['public_key'])
            self.assertTrue(signer.verify('\n'.join(fields).encode(), base64.b64decode(self.request['proof'])))
        finally:
            signer.wipe()
        self.response()
        paths = self.ops['drop_ins'](self.args.units, 'laptop')
        pin = paths[0].with_name('95-existing-pin.conf')
        write_private(pin, '[Service]\nExecStart=/existing/csl\n', config_dir=True)
        for _ in range(2):
            self.ops['stage_install'](self.args, 'vi')
        self.assertEqual(read_private(self.args.metadata)['launcher'], '/existing/csl')
        self.assertEqual(read_private(self.args.metadata)['credentials'], str(self.args.state / 'machine.creds'))
        self.assertTrue(all(path.is_file() for path in paths))
        self.assertEqual((self.args.state / 'machine.creds').stat().st_mode & 0o777, 0o600)
        self.ops['rollback'](self.args)
        self.assertEqual(self.args.metadata.read_text(), self.baseline)
        self.assertTrue(all(not path.exists() for path in paths))
        self.assertEqual(pin.read_text(), '[Service]\nExecStart=/existing/csl\n')

    def test_wrong_listener_scope_cannot_change_metadata_or_units(self):
        self.response('csl.vi.adapter.*.provision')
        with self.assertRaisesRegex(BridgeError, 'exact listener scope'):
            self.ops['stage_install'](self.args, 'vi')
        self.assertEqual(self.args.metadata.read_text(), self.baseline)
        self.assertFalse(self.args.units.exists())
        self.assertFalse((self.args.state / 'machine.creds').exists())

    def test_threadripper_retains_its_existing_machine_credential(self):
        from csl_secrets_person import creds_text

        self.args.machine = 'threadripper'
        self.args.owner_response = None
        self.args.state = self.args.metadata.parent / 'threadripper-staged'
        credential = self.args.metadata.parent / 'existing-machine.creds'
        seed = (self.args.metadata.parent / 'staged/machine.seed').read_bytes().strip()
        payload = {
            'sub': self.request['public_key'], 'name': 'csl-adapter-threadripper-provision',
            'nats': {'sub': {'allow': ['csl.vi.adapter.threadripper.provision']},
                     'resp': {'max': 1, 'ttl': 15_000_000_000}},
        }
        jwt = 'e30.' + base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip('=') + '.test'
        content = creds_text(jwt, seed)
        write_private(credential, content)
        identity = credential.stat().st_ino
        write_private(self.args.metadata, encode({'machine': 'threadripper', 'credentials': str(credential),
                                                   'launcher': '/existing/csl'}))
        self.ops['stage_install'](self.args, 'vi')
        self.ops['rollback'](self.args)
        self.assertEqual(read_private(self.args.metadata)['credentials'], str(credential))
        self.assertEqual(credential.stat().st_ino, identity)
        self.assertEqual(credential.read_text(), content)
        self.assertFalse((self.args.state / 'machine.seed').exists())
