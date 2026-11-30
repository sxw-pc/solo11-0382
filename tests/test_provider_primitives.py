import tempfile
import unittest
from pathlib import Path
from snapshot_chain.provider import Provider, bind_snapshot, checksum
from snapshot_chain.store import database, row
from snapshot_chain.__main__ import run


class ProviderPrimitives(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.provider_path = str(Path(self.tmp.name) / 'provider.sqlite')
        self.controller_path = str(Path(self.tmp.name) / 'controller.sqlite')
        self.p = Provider(self.provider_path)
        self.p.put('old', b'AB')

    def test_blob_identity_never_reused(self):
        self.assertEqual(self.p.read('old'), b'AB')
        with self.assertRaises(ValueError):
            self.p.put('old', b'changed')
        self.p.prepare_delete('delete', 'old')
        self.p.worker('delete', 'applied')
        with self.assertRaises(ValueError):
            self.p.put('old', b'AB')

    def test_cancel_request_is_not_terminal(self):
        self.p.prepare_delete('delete', 'old')
        receipt = self.p.request_cancel('delete')
        self.assertEqual((receipt['state'], receipt['cancel_requested']), ('prepared', 1))
        self.p.worker('delete', 'applied')
        self.assertEqual(self.p.query('delete')['state'], 'applied')
        with self.assertRaises(ValueError):
            self.p.read('old')

    def test_acknowledged_cancel_is_final(self):
        self.p.prepare_delete('delete', 'old')
        self.p.request_cancel('delete')
        self.assertEqual(self.p.worker('delete', 'cancelled')['state'], 'cancelled')
        self.assertEqual(self.p.worker('delete', 'applied')['state'], 'cancelled')
        self.assertEqual(self.p.read('old'), b'AB')

    def test_copy_is_independent_and_idempotent_after_source_delete(self):
        copied = self.p.copy('copy', 'old', 'new')
        self.p.prepare_delete('delete', 'old')
        self.p.worker('delete', 'applied')
        self.assertEqual(self.p.read('new'), b'AB')
        self.assertEqual(self.p.copy('copy', 'old', 'new'), copied)
        with self.assertRaises(ValueError):
            self.p.copy('copy', 'old', 'other')

    def test_controller_rollback_does_not_undo_provider_effect(self):
        run(self.controller_path, 'snapshot', {'event_id': 'root', 'id': 's0', 'version': 1,
            'parent': None, 'generation': 0, 'checksum': checksum(b'AB'), 'captured_at': 0})
        with self.assertRaisesRegex(RuntimeError, 'interrupt'):
            with database(self.controller_path) as con:
                bind_snapshot(con, 's0', self.provider_path, 'old')
                con.execute('INSERT INTO holds VALUES(?,?,?,?)', ('h', 's0', 1, 1))
                self.p.copy('copy', 'old', 'independent')
                raise RuntimeError('interrupt')
        self.assertEqual(self.p.read('independent'), b'AB')
        with database(self.controller_path) as con:
            self.assertIsNone(row(con, 'SELECT * FROM holds WHERE id=?', ('h',)))

    def test_binding_checks_real_payload(self):
        run(self.controller_path, 'snapshot', {'event_id': 'root', 'id': 's0', 'version': 1,
            'parent': None, 'generation': 0, 'checksum': 'not-the-bytes', 'captured_at': 0})
        with database(self.controller_path) as con:
            with self.assertRaisesRegex(ValueError, 'checksum mismatch'):
                bind_snapshot(con, 's0', self.provider_path, 'old')
