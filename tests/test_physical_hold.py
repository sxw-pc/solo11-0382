import base64
import tempfile
import unittest
from pathlib import Path

from snapshot_chain.provider import Provider, checksum
from snapshot_chain.store import database, row, rows
from snapshot_chain import physical
from snapshot_chain.__main__ import run


class PhysicalHoldContract(unittest.TestCase):
    """Two independent SQLite databases; provider effects commit on their own.

    At most three lineage nodes, one freeze order and two old delete jobs per
    object. Every assertion about protection is backed by a real provider read.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.provider_path = str(Path(self.tmp.name) / 'provider.sqlite')
        self.controller_path = str(Path(self.tmp.name) / 'controller.sqlite')
        self.provider = Provider(self.provider_path)
        self.provider.put('old', b'AB')
        run(self.controller_path, 'snapshot',
            {'event_id': 's0-event', 'id': 's0', 'version': 1, 'parent': None,
             'generation': 0, 'checksum': checksum(b'AB'), 'captured_at': 10})
        with database(self.controller_path) as con:
            physical.register_initial_binding(con, self.provider_path, 's0', 'old')

    def _prepare_hold(self, snapshot_id='s0'):
        return run(self.controller_path, 'physical-hold',
                   {'event_id': 'hold-prepare', 'action': 'prepare',
                    'id': 'hold', 'version': 1, 'snapshot_id': snapshot_id})

    def _continue(self, event_id='hold-continue', **extra):
        payload = {'event_id': event_id, 'action': 'continue',
                   'id': 'hold', 'version': 1}
        payload.update(extra)
        return run(self.controller_path, 'physical-hold', payload)

    def _read_bytes(self, snapshot_id):
        result = run(self.controller_path, 'physical-read',
                     {'event_id': 'read-' + snapshot_id, 'id': 'read-' + snapshot_id,
                      'version': 1, 'snapshot_id': snapshot_id})
        self.assertEqual(result['status'], 'ok')
        return base64.b64decode(result['payload_b64'])

    def _two_pending_jobs(self, blob_id, cancel=()):
        for job in ('job-1', 'job-2'):
            self.provider.prepare_delete(job, blob_id)
        for job in cancel:
            self.provider.request_cancel(job)

    def test_cancel_request_is_not_terminal_and_pending_blocks_deletes(self):
        self._two_pending_jobs('old', cancel=('job-1', 'job-2'))
        prepared = self._prepare_hold()
        self.assertEqual(prepared['status'], 'pending')
        self.assertEqual(prepared['covered'], ['s0'])
        # The pending intent is visible to both delete entry points, including
        # callers that never look at the physical-hold table themselves.
        logical = run(self.controller_path, 'delete',
                      {'event_id': 'del', 'id': 'del', 'version': 1,
                       'snapshot_id': 's0', 'at': 100})
        self.assertEqual(logical['status'], 'blocked')
        self.assertIn('physical_hold:hold', logical['reasons'])
        gated = run(self.controller_path, 'physical-delete',
                    {'event_id': 'pdel', 'id': 'pdel', 'version': 1,
                     'snapshot_id': 's0', 'at': 100, 'job_id': 'granted-job'})
        self.assertEqual(gated['status'], 'blocked')
        self.assertIn('physical_hold:hold', gated['reasons'])
        # No provider job may be created while the gate is closed.
        with self.assertRaises(ValueError):
            self.provider.query('granted-job')
        # A single read while jobs are still prepared is not enough to admit.
        waiting = self._continue()
        self.assertEqual(waiting['status'], 'pending')
        self.assertEqual(waiting['reasons'], ['old_delete_work_pending'])
        self.assertEqual(waiting['nodes'][0]['pending_jobs'], ['job-1', 'job-2'])

    def test_cancelled_terminals_let_the_original_object_fulfill_the_hold(self):
        self._two_pending_jobs('old', cancel=('job-1', 'job-2'))
        self._prepare_hold()
        self.assertEqual(self._continue()['status'], 'pending')
        self.provider.worker('job-1', 'cancelled')
        self.provider.worker('job-2', 'cancelled')
        admitted = self._continue(event_id='hold-continue-2')
        self.assertEqual(admitted['status'], 'accepted')
        node = admitted['nodes'][0]
        self.assertEqual(node['blob_id'], 'old')
        self.assertIsNone(node['effect_id'])
        self.assertEqual(self._read_bytes('s0'), b'AB')
        # The original media identity remains and is still directly readable.
        self.assertEqual(self.provider.read('old'), b'AB')
        queried = run(self.controller_path, 'physical-hold',
                      {'event_id': 'hold-query', 'action': 'query',
                       'id': 'hold', 'version': 1})
        self.assertEqual(queried['status'], 'accepted')
        self.assertTrue(all(n['protected'] for n in queried['nodes']))

    def test_independent_copy_survives_late_applied_deletions(self):
        self._two_pending_jobs('old', cancel=('job-1',))
        self._prepare_hold()
        admitted = self._continue(copies=[
            {'snapshot_id': 's0', 'effect_id': 'copy-1', 'target_blob': 'fresh-copy'}])
        self.assertEqual(admitted['status'], 'accepted')
        self.assertEqual(admitted['nodes'][0]['blob_id'], 'fresh-copy')
        self.assertEqual(admitted['nodes'][0]['source_blob_id'], 'old')
        # The old jobs only ever name the old immutable identity.
        self.provider.worker('job-1', 'applied')
        self.provider.worker('job-2', 'applied')
        with self.assertRaises(ValueError):
            self.provider.read('old')
        # The promised content still comes out of the protected binding.
        self.assertEqual(self._read_bytes('s0'), b'AB')
        self.assertEqual(self.provider.read('fresh-copy'), b'AB')

    def test_controller_interruption_restarts_from_real_receipts(self):
        self._two_pending_jobs('old', cancel=('job-1',))
        self._prepare_hold()
        # The provider copy commits independently; the controller then crashes
        # before it can record the binding.
        with self.assertRaisesRegex(RuntimeError, 'interrupt'):
            with database(self.controller_path) as con:
                hold = row(con, 'SELECT * FROM physical_holds WHERE id=?', ('hold',))
                node = row(con, 'SELECT * FROM snapshots WHERE id=?', ('s0',))
                physical.admit_node(con, Provider(self.provider_path), node, hold,
                                    {'effect_id': 'copy-1', 'target_blob': 'fresh-copy'})
                raise RuntimeError('interrupt')
        self.assertEqual(self.provider.read('fresh-copy'), b'AB')
        with database(self.controller_path) as con:
            self.assertIsNone(physical.protected_binding(con, 's0'))
            self.assertEqual(row(con, "SELECT state FROM physical_holds WHERE id='hold'")['state'],
                             'pending')
        # Restart resumes with the same effect id: the object is not recreated.
        resumed = self._continue(copies=[
            {'snapshot_id': 's0', 'effect_id': 'copy-1', 'target_blob': 'fresh-copy'}])
        self.assertEqual(resumed['status'], 'accepted')
        with database(self.provider_path) as con:
            blobs = {r['id']: r['state'] for r in con.execute('SELECT id,state FROM blobs')}
        self.assertEqual(blobs, {'old': 'live', 'fresh-copy': 'live'})
        with database(self.controller_path) as con:
            history = rows(con, 'SELECT * FROM physical_binding_history')
        self.assertEqual(len(history), 1)
        self.provider.worker('job-1', 'applied')
        self.provider.worker('job-2', 'applied')
        self.assertEqual(self._read_bytes('s0'), b'AB')

    def _new_child(self, snap_id, payload, captured_at=11):
        self.provider.put('blob-' + snap_id, payload)
        with database(self.controller_path) as con:
            physical.register_initial_binding(
                con, self.provider_path, snap_id, 'blob-' + snap_id)
        return {'event_id': 'event-' + snap_id, 'id': snap_id, 'version': 1,
                'parent': 's0', 'generation': 1,
                'checksum': checksum(payload), 'captured_at': captured_at}

    def test_descendants_need_protected_bindings_but_the_tree_is_not_locked(self):
        self._two_pending_jobs('old', cancel=('job-1',))
        self._prepare_hold()
        self._continue(copies=[
            {'snapshot_id': 's0', 'effect_id': 'copy-0', 'target_blob': 'copy-s0'}])
        # A child whose blob still has executable old cleanup work must wait...
        child = self._new_child('s1', b'CD')
        self.provider.prepare_delete('cleanup-1', 'blob-s1')
        blocked = run(self.controller_path, 'snapshot',
                      dict(child, event_id='event-s1-blocked'))
        self.assertEqual(blocked['status'], 'rejected')
        self.assertEqual(blocked['reason'], 'old_delete_work_pending')
        with database(self.controller_path) as con:
            self.assertIsNone(row(con, 'SELECT * FROM snapshots WHERE id=?', ('s1',)))
        # ...or form an independent protected copy first.
        accepted = run(self.controller_path, 'snapshot', dict(
            child, event_id='event-s1-copy',
            physical_binding={'effect_id': 'copy-1', 'target_blob': 'copy-s1'}))
        self.assertEqual(accepted['status'], 'accepted')
        self.assertEqual(accepted['chain'], ['s1', 's0'])
        # A fresh binding with no outstanding delete rights admits directly,
        # so the lineage can keep growing instead of freezing forever.
        self.provider.put('clean-blob', b'EF')
        with database(self.controller_path) as con:
            physical.register_initial_binding(con, self.provider_path, 's2', 'clean-blob')
        grandchild = {'event_id': 'event-s2', 'id': 's2', 'version': 1, 'parent': 's1',
                      'generation': 2, 'checksum': checksum(b'EF'), 'captured_at': 12}
        self.assertEqual(run(self.controller_path, 'snapshot', grandchild)['status'],
                         'accepted')
        self.provider.worker('job-1', 'applied')
        self.provider.worker('job-2', 'applied')
        self.provider.request_cancel('cleanup-1')
        self.provider.worker('cleanup-1', 'cancelled')
        self.assertEqual(self._read_bytes('s0'), b'AB')
        self.assertEqual(self._read_bytes('s1'), b'CD')
        self.assertEqual(self._read_bytes('s2'), b'EF')
        queried = run(self.controller_path, 'physical-hold',
                      {'event_id': 'hold-query', 'action': 'query',
                       'id': 'hold', 'version': 1})
        self.assertEqual([n['snapshot_id'] for n in queried['nodes']],
                         ['s0', 's1', 's2'])
        self.assertTrue(all(n['protected'] for n in queried['nodes']))

    def test_missing_source_bytes_never_count_as_protected(self):
        self._two_pending_jobs('old')
        # One job applies before admission: the source bytes are gone.
        self.provider.worker('job-1', 'applied')
        self._prepare_hold()
        waiting = self._continue()
        self.assertEqual(waiting['status'], 'pending')
        self.assertIn('physical_bytes_unavailable', waiting['reasons'])
        # Copying cannot conjure the bytes back either.
        copied = self._continue(event_id='hold-continue-copy', copies=[
            {'snapshot_id': 's0', 'effect_id': 'copy-late', 'target_blob': 'too-late'}])
        self.assertEqual(copied['status'], 'pending')
        self.assertIn('physical_bytes_unavailable', copied['reasons'])
        with database(self.controller_path) as con:
            self.assertEqual(row(con, "SELECT state FROM physical_holds WHERE id='hold'")['state'],
                             'pending')
            self.assertIsNone(physical.protected_binding(con, 's0'))
        read_result = run(self.controller_path, 'physical-read',
                          {'event_id': 'read-fail', 'id': 'read-fail', 'version': 1,
                           'snapshot_id': 's0'})
        self.assertEqual(read_result['status'], 'rejected')
        self.assertEqual(read_result['reason'], 'no_physical_protection')

    def test_pending_freeze_already_gates_new_descendants(self):
        self._prepare_hold()
        # No initial binding registered for s1: admission is refused rather
        # than accepting an unprotected descendant for an async repair later.
        candidate = {'event_id': 'event-s1', 'id': 's1', 'version': 1, 'parent': 's0',
                     'generation': 1, 'checksum': checksum(b'XY'), 'captured_at': 11}
        self.assertEqual(run(self.controller_path, 'snapshot', candidate)['reason'],
                         'no_physical_binding')
        self.provider.put('blob-s1', b'XY')
        with database(self.controller_path) as con:
            physical.register_initial_binding(con, self.provider_path, 's1', 'blob-s1')
        admitted = dict(candidate, event_id='event-s1-bound')
        self.assertEqual(run(self.controller_path, 'snapshot', admitted)['status'],
                         'accepted')

    def test_gated_physical_delete_creates_only_fixed_blob_work(self):
        # With no freeze at all, the control plane may authorize a physical
        # deletion; the provider job names exactly the bound blob.
        authorized = run(self.controller_path, 'physical-delete',
                         {'event_id': 'grant', 'id': 'grant', 'version': 1,
                          'snapshot_id': 's0', 'at': 100, 'job_id': 'fixed-job'})
        self.assertEqual(authorized['status'], 'deleted')
        self.assertEqual(authorized['blob_id'], 'old')
        receipt = self.provider.query('fixed-job')
        self.assertEqual((receipt['blob_id'], receipt['state']), ('old', 'prepared'))
        with database(self.controller_path) as con:
            self.assertEqual(row(con, "SELECT state FROM snapshots WHERE id='s0'")['state'],
                             'deleted')
        # The provider never consults the controller's holds table: a second
        # direct admin job is outside this contract and not orchestrated here.
        self.provider.worker('fixed-job', 'applied')
        with self.assertRaises(ValueError):
            self.provider.read('old')

    def test_physical_read_fails_on_real_byte_loss_not_on_a_certificate(self):
        self._two_pending_jobs('old', cancel=('job-1',))
        self._prepare_hold()
        self._continue(copies=[
            {'snapshot_id': 's0', 'effect_id': 'copy-1', 'target_blob': 'fresh-copy'}])
        self.assertEqual(self._read_bytes('s0'), b'AB')
        # An out-of-contract provider administrator deletes the protected blob.
        self.provider.prepare_delete('rogue-job', 'fresh-copy')
        self.provider.worker('rogue-job', 'applied')
        result = run(self.controller_path, 'physical-read',
                     {'event_id': 'read-lost', 'id': 'read-lost', 'version': 1,
                      'snapshot_id': 's0'})
        self.assertEqual(result['status'], 'rejected')
        self.assertEqual(result['reason'], 'physical_bytes_unavailable')
        queried = run(self.controller_path, 'physical-hold',
                      {'event_id': 'query-lost', 'action': 'query',
                       'id': 'hold', 'version': 1})
        self.assertFalse(queried['nodes'][0]['protected'])
        self.assertFalse(queried['nodes'][0]['readable'])

    def test_stale_hold_versions_and_logical_mode_are_unchanged(self):
        self._prepare_hold()
        stale = run(self.controller_path, 'physical-hold',
                    {'event_id': 'stale', 'action': 'prepare', 'id': 'hold',
                     'version': 0, 'snapshot_id': 's0'})
        self.assertEqual(stale['status'], 'rejected')
        self.assertEqual(stale['reason'], 'stale_hold_version')
        bad_continue = run(self.controller_path, 'physical-hold',
                           {'event_id': 'bad-continue', 'action': 'continue',
                            'id': 'hold', 'version': 9})
        self.assertEqual(bad_continue['reason'], 'stale_hold_version')
        # Pure logical mode: snapshots and logical holds without any physical
        # contract keep their original metadata-only behavior.
        self.provider.put('logic', b'LM')
        run(self.controller_path, 'snapshot',
            {'event_id': 'logical-snapshot', 'id': 'logical', 'version': 1,
             'parent': None, 'generation': 0, 'checksum': checksum(b'LM'),
             'captured_at': 1})
        logical_hold = run(self.controller_path, 'hold',
                           {'event_id': 'logical-hold', 'id': 'lh', 'version': 1,
                            'snapshot_id': 'logical', 'active': True})
        self.assertEqual(logical_hold['status'], 'accepted')
        blocked = run(self.controller_path, 'delete',
                      {'event_id': 'logical-delete', 'id': 'ld', 'version': 1,
                       'snapshot_id': 'logical', 'at': 2})
        self.assertEqual(blocked['reasons'], ['hold:lh'])
        # A physical read requires a real protection binding, not a certificate.
        no_protection = run(self.controller_path, 'physical-read',
                            {'event_id': 'logical-read', 'id': 'logical-read',
                             'version': 1, 'snapshot_id': 'logical'})
        self.assertEqual(no_protection['status'], 'rejected')
        self.assertEqual(no_protection['reason'], 'no_physical_protection')


if __name__ == '__main__':
    unittest.main()
