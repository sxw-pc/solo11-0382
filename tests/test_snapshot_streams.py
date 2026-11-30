import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from snapshot_chain.__main__ import run
from snapshot_chain.provider import Provider, bind_snapshot, checksum
from snapshot_chain.store import database, row, rows
from snapshot_chain.stream import decode, encode_full, encode_incremental

SEED = 'seed-5cb939bf802e664d12deded3'


def material(tag, length):
    """Deterministic real bytes derived from the fixed test seed."""
    out = b''
    counter = 0
    while len(out) < length:
        out += hashlib.sha256(f'{SEED}:{tag}:{counter}'.encode()).digest()
        counter += 1
    return out[:length]


def greedy_incremental(parent, target):
    """Longest-match greedy (copies only when a match beats two bytes)."""
    def match_at(i):
        best_off = best_len = 0
        for off in range(len(parent)):
            run = 0
            while (i + run < len(target) and off + run < len(parent)
                   and parent[off + run] == target[i + run]):
                run += 1
            if run > best_len:
                best_off, best_len = off, run
        return best_off, best_len

    out = bytearray([1])
    i = 0
    while i < len(target):
        off, run = match_at(i)
        if run > 2:
            out += bytes([1, off, run])
            i += run
        else:
            j = i
            while j < len(target) and match_at(j)[1] <= 2:
                j += 1
            out += bytes([0, j - i]) + target[i:j]
            i = j
    return bytes(out)


class SnapshotStreamTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.sender_db = str(Path(self.tmp.name) / 'sender.sqlite')
        self.receiver_db = str(Path(self.tmp.name) / 'receiver.sqlite')
        self.provider_path = str(Path(self.tmp.name) / 'provider.sqlite')
        self.provider = Provider(self.provider_path)

    def bind_node(self, sid, parent, generation, data, captured_at):
        accepted = run(self.sender_db, 'snapshot', {
            'event_id': 'snap-' + sid, 'id': sid, 'version': 1, 'parent': parent,
            'generation': generation, 'checksum': checksum(data), 'captured_at': captured_at})
        self.assertEqual(accepted['status'], 'accepted')
        self.provider.put('blob-' + sid, data)
        with database(self.sender_db) as con:
            bind_snapshot(con, sid, self.provider_path, 'blob-' + sid)

    def export(self, sid, kind, event=None):
        return run(self.sender_db, 'stream-export', {
            'event_id': event or f'export-{sid}-{kind}', 'id': f'export-{sid}-{kind}',
            'version': 1, 'snapshot_id': sid, 'kind': kind})

    def parent_source(self, sid):
        return {'provider_path': self.provider_path, 'blob_id': 'blob-' + sid}

    def restore(self, rid, packet, expected, parent_source=None):
        return run(self.receiver_db, 'stream-restore', {
            'event_id': 'ev-' + rid, 'id': rid, 'version': 1, 'packet': packet,
            'expected': expected, 'parent_source': parent_source})

    def read_view(self, rid):
        return run(self.receiver_db, 'stream-read', {'id': rid})

    def test_abc_counterexample_optimal_beats_greedy(self):
        parent, target = b'ABCXBCDE', b'ABCDE'
        optimal = encode_incremental(parent, target)
        # LITERAL 'A' then COPY offset 4 length 4 ('BCDE'): shortest legal split
        self.assertEqual(optimal, b'\x01\x00\x01A\x01\x04\x04')
        self.assertEqual(len(optimal), 7)
        self.assertEqual(len(greedy_incremental(parent, target)), 8)
        self.assertEqual(decode(optimal, parent=parent, kind='incremental'), target)
        self.assertEqual(encode_full(target), b'\x00ABCDE')
        self.bind_node('s0', None, 0, parent, 10)
        self.bind_node('s1', 's0', 1, target, 11)
        result = self.export('s1', 'incremental')
        self.assertEqual(result['status'], 'exported')
        self.assertEqual(result['payload_bytes'], 7)
        self.assertEqual(result['incremental_payload_bytes'], 7)
        # the 6-byte full image is honestly reported as smaller
        self.assertEqual(result['full_payload_bytes'], 6)
        self.assertEqual(bytes.fromhex(result['packet']['payload']), optimal)
        descriptor = result['packet']['descriptor']
        self.assertEqual(descriptor['snapshot_id'], 's1')
        self.assertEqual(descriptor['captured_at'], 11)
        self.assertEqual(descriptor['length'], 5)
        self.assertEqual(descriptor['checksum'], checksum(target))
        self.assertEqual(descriptor['parent'],
                         {'snapshot_id': 's0', 'checksum': checksum(parent)})
        full = self.export('s1', 'full')
        self.assertEqual(full['payload_bytes'], 6)
        self.assertEqual(full['incremental_payload_bytes'], 7)
        self.assertIsNone(full['packet']['descriptor']['parent'])

    def test_single_byte_change_incremental_is_ten_bytes(self):
        parent = b'abcdefghijklmnopqrstuvwxyz012345'
        target = parent[:16] + b'!' + parent[17:]
        self.bind_node('s0', None, 0, parent, 10)
        self.bind_node('s1', 's0', 1, target, 11)
        inc = self.export('s1', 'incremental')
        self.assertEqual(inc['payload_bytes'], 10)  # COPY 16, LITERAL '!', COPY 15
        self.assertEqual(inc['full_payload_bytes'], 33)
        full = self.export('s1', 'full')
        self.assertEqual(full['payload_bytes'], 33)
        # both packets independently restore the same target on the receiver
        for rid, packet, source in (('r-inc', inc['packet'], self.parent_source('s0')),
                                    ('r-full', full['packet'], None)):
            result = self.restore(rid, packet, packet['descriptor'], source)
            self.assertEqual(result['status'], 'ready')
            view = self.read_view(rid)
            self.assertEqual(view['status'], 'ready')
            self.assertEqual(bytes.fromhex(view['payload']), target)

    def test_zero_and_one_bytes_inside_literals_are_data(self):
        manual = bytes([1, 0, 4, 0, 1, 0, 1])
        self.assertEqual(decode(manual, parent=b'', kind='incremental'), b'\x00\x01\x00\x01')
        parent = material('lit-parent', 16)
        target = b'\x00\x01\x00\x01' + material('lit-target', 12)
        self.assertEqual(decode(encode_incremental(parent, target),
                                parent=parent, kind='incremental'), target)
        self.assertEqual(decode(encode_full(target), kind='full'), target)
        self.bind_node('z0', None, 0, parent, 10)
        self.bind_node('z1', 'z0', 1, target, 11)
        packet = self.export('z1', 'incremental')['packet']
        result = self.restore('z1', packet, packet['descriptor'], self.parent_source('z0'))
        self.assertEqual(result['status'], 'ready')
        self.assertEqual(bytes.fromhex(self.read_view('z1')['payload']), target)

    def test_malformed_streams_rejected(self):
        parent = b'ABCXBCDE'
        with self.assertRaisesRegex(ValueError, 'copy_out_of_bounds'):
            decode(bytes([1, 1, 7, 2]), parent=parent, kind='incremental')
        with self.assertRaisesRegex(ValueError, 'copy_out_of_bounds'):
            decode(bytes([1, 1, 8, 1]), parent=parent, kind='incremental')
        with self.assertRaisesRegex(ValueError, 'payload_truncated'):
            decode(bytes([1, 0]), parent=parent, kind='incremental')
        with self.assertRaisesRegex(ValueError, 'payload_truncated'):
            decode(bytes([1, 0, 5, 65, 66]), parent=parent, kind='incremental')
        with self.assertRaisesRegex(ValueError, 'payload_truncated'):
            decode(bytes([1, 1, 3]), parent=parent, kind='incremental')
        with self.assertRaisesRegex(ValueError, 'unknown_opcode'):
            decode(bytes([1, 7, 0]), parent=parent, kind='incremental')
        with self.assertRaisesRegex(ValueError, 'zero_length'):
            decode(bytes([1, 0, 0]), parent=parent, kind='incremental')
        with self.assertRaisesRegex(ValueError, 'zero_length'):
            decode(bytes([1, 1, 0, 0]), parent=parent, kind='incremental')
        with self.assertRaisesRegex(ValueError, 'unknown_stream_kind'):
            decode(bytes([9, 65]))
        with self.assertRaisesRegex(ValueError, 'empty_payload'):
            decode(b'')
        with self.assertRaisesRegex(ValueError, 'kind_mismatch'):
            decode(encode_full(b'AB'), kind='incremental')
        # COPY reads the immutable parent, never the emitted output buffer
        self.assertEqual(decode(bytes([1, 0, 1, 65, 1, 0, 1]),
                                parent=b'B', kind='incremental'), b'AB')

    def test_truncated_or_unknown_opcode_packets_rejected_end_to_end(self):
        parent, target = material('e2e-parent', 20), material('e2e-target', 20)
        self.bind_node('s0', None, 0, parent, 10)
        self.bind_node('s1', 's0', 1, target, 11)
        packet = self.export('s1', 'incremental')['packet']
        truncated = {'descriptor': packet['descriptor'], 'payload': packet['payload'][:-2]}
        result = self.restore('r-trunc', truncated, packet['descriptor'],
                              self.parent_source('s0'))
        self.assertEqual((result['status'], result['reason']), ('rejected', 'payload_truncated'))
        broken = {'descriptor': packet['descriptor'], 'payload': bytes([1, 7, 0]).hex()}
        result = self.restore('r-op', broken, packet['descriptor'], self.parent_source('s0'))
        self.assertEqual((result['status'], result['reason']), ('rejected', 'unknown_opcode'))
        self.assertEqual(self.read_view('r-trunc')['status'], 'unavailable')
        self.assertEqual(self.read_view('r-op')['status'], 'unavailable')

    def test_parent_identity_or_checksum_substitution_rejected(self):
        parent, target, sibling = (material('sub-parent', 24), material('sub-target', 24),
                                   material('sub-sibling', 24))
        self.bind_node('s0', None, 0, parent, 10)
        self.bind_node('s1', 's0', 1, target, 11)
        self.bind_node('s1x', 's0', 1, sibling, 11)  # same generation, other bytes
        packet = self.export('s1', 'incremental')['packet']
        descriptor = packet['descriptor']

        def tampered(path, value):
            copy = json.loads(json.dumps(descriptor))
            node = copy
            for key in path[:-1]:
                node = node[key]
            node[path[-1]] = value
            return copy

        # trusted descriptor naming another parent identity
        self.assertEqual(self.restore('r-pid', packet, tampered(('parent', 'snapshot_id'), 's1x'),
                                      self.parent_source('s0'))['reason'], 'descriptor_mismatch')
        # trusted descriptor with the parent digest replaced
        self.assertEqual(self.restore('r-psum', packet,
                                      tampered(('parent', 'checksum'), checksum(sibling)),
                                      self.parent_source('s0'))['reason'], 'descriptor_mismatch')
        # parent read entry pointed at the same-generation sibling blob
        self.assertEqual(self.restore('r-sib', packet, descriptor,
                                      self.parent_source('s1x'))['reason'],
                         'parent_checksum_mismatch')
        # packet self-declares a parent the trusted descriptor does not name
        forged = json.loads(json.dumps(packet))
        forged['descriptor']['parent']['snapshot_id'] = 's1x'
        self.assertEqual(self.restore('r-forged', forged, descriptor,
                                      self.parent_source('s0'))['reason'], 'descriptor_mismatch')
        # trusted target digest replaced
        self.assertEqual(self.restore('r-tsum', packet,
                                      tampered(('checksum',), checksum(sibling)),
                                      self.parent_source('s0'))['reason'], 'descriptor_mismatch')
        # the honest request still lands afterwards
        honest = self.restore('r-ok', packet, descriptor, self.parent_source('s0'))
        self.assertEqual(honest['status'], 'ready')
        self.assertEqual(bytes.fromhex(self.read_view('r-ok')['payload']), target)

    def test_view_survives_parent_delete_new_incremental_waits_full_lands(self):
        parent, target = material('life-parent', 32), material('life-target', 32)
        self.bind_node('s0', None, 0, parent, 10)
        self.bind_node('s1', 's0', 1, target, 11)
        inc = self.export('s1', 'incremental')['packet']
        full = self.export('s1', 'full')['packet']
        # the packet alone carries the target: deleting the source target blob
        # must not matter, the receiver never falls back to the original blob
        self.provider.prepare_delete('job-target', 'blob-s1')
        self.assertEqual(self.provider.worker('job-target', 'applied')['state'], 'applied')
        with self.assertRaises(ValueError):
            self.provider.read('blob-s1')
        first = self.restore('r1', inc, inc['descriptor'], self.parent_source('s0'))
        self.assertEqual(first['status'], 'ready')
        # the parent blob's native worker truly applies its deletion
        self.provider.prepare_delete('job-parent', 'blob-s0')
        self.assertEqual(self.provider.worker('job-parent', 'applied')['state'], 'applied')
        with self.assertRaises(ValueError):
            self.provider.read('blob-s0')
        # the old successful view still serves the child image
        view = self.read_view('r1')
        self.assertEqual(view['status'], 'ready')
        self.assertEqual(bytes.fromhex(view['payload']), target)
        # same-identity retry returns the original receipt without the parent
        retry = run(self.receiver_db, 'stream-restore', {
            'event_id': 'ev-r1-retry', 'id': 'r1', 'version': 1, 'packet': inc,
            'expected': inc['descriptor'], 'parent_source': self.parent_source('s0')})
        self.assertEqual(retry, first)
        # a new incremental identity must re-satisfy the parent condition
        second = self.restore('r2', inc, inc['descriptor'], self.parent_source('s0'))
        self.assertEqual((second['status'], second['reason']), ('rejected', 'parent_unavailable'))
        self.assertEqual(self.read_view('r2')['status'], 'unavailable')
        # a full packet for the same target lands under a new identity
        third = self.restore('r3', full, full['descriptor'])
        self.assertEqual(third['status'], 'ready')
        self.assertEqual(bytes.fromhex(self.read_view('r3')['payload']), target)

    def test_export_after_parent_blob_loss(self):
        parent, target = material('loss-parent', 24), material('loss-target', 24)
        self.bind_node('s0', None, 0, parent, 10)
        self.bind_node('s1', 's0', 1, target, 11)
        self.provider.prepare_delete('job-parent', 'blob-s0')
        self.assertEqual(self.provider.worker('job-parent', 'applied')['state'], 'applied')
        # incremental export cannot fabricate the missing parent image
        late_inc = self.export('s1', 'incremental')
        self.assertEqual((late_inc['status'], late_inc['reason']),
                         ('rejected', 'parent_unavailable'))
        # full export still lands and honestly reports incremental as unavailable
        late_full = self.export('s1', 'full')
        self.assertEqual(late_full['status'], 'exported')
        self.assertIsNone(late_full['incremental_payload_bytes'])
        restored = self.restore('r-loss', late_full['packet'],
                                late_full['packet']['descriptor'])
        self.assertEqual(restored['status'], 'ready')
        self.assertEqual(bytes.fromhex(self.read_view('r-loss')['payload']), target)

    def test_failure_leaves_no_ready_and_no_partial_target(self):
        parent, target = material('fail-parent', 20), material('fail-target', 20)
        self.bind_node('s0', None, 0, parent, 10)
        self.bind_node('s1', 's0', 1, target, 11)
        inc = self.export('s1', 'incremental')['packet']
        full = self.export('s1', 'full')['packet']
        truncated = {'descriptor': inc['descriptor'], 'payload': inc['payload'][:-2]}
        self.assertEqual(self.restore('r-bad1', truncated, inc['descriptor'],
                                      self.parent_source('s0'))['status'], 'rejected')
        # valid encoding of other bytes with the same length: digest mismatch
        other = {'descriptor': full['descriptor'],
                 'payload': encode_full(material('fail-other', 20)).hex()}
        result = self.restore('r-bad2', other, full['descriptor'])
        self.assertEqual((result['status'], result['reason']), ('rejected', 'checksum_mismatch'))
        # valid encoding of a shorter image: output length mismatch
        shorter = {'descriptor': full['descriptor'],
                   'payload': encode_full(material('fail-short', 19)).hex()}
        result = self.restore('r-bad3', shorter, full['descriptor'])
        self.assertEqual((result['status'], result['reason']),
                         ('rejected', 'output_length_mismatch'))
        for rid in ('r-bad1', 'r-bad2', 'r-bad3'):
            self.assertEqual(self.read_view(rid)['status'], 'unavailable')
        with database(self.receiver_db) as con:
            self.assertEqual(rows(con, 'SELECT * FROM stream_views'), [])
            self.assertEqual(rows(con, 'SELECT * FROM restores'), [])
            self.assertEqual(rows(con, 'SELECT * FROM clones'), [])

    def test_same_identity_retry_returns_receipt_and_packet_swap_rejected(self):
        parent, target = material('swap-parent', 24), material('swap-target', 24)
        self.bind_node('s0', None, 0, parent, 10)
        self.bind_node('s1', 's0', 1, target, 11)
        inc = self.export('s1', 'incremental')['packet']
        full = self.export('s1', 'full')['packet']
        first = self.restore('r-swap', inc, inc['descriptor'], self.parent_source('s0'))
        self.assertEqual(first['status'], 'ready')
        retry = run(self.receiver_db, 'stream-restore', {
            'event_id': 'ev-r-swap-retry', 'id': 'r-swap', 'version': 1, 'packet': inc,
            'expected': inc['descriptor'], 'parent_source': self.parent_source('s0')})
        self.assertEqual(retry, first)
        # swapping the packet under the same identity is rejected
        swap = run(self.receiver_db, 'stream-restore', {
            'event_id': 'ev-r-swap-2', 'id': 'r-swap', 'version': 1, 'packet': full,
            'expected': full['descriptor'], 'parent_source': None})
        self.assertEqual((swap['status'], swap['reason']),
                         ('rejected', 'stream_identity_conflict'))
        # swapping only the trusted descriptor is also a conflict
        tampered = dict(inc['descriptor'])
        tampered['captured_at'] += 1
        swap2 = run(self.receiver_db, 'stream-restore', {
            'event_id': 'ev-r-swap-3', 'id': 'r-swap', 'version': 1, 'packet': inc,
            'expected': tampered, 'parent_source': self.parent_source('s0')})
        self.assertEqual(swap2['reason'], 'stream_identity_conflict')
        # the original materialized view is untouched
        view = self.read_view('r-swap')
        self.assertEqual(view['status'], 'ready')
        self.assertEqual(bytes.fromhex(view['payload']), target)

    def test_seed_material_round_trips_across_sizes(self):
        for size in (1, 2, 3, 5, 8, 13, 21, 32, 47, 64):
            parent = material(f'parent-{size}', size)
            shared = bytearray(parent)
            shared[size // 2] ^= 0xFF
            for tag, target in (('independent', material(f'target-{size}', size)),
                                ('shared', bytes(shared))):
                pid, sid = f'p-{size}-{tag}', f't-{size}-{tag}'
                self.bind_node(pid, None, 0, parent, 10)
                self.bind_node(sid, pid, 1, target, 11)
                for kind in ('full', 'incremental'):
                    result = self.export(sid, kind)
                    self.assertEqual(result['status'], 'exported')
                    packet = result['packet']
                    payload = bytes.fromhex(packet['payload'])
                    # reported lengths measure truly emitted payload bytes only
                    self.assertEqual(result['payload_bytes'], len(payload))
                    self.assertEqual(result['full_payload_bytes'], 1 + size)
                    self.assertEqual(result['incremental_payload_bytes'],
                                     len(encode_incremental(parent, target)))
                    self.assertEqual(packet['descriptor']['length'], size)
                    if kind == 'full':
                        self.assertEqual(payload, b'\x00' + target)
                    rid = f'r-{size}-{tag}-{kind}'
                    source = self.parent_source(pid) if kind == 'incremental' else None
                    restored = self.restore(rid, packet, packet['descriptor'], source)
                    self.assertEqual(restored['status'], 'ready')
                    view = self.read_view(rid)
                    self.assertEqual(view['status'], 'ready')
                    self.assertEqual(bytes.fromhex(view['payload']), target)

    def test_root_exports_full_only(self):
        data = material('root', 12)
        self.bind_node('s0', None, 0, data, 10)
        rejected = self.export('s0', 'incremental')
        self.assertEqual((rejected['status'], rejected['reason']),
                         ('rejected', 'root_has_no_parent'))
        full = self.export('s0', 'full')
        self.assertEqual(full['payload_bytes'], 13)
        self.assertIsNone(full['incremental_payload_bytes'])
        packet = full['packet']
        result = self.restore('r-root', packet, packet['descriptor'])
        self.assertEqual(result['status'], 'ready')
        self.assertEqual(bytes.fromhex(self.read_view('r-root')['payload']), data)

    def test_export_requires_active_snapshot_and_real_binding(self):
        missing = self.export('ghost', 'full')
        self.assertEqual((missing['status'], missing['reason']),
                         ('rejected', 'snapshot_unavailable'))
        run(self.sender_db, 'snapshot', {'event_id': 'snap-loose', 'id': 'loose', 'version': 1,
            'parent': None, 'generation': 0, 'checksum': 'not-real-bytes', 'captured_at': 5})
        unbound = self.export('loose', 'full')
        self.assertEqual((unbound['status'], unbound['reason']),
                         ('rejected', 'snapshot_unbound'))
        bad_kind = run(self.sender_db, 'stream-export', {
            'event_id': 'export-kind', 'id': 'export-kind', 'version': 1,
            'snapshot_id': 'loose', 'kind': 'delta'})
        self.assertEqual(bad_kind['reason'], 'unknown_kind')

    def test_export_does_not_release_source_controls(self):
        parent, target = material('hold-parent', 20), material('hold-target', 20)
        self.bind_node('s0', None, 0, parent, 10)
        self.bind_node('s1', 's0', 1, target, 11)
        run(self.sender_db, 'hold', {'event_id': 'hold', 'id': 'h', 'version': 1,
                                     'snapshot_id': 's0', 'active': True})
        self.export('s1', 'incremental')
        self.export('s1', 'full')
        self.export('s0', 'full')
        blocked = run(self.sender_db, 'delete', {'event_id': 'del', 'id': 'd', 'version': 1,
                                                 'snapshot_id': 's0', 'at': 100})
        self.assertEqual(blocked['status'], 'blocked')
        self.assertIn('hold:h', blocked['reasons'])
        self.assertIn('descendants', blocked['reasons'])
        with database(self.sender_db) as con:
            self.assertEqual(row(con, "SELECT state FROM snapshots WHERE id='s0'")['state'],
                             'active')
            self.assertEqual(row(con, "SELECT state FROM snapshots WHERE id='s1'")['state'],
                             'active')


if __name__ == '__main__':
    unittest.main()
