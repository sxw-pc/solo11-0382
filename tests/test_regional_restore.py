import json
import tempfile
import unittest
from pathlib import Path

from snapshot_chain.__main__ import run
from snapshot_chain.store import database, row, rows


SLOW = {'cost': 1, 'duration': 3, 'startup_cost': 0}
FAST = {'cost': 2, 'duration': 1, 'startup_cost': 3}


class RegionalTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = str(Path(self.tmp.name) / 'regional.sqlite')
        self.counter = 0
        self.root_event()
        for name in ('a', 'b'):
            run(self.db, 'snapshot', dict(event_id=name, id=name, version=1, parent='r',
                                          generation=1, checksum='h-' + name, captured_at=11))

    def event_id(self, prefix):
        self.counter += 1
        return f'{prefix}-{self.counter}'

    def root_event(self):
        return run(self.db, 'snapshot', dict(event_id='root', id='r', version=1, parent=None,
                                             generation=0, checksum='h-r', captured_at=10))

    def replicas(self, regions=('slow', 'fast')):
        result = []
        for region in regions:
            for node in ('r', 'a', 'b'):
                profile = SLOW if region == 'slow' else FAST
                result.append(dict(region=region, snapshot_id=node, generation=0 if node == 'r' else 1,
                                   checksum='h-' + node, captured_at=10 if node == 'r' else 11,
                                   **profile))
        return result

    def make_plan(self, selection=None, event='plan', **overrides):
        payload = dict(event_id=self.event_id(event), id=event, version=1, destination='dr',
                       targets=['a', 'b'], source_replicas=self.replicas())
        if selection is not None:
            payload['selection'] = selection
        payload.update(overrides)
        return run(self.db, 'regional-plan', payload)

    def deliver(self, plan_id, object_id, region, start_at, checksum=None, duration=None):
        source = next(r for r in self.replicas() if r['region'] == region and r['snapshot_id'] == object_id)
        end_at = start_at + (source['duration'] if duration is None else duration)
        payload = dict(event_id=self.event_id('receipt'), id=self.event_id('copy'), version=1,
                       plan_id=plan_id, snapshot_id=object_id, region=region,
                       start_at=start_at, end_at=end_at, checksum=source['checksum'] if checksum is None else checksum)
        return run(self.db, 'copy-receipt', payload)

    def deliver_all(self, plan_id, order=('r', 'a', 'b'), start=0):
        outcomes = {}
        clocks = {}
        for object_id in order:
            region = self.selected(plan_id)['assignment'][object_id]
            outcomes[object_id] = self.deliver(plan_id, object_id, region, clocks.get(region, start))
            clocks[region] = outcomes[object_id]['end_at']
        return outcomes

    def selected(self, plan_id):
        with database(self.db) as con:
            return json.loads(row(con, 'SELECT selected FROM regional_plans WHERE id=?', (plan_id,))['selected'])

    def restore(self, plan_id, event='restore-job', **extra):
        payload = dict(event_id=self.event_id(event), id=event, version=1, plan_id=plan_id, **extra)
        return run(self.db, 'regional-restore', payload)


class PlanTests(RegionalTestCase):
    def test_non_dominated_frontier_shared_root_once(self):
        result = self.make_plan()
        self.assertEqual(result['status'], 'planned')
        self.assertEqual(result['objects'], ['a', 'b', 'r'])
        frontier = {(option['cost'], option['ready_at']) for option in result['options']}
        self.assertEqual(frontier, {(3, 9), (7, 6), (8, 3)})
        self.assertNotIn((9, 3), frontier)
        for option in result['options']:
            self.assertEqual(sorted(option['assignment']), ['a', 'b', 'r'])
            for channel in option['channels'].values():
                self.assertEqual(len(channel), len(set(channel)))

    def test_budget_plan_and_deadline_plan_both_available(self):
        cheap = self.make_plan(event='cheap')
        self.assertEqual((cheap['selected']['cost'], cheap['selected']['ready_at']), (3, 9))
        self.assertEqual(set(cheap['selected']['assignment'].values()), {'slow'})

        quick = self.make_plan(event='quick', selection={'cost': 7, 'ready_at': 6})
        self.assertEqual((quick['selected']['cost'], quick['selected']['ready_at']), (7, 6))
        self.assertEqual(sorted(quick['selected']['assignment'].items()), [('a', 'slow'), ('b', 'slow'), ('r', 'fast')])
        self.assertEqual(quick['selected']['channels']['fast'], ['r'])
        self.assertEqual(quick['selected']['channels']['slow'], ['a', 'b'])

        balanced = self.make_plan(event='balanced', selection={'cost': 8, 'ready_at': 3})
        self.assertEqual(balanced['selected']['channels']['fast'], ['r', 'a'])
        self.assertEqual(balanced['selected']['channels']['slow'], ['b'])

    def test_dominated_or_missing_selection_rejected(self):
        self.assertEqual(self.make_plan(event='d1', selection={'cost': 9, 'ready_at': 3})['reason'],
                         'selection_not_nondominated')
        self.assertEqual(self.make_plan(event='d2', selection={'cost': 1, 'ready_at': 1})['reason'],
                         'selection_not_nondominated')

    def test_plan_uses_verified_sources_only(self):
        bad = self.replicas()
        bad[0]['checksum'] = 'wrong'  # slow replica of r
        result = self.make_plan(event='bad-source', source_replicas=bad)
        self.assertEqual(result['reason'], 'source_replica_mismatch')
        self.assertEqual(result['snapshot_id'], 'r')

        partial = [r for r in self.replicas() if r['snapshot_id'] != 'a']
        result = self.make_plan(event='gap', source_replicas=partial)
        self.assertEqual(result['reason'], 'no_verified_source')
        self.assertEqual(result['snapshot_id'], 'a')

    def test_replica_from_other_branch_cannot_fill_gap(self):
        run(self.db, 'snapshot', dict(event_id='c', id='c', version=1, parent='r',
                                      generation=1, checksum='h-c', captured_at=11))
        forged = [r for r in self.replicas() if r['snapshot_id'] != 'b']
        forged.append(dict(region='slow', snapshot_id='b', generation=1, checksum='h-c',
                           captured_at=11, **SLOW))
        forged.append(dict(region='fast', snapshot_id='b', generation=1, checksum='h-c',
                           captured_at=11, **FAST))
        result = self.make_plan(event='cross-branch', source_replicas=forged)
        self.assertEqual(result['reason'], 'source_replica_mismatch')
        self.assertEqual(result['snapshot_id'], 'b')

    def test_plan_rejects_bad_bounds(self):
        replicas = self.replicas()
        replicas[0]['duration'] = 0
        self.assertEqual(self.make_plan(event='zero-dur', source_replicas=replicas)['reason'],
                         'invalid_source_costs')
        replicas = self.replicas()
        replicas[0]['cost'] = -1
        self.assertEqual(self.make_plan(event='neg-cost', source_replicas=replicas)['reason'],
                         'invalid_source_costs')

    def test_deadline_and_budget_shortcuts_pick_real_allocations(self):
        deadline = self.make_plan(event='deadline', deadline=6)
        self.assertEqual((deadline['selected']['cost'], deadline['selected']['ready_at']), (7, 6))
        budget = self.make_plan(event='budget', cost_budget=3)
        self.assertEqual((budget['selected']['cost'], budget['selected']['ready_at']), (3, 9))
        impossible = self.make_plan(event='too-fast', deadline=2)
        self.assertEqual(impossible['reason'], 'no_option_within_deadline')

    def test_replanning_supersedes_receipts(self):
        self.make_plan(event='p')
        self.deliver('p', 'a', 'slow', 0)
        redone = run(self.db, 'regional-plan', dict(event_id=self.event_id('replan'), id='p', version=2,
                                                    destination='dr', targets=['a', 'b'],
                                                    source_replicas=self.replicas()))
        self.assertEqual(redone['status'], 'planned')
        with database(self.db) as con:
            self.assertEqual(rows(con, 'SELECT * FROM replicated_objects WHERE plan_id="p"'), [])

    def test_plan_protects_whole_group_before_any_receipt(self):
        self.make_plan(event='protect')
        for object_id in ('r', 'a', 'b'):
            blocked = run(self.db, 'delete', dict(event_id=self.event_id('del'), id=self.event_id('intent'),
                                                  version=1, snapshot_id=object_id, at=100))
            self.assertEqual(blocked['status'], 'blocked')
            self.assertIn('regional_plan:protect', blocked['reasons'])


class ReceiptAndRestoreTests(RegionalTestCase):
    def test_partial_receipts_keep_protection_and_stay_incomplete(self):
        plan = self.make_plan(event='p')
        self.assertEqual(self.deliver('p', 'a', 'slow', 0)['status'], 'accepted')
        result = self.restore('p')
        self.assertEqual(result['status'], 'incomplete')
        self.assertEqual(result['missing'], ['b', 'r'])
        still_blocked = run(self.db, 'delete', dict(event_id='del-a', id='intent-a', version=1,
                                                    snapshot_id='a', at=100))
        self.assertEqual(still_blocked['status'], 'blocked')
        self.assertIn('regional_plan:p', still_blocked['reasons'])

    def test_bad_checksum_blocks_then_corrected_receipt_completes(self):
        self.make_plan(event='p')
        failed = self.deliver('p', 'a', 'slow', 0, checksum='wrong')
        self.assertEqual(failed['status'], 'failed')
        self.assertFalse(failed['replicated'])

        blocked = run(self.db, 'delete', dict(event_id='del-a', id='intent-a', version=1,
                                              snapshot_id='a', at=100))
        self.assertEqual(blocked['status'], 'blocked')
        self.assertIn('regional_plan:p', blocked['reasons'])

        self.deliver('p', 'r', 'slow', 3)
        self.deliver('p', 'b', 'slow', 6)
        not_ready = self.restore('p')
        self.assertEqual(not_ready['status'], 'incomplete')
        self.assertEqual(not_ready['missing'], ['a'])
        self.assertEqual(not_ready['bad'], [])

        candidate = dict(event_id='increment', id='a-increment', version=1, parent='a', generation=2,
                         checksum='h2', captured_at=12, requires_restore_ready='job')
        before = run(self.db, 'snapshot', candidate)
        self.assertEqual(before['reason'], 'restore_not_ready')

        self.deliver('p', 'a', 'slow', 9)  # corrected receipt after the earlier windows
        ready = self.restore('p', event='job', clone_id='job')
        self.assertEqual(ready['status'], 'ready')
        self.assertEqual(set(ready['chain']), {'a', 'b', 'r'})

        with database(self.db) as con:
            active = rows(con, 'SELECT * FROM clones WHERE active=1')
        self.assertEqual({item['snapshot_id'] for item in active}, {'a', 'b'})
        self.assertEqual(ready['clone_id'], 'job')
        self.assertTrue(all(item['active'] == 1 for item in active))

        candidate['event_id'] = 'increment-after'
        self.assertEqual(run(self.db, 'snapshot', candidate)['status'], 'accepted')

    def test_ready_registers_clone_without_gap(self):
        self.make_plan(event='p', selection={'cost': 7, 'ready_at': 6})
        assignment = self.selected('p')['assignment']
        self.assertEqual(assignment, {'r': 'fast', 'a': 'slow', 'b': 'slow'})
        self.assertEqual(self.deliver('p', 'r', 'fast', 0)['status'], 'accepted')
        self.assertEqual(self.deliver('p', 'a', 'slow', 0)['status'], 'accepted')
        self.assertEqual(self.deliver('p', 'b', 'slow', 3)['status'], 'accepted')
        self.assertEqual(row_clone_count(self.db), 0)
        result = self.restore('p')
        self.assertEqual(result['status'], 'ready')
        self.assertEqual(len(result['active_clones']), 2)
        self.assertEqual(result['cost'], 7)
        self.assertEqual(result['ready_at'], 6)
        # Once ready the clone reference takes over the protection.
        deletion = run(self.db, 'delete', dict(event_id='del', id='intent', version=1,
                                               snapshot_id='r', at=100))
        self.assertNotIn('regional_plan:p', deletion['reasons'])

    def test_channel_serialisation_and_transfer_time_enforced(self):
        self.make_plan(event='p')
        self.assertEqual(self.deliver('p', 'r', 'slow', 0, duration=2)['reason'],
                         'insufficient_transfer_time')
        self.assertEqual(self.deliver('p', 'r', 'slow', 0)['status'], 'accepted')
        overlap = self.deliver('p', 'a', 'slow', 2)
        self.assertEqual(overlap['reason'], 'channel_overlap')
        self.assertEqual(self.deliver('p', 'a', 'slow', 3)['status'], 'accepted')

    def test_receipt_must_match_plan_source(self):
        self.make_plan(event='p')
        wrong_region = self.deliver('p', 'a', 'fast', 0)
        self.assertEqual(wrong_region['reason'], 'region_not_assigned')
        unknown = run(self.db, 'copy-receipt', dict(event_id='u', id='u', version=1, plan_id='p',
                                                    snapshot_id='zzz', region='slow',
                                                    start_at=0, end_at=9, checksum='h-zzz'))
        self.assertEqual(unknown['reason'], 'object_not_in_plan')

    def test_database_metadata_alone_does_not_make_destination_ready(self):
        self.make_plan(event='p')
        with database(self.db) as con:
            self.assertEqual(rows(con, 'SELECT * FROM replicated_objects'), [])
        result = self.restore('p')
        self.assertEqual(result['status'], 'incomplete')
        self.assertEqual(result['missing'], ['a', 'b', 'r'])

    def test_two_targets_share_root_only_once(self):
        plan = self.make_plan(event='p', selection={'cost': 7, 'ready_at': 6})
        self.assertEqual(plan['objects'].count('r'), 1)
        self.assertEqual(len(plan['objects']), 3)
        assignment = plan['selected']['assignment']
        self.assertEqual(sum(1 for _ in assignment.values()), 3)
        outcomes = self.deliver_all('p', start=0)
        self.assertEqual({item['status'] for item in outcomes.values()}, {'accepted'})
        with database(self.db) as con:
            receipts = rows(con, 'SELECT snapshot_id FROM copy_receipts WHERE plan_id="p"')
        self.assertEqual(sorted(item['snapshot_id'] for item in receipts), ['a', 'b', 'r'])
        ready = self.restore('p')
        self.assertEqual(ready['status'], 'ready')
        self.assertEqual(set(ready['targets']), {'a', 'b'})


def row_clone_count(db):
    with database(db) as con:
        return len(rows(con, 'SELECT * FROM clones'))


if __name__ == '__main__':
    unittest.main()
