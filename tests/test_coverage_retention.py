import tempfile
import unittest
from pathlib import Path

from snapshot_chain.__main__ import run
from snapshot_chain.store import database, row, rows

NODES = [('r', None, 0, 1), ('p', 'r', 5, 4), ('c', 'p', 12, 1),
         ('d', 'p', 23, 1), ('a', 'r', 10, 4), ('b', 'r', 24, 4),
         ('e', 'r', 19, 8)]
WINDOWS = [{'id': 'w1', 'left': 10, 'right': 20}, {'id': 'w2', 'left': 18, 'right': 25}]


class CoverageRetentionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = str(Path(self.tmp.name) / 'coverage.sqlite')
        self._build()

    def _build(self):
        generation = {}
        for snapshot_id, parent, captured_at, cost in NODES:
            generation[snapshot_id] = (generation.get(parent, 0) if parent else -1) + 1
            result = run(self.db, 'snapshot', dict(
                event_id='snap-' + snapshot_id, id=snapshot_id, version=1, parent=parent,
                generation=generation[snapshot_id], checksum='h' + snapshot_id,
                captured_at=captured_at))
            self.assertEqual(result['status'], 'accepted', result)
            result = run(self.db, 'coverage-cost', dict(
                event_id='cost-' + snapshot_id, snapshot_id=snapshot_id,
                version=1, cost=cost))
            self.assertEqual(result['status'], 'accepted', result)

    def _plan(self, event_id='plan', version=1, at=0, max_lag=10, windows=WINDOWS):
        return run(self.db, 'coverage-plan', dict(
            event_id=event_id, contract_id='c1', version=version, max_lag=max_lag,
            windows=windows, at=at))

    def _apply(self, kept, event_id, version=1, at=0, contract_version=1, **extra):
        payload = dict(event_id=event_id, id=event_id, version=version, contract_id='c1',
                       contract_version=contract_version, at=at)
        if kept is not None:
            payload['kept'] = kept
        payload.update(extra)
        return run(self.db, 'coverage-apply', payload)

    def _frontier(self, plan):
        return {(item['cost'], item['lag']): item for item in plan['frontier']}

    def _states(self):
        with database(self.db) as con:
            return {item['id']: item['state'] for item in rows(con, 'SELECT id,state FROM snapshots')}

    def _window(self, event_id='rw', at=30, contract_version=None, **extra):
        payload = dict(event_id=event_id, id=event_id, version=1, contract_id='c1', at=at)
        if contract_version is not None:
            payload['contract_version'] = contract_version
        payload.update(extra)
        return run(self.db, 'restore-window', payload)

    # ------------------------------------------------------------------
    def test_frontier_is_three_nondominated_points_with_shared_ancestor(self):
        plan = self._plan()
        self.assertEqual(plan['status'], 'planned')
        frontier = self._frontier(plan)
        self.assertEqual(sorted(frontier), [(7, 8), (9, 6), (13, 1)])

        cost7, cost9, cost13 = frontier[(7, 8)], frontier[(9, 6)], frontier[(13, 1)]
        self.assertEqual(cost7['kept'], ['c', 'd', 'p', 'r'])       # r shared, counted once
        self.assertEqual(cost9['kept'], ['e', 'r'])
        self.assertEqual(cost13['kept'], ['b', 'e', 'r'])
        self.assertEqual({s['snapshot_id'] for s in cost7['coverage']}, {'c', 'd'})
        self.assertEqual({s['snapshot_id'] for s in cost9['coverage']}, {'e'})
        self.assertEqual({s['snapshot_id'] for s in cost13['coverage']}, {'e', 'b'})
        self.assertTrue(cost7['cheapest'])
        self.assertFalse(cost7['freshest'])
        self.assertTrue(cost13['freshest'])
        self.assertEqual(plan['best_cost'], ['c', 'd', 'p', 'r'])
        self.assertEqual(plan['best_lag'], ['b', 'e', 'r'])

    def test_naive_per_window_cheapest_merge_is_dominated(self):
        plan = self._plan()
        merged = {frozenset(item['kept']) for item in plan['frontier']}
        # Cheapest single chain per window: a=[r,a] then b=[r,b] -> {r,a,b}, lag 10.
        self.assertNotIn(frozenset({'r', 'a', 'b'}), merged)
        self.assertIn((7, 8), self._frontier(plan))  # dominates cost 9 / lag 10

    # ------------------------------------------------------------------
    def test_cost7_apply_then_windows_restore_to_12_and_23(self):
        self._plan()
        applied = self._apply(['c', 'd', 'p', 'r'], 'apply-7')
        self.assertEqual(applied['status'], 'applied')
        self.assertEqual(applied['cost'], 7)
        self.assertEqual(applied['deleted'], ['a', 'b', 'e'])
        states = self._states()
        for snapshot_id in ('r', 'p', 'c', 'd'):
            self.assertEqual(states[snapshot_id], 'active')
        for snapshot_id in ('a', 'b', 'e'):
            self.assertEqual(states[snapshot_id], 'deleted')

        restored = self._window()
        self.assertEqual(restored['status'], 'ready')
        self.assertEqual({w['window']: w['snapshot_id'] for w in restored['windows']},
                         {'w1': 'c', 'w2': 'd'})
        self.assertEqual({w['window']: w['lag'] for w in restored['windows']},
                         {'w1': 8, 'w2': 2})

    def test_window_restore_ignores_stale_ready_cache(self):
        self._plan()
        self._apply(['c', 'd', 'p', 'r'], 'apply-7')
        # A stale single-point restore claims a deleted snapshot was ready.
        run(self.db, 'restore', dict(event_id='stale', id='stale', version=1,
                                     snapshot_id='a', at=15))
        restored = self._window()
        self.assertEqual({w['snapshot_id'] for w in restored['windows']}, {'c', 'd'})
        # Deleting the actual hand-off must be seen immediately, not masked by cache.
        with database(self.db) as con:
            con.execute('UPDATE snapshots SET state="deleted" WHERE id IN ("c","d")')
        blocked = self._window('rw-2')
        self.assertEqual(blocked['status'], 'blocked')
        self.assertEqual({r['window'] for r in blocked['reasons']}, {'w1', 'w2'})

    # ------------------------------------------------------------------
    def test_new_freeze_after_prepare_blocks_stale_delete_list(self):
        plan = self._plan()
        self.assertIn((9, 6), self._frontier(plan))
        # Choose the r/e plan; its release list would include p, c, d.
        prepared = self._apply(['e', 'r'], 'apply-9', prepare_only=True)
        self.assertEqual(prepared['status'], 'prepared')
        self.assertIn('p', prepared['delete_order'])
        self.assertLess(prepared['delete_order'].index('c'), prepared['delete_order'].index('p'))

        run(self.db, 'hold', dict(event_id='freeze-p', id='h-p', version=1,
                                  snapshot_id='p', active=True))
        refused = self._apply(['e', 'r'], 'apply-9-run', version=2)
        self.assertEqual(refused['status'], 'rejected')
        self.assertEqual(refused['reason'], 'plan_superseded')
        self.assertIn('p', refused['snapshots'])
        # Nothing at all was released: no partial protection drop.
        self.assertEqual(set(self._states().values()), {'active'})

    def test_freeze_after_plan_keeps_cost7_and_restores_c_and_d(self):
        self._plan()
        run(self.db, 'hold', dict(event_id='freeze-p', id='h-p', version=1,
                                  snapshot_id='p', active=True))
        applied = self._apply(['c', 'd', 'p', 'r'], 'apply-7')
        self.assertEqual(applied['status'], 'applied')   # p/c/d are already kept
        states = self._states()
        for snapshot_id in ('p', 'c', 'd'):
            self.assertEqual(states[snapshot_id], 'active')
        restored = self._window()
        self.assertEqual({w['snapshot_id'] for w in restored['windows']}, {'c', 'd'})

    # ------------------------------------------------------------------
    def test_retention_and_clone_force_shared_spine_into_plan(self):
        run(self.db, 'policy', dict(event_id='keep-e', id='pe', version=1,
                                    snapshot_id='e', retain_until=100))
        plan = self._plan('plan-policy', at=10)
        frontier = self._frontier(plan)
        self.assertNotIn((7, 8), frontier)                # e must stay in every point
        self.assertEqual(sorted(frontier), [(9, 6), (13, 1)])
        self.assertTrue(all('e' in item['kept'] for item in plan['frontier']))

    def test_active_clone_protects_its_whole_chain(self):
        run(self.db, 'clone', dict(event_id='clone-c', id='cl', version=1, snapshot_id='c'))
        plan = self._plan('plan-clone', at=0)
        self.assertTrue(all({'r', 'p', 'c'} <= set(item['kept']) for item in plan['frontier']))
        applied = self._apply(None, 'apply-clone')   # plan default keeps the clone chain
        self.assertEqual(applied['status'], 'applied')
        self.assertIn('c', applied['kept'])
        self.assertNotIn('c', applied['deleted'])

    # ------------------------------------------------------------------
    def test_children_are_released_before_parents(self):
        plan = self._plan()
        self.assertIn((9, 6), self._frontier(plan))
        applied = self._apply(['e', 'r'], 'apply-9')
        self.assertEqual(applied['status'], 'applied')
        order = applied['deleted']
        self.assertLess(order.index('c'), order.index('p'))
        self.assertLess(order.index('d'), order.index('p'))
        states = self._states()
        for snapshot_id in ('p', 'c', 'd'):
            self.assertEqual(states[snapshot_id], 'deleted')
        self.assertEqual(states['e'], 'active')

        restored = self._window()
        self.assertEqual(restored['status'], 'ready')
        self.assertEqual({w['snapshot_id'] for w in restored['windows']}, {'e'})

    def test_cost13_plan_restores_19_and_24(self):
        self._plan()
        applied = self._apply(['b', 'e', 'r'], 'apply-13')
        self.assertEqual(applied['status'], 'applied')
        self.assertEqual(applied['cost'], 13)
        restored = self._window()
        self.assertEqual({w['window']: w['snapshot_id'] for w in restored['windows']},
                         {'w1': 'e', 'w2': 'b'})
        self.assertEqual({w['window']: w['lag'] for w in restored['windows']},
                         {'w1': 1, 'w2': 1})

    # ------------------------------------------------------------------
    def test_deleted_descendant_record_does_not_pin_ancestor(self):
        self._plan()
        self._apply(['e', 'r'], 'apply-9')
        states = self._states()
        for snapshot_id in ('p', 'c', 'd'):
            self.assertEqual(states[snapshot_id], 'deleted')
        # The deleted c/d rows still exist; they must not keep the deleted p
        # alive, and a later plan must still be able to hand off at e.
        with database(self.db) as con:
            self.assertEqual(row(con, 'SELECT state FROM snapshots WHERE id="c"')['state'], 'deleted')
        plan = self._plan('plan-again', version=2, at=30)
        self.assertEqual(plan['status'], 'planned')
        # Only the shared r/e spine is still live; b and the p/c/d branch are gone.
        self.assertEqual(sorted(self._frontier(plan)), [(9, 6)])
        self.assertEqual(plan['best_cost'], ['e', 'r'])
        self.assertFalse({'p', 'c', 'd'} & {s for item in plan['frontier'] for s in item['kept']})

    def test_application_rejects_unknown_kept_snapshot(self):
        self._plan()
        refused = self._apply(['c', 'd', 'p', 'r', 'zzz'], 'apply-bad')
        self.assertEqual(refused['status'], 'rejected')
        self.assertEqual(refused['reason'], 'unknown_or_deleted_snapshot')

    def test_stale_contract_version_is_rejected(self):
        self._plan()
        refused = self._apply(['c', 'd', 'p', 'r'], 'apply-old', contract_version=0)
        self.assertEqual(refused['status'], 'rejected')
        self.assertEqual(refused['reason'], 'stale_contract_version')

    def test_infeasible_window_is_blocked(self):
        plan = self._plan('plan-bad', windows=[{'id': 'w1', 'left': 90, 'right': 99}])
        self.assertEqual(plan['status'], 'blocked')
        self.assertEqual(plan['windows'], ['w1'])

    def test_lag_bound_is_inclusive_at_the_limit(self):
        # c is at 12 in w1=[10,20], lag 8.  At max_lag 8 it is allowed (inclusive);
        # at max_lag 7 it is excluded and the cheap branch disappears.
        inclusive = self._plan('plan-inclusive', version=2, max_lag=8)
        self.assertIn((7, 8), self._frontier(inclusive))
        exclusive = self._plan('plan-exclusive', version=3, max_lag=7)
        self.assertNotIn((7, 8), self._frontier(exclusive))
        self.assertFalse(any('c' in item['kept'] for item in exclusive['frontier']))
        self.assertEqual(sorted(self._frontier(exclusive)), [(9, 6), (13, 1)])

    def test_missing_cost_rejects_plan_rather_than_defaulting(self):
        run(self.db, 'snapshot', dict(event_id='snap-z', id='z', version=1, parent='r',
                                      generation=1, checksum='hz', captured_at=13))
        plan = self._plan('plan-nocost')
        self.assertEqual(plan['status'], 'rejected')
        self.assertEqual(plan['reason'], 'missing_costs')
        self.assertIn('z', plan['snapshots'])

    def test_restore_window_rejects_stale_contract_version(self):
        self._plan()
        result = self._window(contract_version=0)
        self.assertEqual(result['status'], 'rejected')
        self.assertEqual(result['reason'], 'stale_contract_version')


if __name__ == '__main__':
    unittest.main()
