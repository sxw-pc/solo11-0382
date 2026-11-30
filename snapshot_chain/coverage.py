"""Cross-window retention coverage.

A window contract describes closed intervals ``[left, right]`` over capture times
and one allowed maximum restore lag.  A kept hand-off point ``x`` serves a
window only when its *full* ancestor chain is still recoverable: every node on
the path terminating at ``x`` costs its registered byte cost, and a node shared
by several hand-off points is counted once.  Windows are satisfied jointly, so
picking the cheapest chain per window and merging afterwards is not enough: a
slightly dearer shared spine can dominate two cheap disjoint branches.

``plan`` enumerates the retained set for every combination of one hand-off per
window (kept plus full dependency closure) and reduces the results to the
non-dominated ``(cost, max lag)`` pairs.  Three rules are hard and never traded
away: a complete ancestor chain, the lag bound, and the protected set (frozen
nodes with live descendants, active retention policies and active clones with
their ancestors).
"""
import itertools
import json

from .store import row, rows
from .snapshot import descendants


class ContractError(ValueError):
    pass


def _object_id(value):
    return value if isinstance(value, str) else json.dumps(value, sort_keys=True)


def normalise_contract(p):
    """Return ``(version, max_lag, windows)`` or raise :class:`ContractError`."""
    if p.get('version') is None:
        raise ContractError('missing_contract_version')
    try:
        max_lag = int(p['max_lag'])
    except (KeyError, TypeError, ValueError):
        raise ContractError('invalid_max_lag') from None
    if max_lag < 0:
        raise ContractError('invalid_max_lag')
    raw = p.get('windows')
    if not isinstance(raw, list) or not raw:
        raise ContractError('invalid_windows')
    windows = []
    for index, window in enumerate(raw):
        if not isinstance(window, dict):
            raise ContractError(f'invalid_window:{index}')
        try:
            left = int(window['left'])
            right = int(window['right'])
        except (KeyError, TypeError, ValueError):
            raise ContractError(f'invalid_window:{index}') from None
        if left > right:
            raise ContractError(f'invalid_window:{index}')
        window_id = window.get('id')
        windows.append({'id': _object_id(window_id) if window_id is not None else f'w{index}',
                        'left': left, 'right': right})
    return int(p['version']), max_lag, windows


# ---------------------------------------------------------------------------
# Registry reads
# ---------------------------------------------------------------------------

def registered_cost(con, snapshot_id):
    """Trusted registered byte cost of a snapshot object, or ``None``."""
    entry = row(con, 'SELECT cost FROM snapshot_costs WHERE snapshot_id=?', (snapshot_id,))
    if not entry:
        return None
    cost = entry['cost']
    if isinstance(cost, bool) or not isinstance(cost, int) or cost < 0:
        return None
    return cost


def snapshot_graph(con):
    """All registered snapshots keyed by id, with their registered cost."""
    graph = {}
    for node in rows(con, 'SELECT * FROM snapshots ORDER BY id'):
        graph[node['id']] = {**node, 'cost': registered_cost(con, node['id'])}
    return graph


def chain_in(graph, snapshot_id):
    """Follow parent links strictly inside ``graph``; stop at a gap or cycle."""
    chain, seen = [], set()
    cursor = snapshot_id
    while cursor:
        if cursor in seen:
            break
        node = graph.get(cursor)
        if node is None:
            break
        seen.add(cursor)
        chain.append(node)
        cursor = node['parent']
    return chain


def complete_chains(graph, snapshot_id):
    """The complete active hand-off chain terminating at ``snapshot_id``.

    Returns an empty list unless the full lineage reaches a registered root and
    every node on it is still live; a missing or released ancestor means the
    snapshot is not a recoverable hand-off point.
    """
    chain = chain_in(graph, snapshot_id)
    if not chain or chain[-1].get('parent') is not None:
        return []
    if any(node['state'] != 'active' for node in chain):
        return []
    return [chain]


def node_cost(node):
    """Registered integer cost, or a one-unit default for an untrusted object."""
    cost = node.get('cost')
    return cost if isinstance(cost, int) and not isinstance(cost, bool) and cost >= 0 else 1


def cost_of(kept, graph):
    return sum(node_cost(graph[nid]) for nid in kept)


def protected_info(con, graph, at, missing=None):
    """Frozen nodes with live descendants, unexpired retention and live clone paths."""
    protected, reasons = set(), []
    for hold in rows(con, 'SELECT DISTINCT snapshot_id FROM holds WHERE active=1 ORDER BY snapshot_id'):
        source = hold['snapshot_id']
        if source not in graph:
            if missing is not None:
                missing.add(f'hold:{source}')
            continue
        affected = [source] + descendants(con, source)
        live = [x for x in affected if x in graph and graph[x]['state'] == 'active']
        if not live:
            # A deleted descendant does not keep its already-released ancestors.
            continue
        for snapshot_id in live:
            protected.add(snapshot_id)
            reasons.append({'object': snapshot_id, 'reason': f'hold:{source}'})
    for policy in rows(con, 'SELECT * FROM policies WHERE state="active" ORDER BY id'):
        if policy['snapshot_id'] not in graph:
            if missing is not None:
                missing.add(f'retention:{policy["id"]}')
            continue
        if policy['retain_until'] <= at or graph[policy['snapshot_id']]['state'] != 'active':
            continue
        protected.add(policy['snapshot_id'])
        reasons.append({'object': policy['snapshot_id'], 'reason': f'retention:{policy["id"]}'})
    for clone in rows(con, 'SELECT * FROM clones WHERE active=1 ORDER BY id'):
        chain = chain_in(graph, clone['snapshot_id'])
        if (not chain or chain[-1].get('parent') is not None
                or any(n['state'] != 'active' for n in chain)):
            if clone['snapshot_id'] not in graph and missing is not None:
                missing.add(f'clone:{clone["id"]}')
            continue
        for node in chain:
            protected.add(node['id'])
            reasons.append({'object': node['id'], 'reason': f'clone:{clone["id"]}'})
    return protected, reasons


# ---------------------------------------------------------------------------
# Pure planner
# ---------------------------------------------------------------------------

def _covers(captured_at, window, max_lag):
    return window['left'] <= captured_at <= window['right'] and window['right'] - captured_at <= max_lag


def plan(graph, max_lag, windows, protected):
    """Non-dominated retained sets for ``windows``.

    ``graph`` maps snapshot id -> ``{parent, captured_at, state, cost}``.
    ``protected`` is the set of node ids whose ancestry a complete retained set
    must include.  Returns ``{'frontier', 'best_cost', 'best_lag',
    'infeasible_windows', 'missing_costs', 'object_count'}``.
    """
    ids = sorted(graph)
    candidates = {}
    for snapshot_id in ids:
        options = complete_chains(graph, snapshot_id)
        if options:
            candidates[snapshot_id] = options

    base = set(protected)
    for snapshot_id in list(protected):
        base.update(node['id'] for node in chain_in(graph, snapshot_id))

    per_window = []
    for window in windows:
        options = []
        for snapshot_id in ids:
            if snapshot_id not in candidates:
                continue
            captured_at = graph[snapshot_id]['captured_at']
            if not _covers(captured_at, window, max_lag):
                continue
            for chain in candidates[snapshot_id]:
                options.append((snapshot_id, tuple(node['id'] for node in chain)))
        per_window.append(options)

    infeasible = [window['id'] for window, options in zip(windows, per_window) if not options]
    best = {}
    if not infeasible:
        for combo in itertools.product(*per_window):
            kept = set(base)
            for _, chain in combo:
                kept.update(chain)
            key = frozenset(kept)
            lag = max(window['right'] - graph[snapshot_id]['captured_at']
                      for window, (snapshot_id, _) in zip(windows, combo))
            seams = [{'window': window['id'], 'snapshot_id': snapshot_id,
                      'lag': window['right'] - graph[snapshot_id]['captured_at'],
                      'chain': list(chain)}
                     for window, (snapshot_id, chain) in zip(windows, combo)]
            entry = best.get(key)
            if entry is None or lag < entry['lag']:
                best[key] = {'cost': cost_of(key, graph), 'lag': lag, 'kept': key, 'coverage': seams}

    frontier = []
    for key, entry in best.items():
        if any(_dominates(other, entry) for other in best.values() if other['kept'] is not key):
            continue
        frontier.append({'cost': entry['cost'], 'lag': entry['lag'], 'kept': sorted(key),
                         'coverage': entry['coverage'],
                         'effects': sorted(set(ids) - key)})
    frontier.sort(key=lambda item: (item['cost'], item['lag'], item['kept']))

    cheapest = min((item['cost'] for item in frontier), default=None)
    freshest = min((item['lag'] for item in frontier), default=None)
    for item in frontier:
        item['cheapest'] = item['cost'] == cheapest
        item['freshest'] = item['lag'] == freshest

    keep_all = sorted(ids)
    active_missing = sorted(s for s in ids if graph[s].get('cost') is None and graph[s]['state'] == 'active')
    return {'frontier': frontier,
            'best_cost': frontier[0]['kept'] if frontier else keep_all,
            'best_lag': next((item['kept'] for item in frontier if item['freshest']), None),
            'infeasible_windows': infeasible,
            'missing_costs': active_missing,
            'object_count': len(ids)}


def _dominates(a, b):
    return (a['cost'] <= b['cost'] and a['lag'] <= b['lag']
            and (a['cost'] < b['cost'] or a['lag'] < b['lag']))


def verify_coverage(kept_ids, graph, windows, max_lag):
    """Re-walk each window's hand-off from a supplied kept set.

    Returns ``(ok, seams)``; every seam records the hand-off snapshot, the lag
    and the complete ancestor chain, all resolved from the live graph rather
    than from a previously cached readiness result.
    """
    kept = set(kept_ids)
    seams = []
    for window in windows:
        served = None
        for snapshot_id in sorted(kept, key=lambda s: (-graph[s]['captured_at'], s)):
            captured_at = graph[snapshot_id]['captured_at']
            if not _covers(captured_at, window, max_lag):
                continue
            chain = chain_in(graph, snapshot_id)
            if (not chain or chain[-1].get('parent') is not None
                    or any(node['state'] != 'active' for node in chain)
                    or any(node['id'] not in kept for node in chain)):
                continue
            served = {'window': window['id'], 'snapshot_id': snapshot_id,
                      'lag': window['right'] - captured_at,
                      'chain': [node['id'] for node in chain]}
            break
        if served is None:
            return False, seams
        seams.append(served)
    return True, seams
