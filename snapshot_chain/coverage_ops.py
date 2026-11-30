"""Coverage contract planning, guarded apply, and trusted cost registration."""
import json

from . import coverage
from .store import decision, row, rows

SURFACE = '窗口保留方案能否实际执行 时裁定业务可执行资格'
MAX_WINDOWS = 4


def _clock(p):
    try:
        return int(p.get('at', 0))
    except (TypeError, ValueError):
        return 0


def register_cost(con, p):
    """Record a trusted integer byte cost for one existing snapshot object.

    Costs describe retained bytes only; they are not claimed to equal the size
    of the SQLite file.  An older registered value is never overwritten by a
    stale version.
    """
    if not row(con, 'SELECT id FROM snapshots WHERE id=?', (p['snapshot_id'],)):
        return {'status': 'rejected', 'reason': 'unknown_snapshot'}
    cost = p.get('cost')
    if isinstance(cost, bool) or not isinstance(cost, int) or cost < 0:
        return {'status': 'rejected', 'reason': 'invalid_cost'}
    version = p.get('version', 1)
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        return {'status': 'rejected', 'reason': 'invalid_version'}
    old = row(con, 'SELECT version,cost FROM snapshot_costs WHERE snapshot_id=?', (p['snapshot_id'],))
    if old and version <= old['version']:
        return {'status': 'rejected', 'reason': 'stale_cost_version'}
    con.execute('INSERT INTO snapshot_costs VALUES(?,?,?) ON CONFLICT(snapshot_id) DO UPDATE '
                'SET cost=excluded.cost,version=excluded.version',
                (p['snapshot_id'], cost, version))
    return {'status': 'accepted', 'snapshot_id': p['snapshot_id'], 'cost': cost}


def plan_command(con, p):
    """Register a window contract and record its non-dominated plan."""
    try:
        version, max_lag, windows = coverage.normalise_contract(p)
    except coverage.ContractError as error:
        return {'status': 'rejected', 'reason': str(error)}
    if len(windows) > MAX_WINDOWS:
        return {'status': 'rejected', 'reason': 'too_many_windows'}
    known = row(con, 'SELECT version FROM coverage_contracts WHERE id=?', (p['contract_id'],))
    if known and version <= known['version']:
        return {'status': 'rejected', 'reason': 'stale_contract'}

    at = _clock(p)
    graph = coverage.snapshot_graph(con)
    missing = set()
    protected, protections = coverage.protected_info(con, graph, at, missing)
    result = coverage.plan(graph, max_lag, windows, protected)
    if result['infeasible_windows']:
        return {'status': 'blocked', 'reason': 'infeasible_windows',
                'contract_id': p['contract_id'], 'windows': result['infeasible_windows']}
    if result['missing_costs']:
        # A cost is a trusted registered integer; never invent one and then
        # report a byte saving from it.
        return {'status': 'rejected', 'reason': 'missing_costs',
                'snapshots': result['missing_costs'], 'contract_id': p['contract_id']}

    contract = {'event_id': p['event_id'], 'contract_id': p['contract_id'], 'version': version,
                'max_lag': max_lag, 'windows': windows}
    con.execute('INSERT INTO coverage_contracts VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE '
                'SET version=excluded.version,max_lag=excluded.max_lag,windows=excluded.windows,'
                'evidence=excluded.evidence',
                (p['contract_id'], version, max_lag, json.dumps(windows, sort_keys=True),
                 json.dumps(contract, sort_keys=True)))
    plan_id = p.get('plan_id') or f'{p["contract_id"]}@{version}'
    cheapest = result['frontier'][0]
    con.execute('INSERT INTO coverage_plans VALUES(?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE '
                'SET contract_id=excluded.contract_id,contract_version=excluded.contract_version,'
                'cost=excluded.cost,lag=excluded.lag,kept=excluded.kept,coverage=excluded.coverage',
                (plan_id, p['contract_id'], version, cheapest['cost'], cheapest['lag'],
                 json.dumps(cheapest['kept']), json.dumps(cheapest['coverage'], sort_keys=True)))

    outcome = {'status': 'planned', 'plan_id': plan_id, 'contract_id': p['contract_id'],
               'contract_version': version, 'max_lag': max_lag, 'windows': windows,
               'frontier': result['frontier'], 'best_cost': result['best_cost'],
               'best_lag': result['best_lag'], 'protections': protections,
               'missing_objects': sorted(missing), 'missing_costs': result['missing_costs']}
    decision(con, p['contract_id'], SURFACE, 'planned', outcome)
    return outcome


def _protected_now(con, graph, at):
    protected, protections = coverage.protected_info(con, graph, at)
    base = set(protected)
    for snapshot_id in list(protected):
        base.update(node['id'] for node in coverage.chain_in(graph, snapshot_id))
    return base, protections


def apply_command(con, p):
    """Execute one planned retained set after re-checking every protection."""
    contract = row(con, 'SELECT * FROM coverage_contracts WHERE id=?', (p['contract_id'],))
    if not contract:
        return {'status': 'rejected', 'reason': 'unknown_contract'}
    version = contract['version']
    if 'contract_version' in p and p['contract_version'] != version:
        return {'status': 'rejected', 'reason': 'stale_contract_version'}
    old = row(con, 'SELECT version FROM coverage_applications WHERE id=?', (p['id'],))
    if old and p.get('version', 1) <= old['version']:
        return {'status': 'rejected', 'reason': 'stale_application'}

    max_lag = contract['max_lag']
    windows = json.loads(contract['windows'])
    at = _clock(p)
    graph = coverage.snapshot_graph(con)
    base, protections = _protected_now(con, graph, at)

    requested = p.get('kept')
    if requested is None:
        stored = row(con, 'SELECT kept FROM coverage_plans WHERE id=?',
                     (p.get('plan_id') or f'{p["contract_id"]}@{version}',))
        if not stored:
            return {'status': 'rejected', 'reason': 'unknown_plan'}
        requested = json.loads(stored['kept'])
    kept = set(requested)
    unavailable = sorted(s for s in kept if s not in graph or graph[s]['state'] != 'active')
    if unavailable:
        return {'status': 'rejected', 'reason': 'unknown_or_deleted_snapshot', 'snapshots': unavailable}

    required = kept | base
    gaps = sorted(s for s in required
                  if any(node['id'] not in required for node in coverage.chain_in(graph, s)))
    if gaps:
        return {'status': 'rejected', 'reason': 'incomplete_chain', 'snapshots': gaps}
    ok, seams = coverage.verify_coverage(required, graph, windows, max_lag)
    if not ok:
        return {'status': 'rejected', 'reason': 'coverage_not_satisfied'}

    # A protection that appeared after planning covers a node this plan meant
    # to release.  The plan is superseded: stop without releasing anything,
    # rather than silently keeping (and paying for) more than was selected.
    conflicts = sorted(base - kept)
    if conflicts:
        return {'status': 'rejected', 'reason': 'plan_superseded',
                'snapshots': conflicts, 'protections': protections}

    # Simulate the release, deepest descendants first.  A child already lined up
    # for release stops blocking its parent; a live child keeps the parent.
    depth = {snapshot_id: len(coverage.chain_in(graph, snapshot_id)) for snapshot_id in graph}
    candidates = sorted(set(graph) - required, key=lambda s: (-depth[s], s))
    gone, order, blocked = set(), [], []
    for snapshot_id in candidates:
        if graph[snapshot_id]['state'] != 'active':
            continue
        reasons = _release_blockers(con, graph, snapshot_id, at, gone)
        if reasons:
            blocked.append({'object': snapshot_id, 'reasons': reasons})
        else:
            gone.add(snapshot_id)
            order.append(snapshot_id)
    if blocked:
        # Stop without releasing anything: no partial release of protection.
        return {'status': 'rejected', 'reason': 'plan_superseded', 'blocked': blocked}

    evidence = {'contract_version': version, 'kept': sorted(required),
                'coverage': seams, 'blocked': blocked, 'runnable': order,
                'protections': protections}
    con.execute('INSERT INTO coverage_applications VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE '
                'SET contract_id=excluded.contract_id,contract_version=excluded.contract_version,'
                'version=excluded.version,cost=excluded.cost,lag=excluded.lag,kept=excluded.kept,'
                'coverage=excluded.coverage,status=excluded.status,evidence=excluded.evidence',
                (p['id'], p['contract_id'], version, int(p.get('version', 1)),
                 coverage.cost_of(required, graph), max(seam['lag'] for seam in seams),
                 json.dumps(sorted(required)), json.dumps(seams, sort_keys=True),
                 'prepared' if p.get('prepare_only') else 'applied',
                 json.dumps(evidence, sort_keys=True)))
    if p.get('prepare_only'):
        outcome = {'status': 'prepared', 'contract_id': p['contract_id'],
                   'contract_version': version, 'kept': sorted(required),
                   'delete_order': order, 'blocked': blocked, 'coverage': seams,
                   'protections': protections}
        decision(con, p['contract_id'], SURFACE, 'prepared', outcome)
        return outcome
    for snapshot_id in order:
        con.execute('UPDATE snapshots SET state="deleted" WHERE id=?', (snapshot_id,))
    con.execute('UPDATE coverage_applications SET status=? WHERE id=?', ('applied', p['id']))

    outcome = {'status': 'applied', 'contract_id': p['contract_id'], 'contract_version': version,
               'kept': sorted(required), 'deleted': order, 'blocked': blocked,
               'coverage': seams, 'cost': coverage.cost_of(required, graph),
               'lag': max(seam['lag'] for seam in seams)}
    decision(con, p['contract_id'], SURFACE, 'applied', outcome)
    return outcome


def _release_blockers(con, graph, snapshot_id, at, already_gone):
    """Reasons this node may not be released now.

    Only *live* descendants and *active* holds/clones count: a deleted record
    left behind must not pin an ancestor that no longer has a live dependency,
    and descendants already lined up for release no longer block their parent.
    """
    reasons = []
    for hold in rows(con, 'SELECT id FROM holds WHERE snapshot_id=? AND active=1', (snapshot_id,)):
        reasons.append('hold:' + hold['id'])
    for hold in rows(con, 'SELECT h.id,h.snapshot_id,s.state FROM holds h '
                          'JOIN snapshots s ON s.id=h.snapshot_id WHERE h.active=1 ORDER BY h.id'):
        if hold['state'] != 'active' or hold['snapshot_id'] == snapshot_id:
            continue
        if snapshot_id in {node['id'] for node in coverage.chain_in(graph, hold['snapshot_id'])}:
            reasons.append('hold:' + hold['id'])
    for policy in rows(con, 'SELECT id FROM policies WHERE snapshot_id=? AND state="active" AND retain_until>?',
                       (snapshot_id, at)):
        reasons.append('retention:' + policy['id'])
    for clone in rows(con, 'SELECT id,snapshot_id FROM clones WHERE active=1 ORDER BY id'):
        if any(node['id'] == snapshot_id for node in coverage.chain_in(graph, clone['snapshot_id'])):
            reasons.append('clone:' + clone['id'])
    live_children = [child['id'] for child in
                     rows(con, 'SELECT id,state FROM snapshots WHERE parent=? ORDER BY id', (snapshot_id,))
                     if child['state'] != 'deleted' and child['id'] not in already_gone]
    if live_children:
        reasons.append('descendants')
    return sorted(set(reasons))
