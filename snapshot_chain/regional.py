"""Cross-region disaster-recovery rehearsal planning, receipts and readiness.

A plan copies the union of both target snapshots' ancestor chains into one
destination region.  Every object is copied once from exactly one verified
source region; a source region's one-time start-up fee is paid at most once
and its channel transfers objects serially, while regions work in parallel.
The plan keeps the non-dominated (cost, ready time) allocations together with
a concrete executable assignment, so a tight-budget rehearsal can pick cheap
and slow while a deadline-bound one can pick fast and expensive.
"""
import json
from .store import row, rows, decision
from .snapshot import ancestors

ELIGIBLE_STATES = ('active', 'replicating')
MAX_TARGETS = 2
MAX_SOURCES = 3
MAX_OBJECTS = 6


# --------------------------------------------------------------------------- #
# lineage / source verification
# --------------------------------------------------------------------------- #
def _chain_union(con, targets):
    """Root-first union of every target's ancestor chain, de-duplicated."""
    ordered = []
    seen = set()
    for target in targets:
        chain, error = ancestors(con, target)
        if error:
            return None, error
        for node in reversed(chain):
            if node['id'] not in seen:
                seen.add(node['id'])
                ordered.append(node)
    return ordered, None


def _replica_matches(node, replica):
    return (replica['snapshot_id'] == node['id']
            and replica['generation'] == node['generation']
            and replica['checksum'] == node['checksum']
            and replica['captured_at'] == node['captured_at'])


def _valid_replica(replica):
    numbers = ('cost', 'duration', 'startup_cost')
    if not isinstance(replica, dict):
        return False
    if not all(isinstance(replica.get(key), int) and not isinstance(replica.get(key), bool)
               and replica[key] >= 0 for key in numbers):
        return False
    return isinstance(replica.get('duration'), int) and replica['duration'] > 0


def _field(source, *names, default=None):
    for name in names:
        if name in source:
            return source[name]
    return default


def _normalise_replicas(con, p):
    """Accept flat replicas or per-region profiles with embedded objects."""
    replicas = []
    raw = _field(p, 'source_replicas', 'replicas')
    if isinstance(raw, list):
        for item in raw:
            if not isinstance(item, dict):
                continue
            replicas.append({
                'region': _field(item, 'region', 'name', 'source'),
                'snapshot_id': _field(item, 'snapshot_id', 'object_id', 'id'),
                'generation': _field(item, 'generation', 'capture_version'),
                'checksum': _field(item, 'checksum', 'digest', 'sha', 'expected_checksum'),
                'captured_at': _field(item, 'captured_at', 'capture_at', 'captured_time'),
                'cost': _field(item, 'cost', 'cost_per_object', 'object_cost', 'unit_cost', default=0),
                'duration': _field(item, 'duration', 'transfer_time', 'time', 'seconds',
                                   'transfer_seconds'),
                'startup_cost': _field(item, 'startup_cost', 'startup', 'startup_fee',
                                       'activation_cost', default=0),
            })

    declared = _field(p, 'source_regions', 'regions')
    profiles = {}
    if isinstance(declared, list):
        for entry in declared:
            if isinstance(entry, dict):
                profiles[_field(entry, 'name', 'region', 'id')] = entry
    elif isinstance(declared, dict):
        profiles = dict(declared)

    for name, profile in profiles.items():
        if not isinstance(profile, dict):
            continue
        objects = _field(profile, 'objects', 'replicas', 'snapshots', default=[])
        for item in objects:
            if isinstance(item, str):
                item = {'snapshot_id': item}
            if not isinstance(item, dict):
                continue
            object_id = _field(item, 'snapshot_id', 'object_id', 'id')
            node = row(con, 'SELECT * FROM snapshots WHERE id=?', (object_id,))
            replicas.append({
                'region': name,
                'snapshot_id': object_id,
                'generation': _field(item, 'generation', 'capture_version',
                                     default=node['generation'] if node else None),
                'checksum': _field(item, 'checksum', 'digest', 'sha',
                                   default=node['checksum'] if node else None),
                'captured_at': _field(item, 'captured_at', 'capture_at', 'captured_time',
                                      default=node['captured_at'] if node else None),
                'cost': _field(item, 'cost', 'cost_per_object', 'object_cost', 'unit_cost',
                               default=_field(profile, 'cost', 'cost_per_object', 'object_cost', default=0)),
                'duration': _field(item, 'duration', 'transfer_time', 'time', 'seconds',
                                   default=_field(profile, 'duration', 'transfer_time', 'time', 'seconds')),
                'startup_cost': _field(item, 'startup_cost', 'startup', 'startup_fee',
                                       'activation_cost',
                                       default=_field(profile, 'startup_cost', 'startup', 'startup_fee',
                                                      'activation_cost', default=0)),
            })

    # Missing identity fields default to the durable node metadata; an explicit
    # conflicting value is still rejected by the identity check in ``plan``.
    for replica in replicas:
        if replica['cost'] is None:
            replica['cost'] = 0
        if replica['startup_cost'] is None:
            replica['startup_cost'] = 0
        if replica['snapshot_id']:
            node = row(con, 'SELECT * FROM snapshots WHERE id=?', (replica['snapshot_id'],))
            if node:
                if replica['generation'] is None:
                    replica['generation'] = node['generation']
                if replica['captured_at'] is None:
                    replica['captured_at'] = node['captured_at']

    region_names = sorted(profiles) if profiles else None
    return replicas, region_names


# --------------------------------------------------------------------------- #
# allocation search
# --------------------------------------------------------------------------- #
def _profiles(objects, regions, replicas):
    """Per object and region: the first replica that matches the node's identity."""
    profiles = {}
    for node in objects:
        profiles[node['id']] = {}
        for region in regions:
            matches = [replica for replica in replicas
                       if replica['snapshot_id'] == node['id'] and replica['region'] == region
                       and _replica_matches(node, replica)]
            profiles[node['id']][region] = matches[0] if matches else None
    return profiles


def _channel_order(nodes):
    """Root first, then by generation and id."""
    return sorted(nodes, key=lambda node: (node['generation'], node['id']))


def _schedule(objects, assignment, regions, profiles):
    """Serialise each region's channel, charge startup once, take latest finish."""
    cost = 0
    started = set()
    channels = {region: [] for region in regions}
    for node in _channel_order(objects):
        region = assignment[node['id']]
        replica = profiles[node['id']][region]
        if region not in started:
            started.add(region)
            cost += replica['startup_cost']
        channels[region].append(node['id'])
        cost += replica['cost']
    ready_at = 0
    for region in regions:
        clock = 0
        for node_id in channels[region]:
            clock += profiles[node_id][region]['duration']
        ready_at = max(ready_at, clock)
    return cost, ready_at, channels


def _enumerate(objects, regions, profiles):
    assignments = []

    def walk(index, current):
        if index == len(objects):
            assignments.append(dict(current))
            return
        node = objects[index]
        for region in regions:
            if profiles[node['id']][region] is not None:
                current[node['id']] = region
                walk(index + 1, current)
                del current[node['id']]

    walk(0, {})
    return assignments


def _all_options(objects, regions, profiles):
    options = {}
    for assignment in _enumerate(objects, regions, profiles):
        cost, ready_at, channels = _schedule(objects, assignment, regions, profiles)
        key = (cost, ready_at)
        if key not in options:
            options[key] = {'cost': cost, 'ready_at': ready_at,
                            'assignment': assignment, 'channels': channels}
    return options


def _dominates(left, right):
    return (left['cost'] <= right['cost'] and left['ready_at'] <= right['ready_at']
            and (left['cost'] < right['cost'] or left['ready_at'] < right['ready_at']))


def _frontier(options):
    values = list(options.values())
    return sorted((option for option in values
                   if not any(_dominates(other, option) for other in values if other is not option)),
                  key=lambda option: (option['cost'], option['ready_at']))


def _pick_frontier(frontier, selection):
    if selection is None:
        return frontier[0]
    if not isinstance(selection, dict):
        return None
    wanted_cost = _field(selection, 'cost', 'total_cost', 'cost_total')
    wanted_ready = _field(selection, 'ready_at', 'finish', 'finishes_at', 'makespan',
                          'ready_time', 'completion')
    for option in frontier:
        if option['cost'] == wanted_cost and option['ready_at'] == wanted_ready:
            return option
    return None


def _plan_payload(con, plan_id):
    stored = row(con, 'SELECT * FROM regional_plans WHERE id=?', (plan_id,))
    if not stored:
        return None
    for field in ('targets', 'objects', 'options', 'selected', 'evidence'):
        stored[field] = json.loads(stored[field])
    return stored


def _planned_sources(con, plan_id):
    return {(item['snapshot_id'], item['region']): item
            for item in rows(con, 'SELECT * FROM plan_sources WHERE plan_id=?', (plan_id,))}


# --------------------------------------------------------------------------- #
# commands
# --------------------------------------------------------------------------- #
def plan(con, p):
    targets = _field(p, 'targets', 'target_snapshots', 'restore_targets') or []
    if len(targets) != MAX_TARGETS or len(set(targets)) != MAX_TARGETS:
        return {'status': 'rejected', 'reason': 'two_distinct_targets_required'}
    replicas, fallback_regions = _normalise_replicas(con, p)
    regions = p.get('source_regions') or fallback_regions or sorted(
        {item['region'] for item in replicas if item.get('region')})
    if not isinstance(regions, (list, tuple)):
        regions = list(regions)
    if not 1 <= len(regions) <= MAX_SOURCES or len(set(regions)) != len(regions) \
            or any(not isinstance(region, str) or not region for region in regions):
        return {'status': 'rejected', 'reason': 'invalid_source_regions'}
    if any(replica['region'] is None or not replica['snapshot_id'] for replica in replicas):
        return {'status': 'rejected', 'reason': 'incomplete_replica'}
    if not all(_valid_replica(item) for item in replicas):
        return {'status': 'rejected', 'reason': 'invalid_source_costs'}

    existing = _plan_payload(con, p['id'])
    if existing and p['version'] <= existing['version']:
        return {'status': 'rejected', 'reason': 'stale_plan_version'}

    objects, error = _chain_union(con, targets)
    if error:
        return {'status': 'rejected', 'reason': error}
    if len(objects) > MAX_OBJECTS:
        return {'status': 'rejected', 'reason': 'too_many_objects'}
    if any(node['state'] not in ELIGIBLE_STATES for node in objects):
        return {'status': 'rejected', 'reason': 'ineligible_ancestor'}

    planned_ids = {node['id'] for node in objects}
    if any(not _valid_replica(replica) or replica.get('region') not in regions
           or replica.get('snapshot_id') not in planned_ids for replica in replicas):
        return {'status': 'rejected', 'reason': 'replica_outside_plan'}
    for node in objects:
        if any(not _replica_matches(node, replica) for replica in replicas
               if replica['snapshot_id'] == node['id']):
            return {'status': 'rejected', 'reason': 'source_replica_mismatch',
                    'snapshot_id': node['id']}
    profiles = _profiles(objects, regions, replicas)
    for node in objects:
        if not any(profiles[node['id']].values()):
            return {'status': 'rejected', 'reason': 'no_verified_source', 'snapshot_id': node['id']}

    # Stream parents before children on each channel so an in-flight copy never
    # has to wait for an ancestor that is still queued behind it.
    objects = _channel_order(objects)
    frontier = _frontier(_all_options(objects, regions, profiles))
    if not frontier:
        return {'status': 'rejected', 'reason': 'no_executable_assignment'}
    selection = p.get('selection')
    if selection is None:
        deadline = _field(p, 'deadline', 'ready_by', 'latest_ready_at')
        budget = _field(p, 'cost_budget', 'budget', 'max_cost')
        if deadline is not None:
            within = [option for option in frontier if option['ready_at'] <= deadline]
            if not within:
                return {'status': 'rejected', 'reason': 'no_option_within_deadline'}
            selected = min(within, key=lambda option: (option['cost'], option['ready_at']))
        elif budget is not None:
            within = [option for option in frontier if option['cost'] <= budget]
            if not within:
                return {'status': 'rejected', 'reason': 'no_option_within_budget'}
            selected = min(within, key=lambda option: (option['ready_at'], option['cost']))
        else:
            selected = frontier[0]
    else:
        selected = _pick_frontier(frontier, selection)
    if selected is None:
        return {'status': 'rejected', 'reason': 'selection_not_nondominated'}

    object_ids = [node['id'] for node in sorted(objects, key=lambda node: node['id'])]
    choice = {'cost': selected['cost'], 'ready_at': selected['ready_at'],
              'assignment': selected['assignment'], 'channels': selected['channels']}
    options = [{'cost': option['cost'], 'ready_at': option['ready_at'],
                'assignment': option['assignment'], 'channels': option['channels']}
               for option in frontier]
    destination = _field(p, 'destination', 'destination_region', 'dest')
    if not destination:
        return {'status': 'rejected', 'reason': 'missing_destination'}
    evidence = {'destination': destination, 'targets': sorted(targets),
                'objects': object_ids, 'options': options, 'selected': choice}
    con.execute('INSERT INTO regional_plans VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET '
                'version=excluded.version,destination=excluded.destination,targets=excluded.targets,'
                'objects=excluded.objects,options=excluded.options,selected=excluded.selected,'
                'status=excluded.status,evidence=excluded.evidence',
                (p['id'], p['version'], destination, json.dumps(sorted(targets)),
                 json.dumps(object_ids), json.dumps(options), json.dumps(choice),
                 'planned', json.dumps(evidence, sort_keys=True)))
    # Re-planning supersedes earlier receipts for this plan: they were copied
    # under an assignment that no longer exists, so the group is protected anew.
    con.execute('DELETE FROM plan_sources WHERE plan_id=?', (p['id'],))
    con.execute('DELETE FROM replicated_objects WHERE plan_id=?', (p['id'],))
    con.execute('UPDATE regional_protections SET active=0 WHERE plan_id=?', (p['id'],))
    con.execute('DELETE FROM copy_receipts WHERE plan_id=?', (p['id'],))
    for node in objects:
        con.execute('INSERT INTO regional_protections VALUES(?,?,1) '
                    'ON CONFLICT(plan_id,snapshot_id) DO UPDATE SET active=1', (p['id'], node['id']))
        replica = profiles[node['id']][choice['assignment'][node['id']]]
        con.execute('INSERT INTO plan_sources VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(plan_id,snapshot_id,region) '
                    'DO UPDATE SET generation=excluded.generation,checksum=excluded.checksum,'
                    'captured_at=excluded.captured_at,cost=excluded.cost,duration=excluded.duration,'
                    'startup_cost=excluded.startup_cost',
                    (p['id'], node['id'], replica['region'], replica['generation'], replica['checksum'],
                     replica['captured_at'], replica['cost'], replica['duration'], replica['startup_cost']))
    decision(con, p['id'], '跨地域演练费用与就绪时间是否有非支配分配 时裁定业务可执行资格', 'planned', evidence)
    return {'status': 'planned', **evidence}


def receipt(con, p):
    stored_plan = _plan_payload(con, p['plan_id'])
    if not stored_plan:
        return {'status': 'rejected', 'reason': 'unknown_plan'}
    snapshot_id = _field(p, 'snapshot_id', 'object_id')
    if snapshot_id not in stored_plan['objects']:
        return {'status': 'rejected', 'reason': 'object_not_in_plan'}
    region = _field(p, 'region', 'source_region', 'source') or stored_plan['selected']['assignment'][snapshot_id]
    if stored_plan['selected']['assignment'].get(snapshot_id) != region:
        return {'status': 'rejected', 'reason': 'region_not_assigned'}
    source = _planned_sources(con, p['plan_id']).get((snapshot_id, region))
    if not source:
        return {'status': 'rejected', 'reason': 'source_not_in_plan'}
    node = row(con, 'SELECT * FROM snapshots WHERE id=?', (snapshot_id,))
    if not node or node['state'] not in ELIGIBLE_STATES:
        return {'status': 'rejected', 'reason': 'snapshot_unavailable'}

    start_at = p.get('start_at', p.get('started_at', 0))
    end_key = 'end_at' if 'end_at' in p else 'finished_at' if 'finished_at' in p else 'completed_at'
    end_at = p.get(end_key, start_at + source['duration'])
    if start_at < 0 or end_at < start_at:
        return {'status': 'rejected', 'reason': 'invalid_receipt_window'}
    latest_end = max((item['end_at'] for item in
                      rows(con, 'SELECT end_at FROM copy_receipts WHERE plan_id=? AND region=?',
                           (p['plan_id'], region))), default=0)
    if start_at < latest_end:
        return {'status': 'rejected', 'reason': 'channel_overlap'}
    if end_at - start_at < source['duration']:
        return {'status': 'rejected', 'reason': 'insufficient_transfer_time'}

    identity_ok = (source['generation'] == node['generation']
                   and source['captured_at'] == node['captured_at'])
    checksum_ok = p.get('checksum') == node['checksum'] == source['checksum']
    outcome = 'accepted' if identity_ok and checksum_ok else 'failed'
    evidence = {'plan_id': p['plan_id'], 'snapshot_id': snapshot_id, 'region': region,
                'start_at': start_at, 'end_at': end_at,
                'expected_checksum': source['checksum'], 'received_checksum': p.get('checksum'),
                'identity_ok': identity_ok, 'duration': source['duration']}
    con.execute('INSERT INTO copy_receipts VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET '
                'plan_id=excluded.plan_id,snapshot_id=excluded.snapshot_id,region=excluded.region,'
                'start_at=excluded.start_at,end_at=excluded.end_at,checksum=excluded.checksum,'
                'status=excluded.status,evidence=excluded.evidence',
                (p['id'], p['plan_id'], snapshot_id, region, start_at, end_at,
                 p.get('checksum') or '', outcome, json.dumps(evidence, sort_keys=True)))
    if outcome == 'accepted':
        con.execute('INSERT INTO replicated_objects VALUES(?,?,?,?,?,?,?) ON CONFLICT(plan_id,snapshot_id) '
                    'DO UPDATE SET destination=excluded.destination,checksum=excluded.checksum,'
                    'captured_at=excluded.captured_at,region=excluded.region,receipt_id=excluded.receipt_id',
                    (p['plan_id'], stored_plan['destination'], snapshot_id, node['checksum'],
                     node['captured_at'], region, p['id']))
    else:
        # A failed receipt must not release the group protection or count as data.
        con.execute('DELETE FROM replicated_objects WHERE plan_id=? AND snapshot_id=?',
                    (p['plan_id'], snapshot_id))
    evidence['replicated'] = outcome == 'accepted'
    decision(con, snapshot_id, '跨地域接收回执是否兑现单个对象 时裁定业务可执行资格', outcome, evidence)
    return {'status': outcome, **evidence}


def _readiness(con, stored_plan):
    expected = _planned_sources(con, stored_plan['id'])
    copied = rows(con, 'SELECT * FROM replicated_objects WHERE plan_id=?', (stored_plan['id'],))
    present = {item['snapshot_id']: item for item in copied}
    missing = [object_id for object_id in stored_plan['objects'] if object_id not in present]
    bad = []
    for object_id, item in present.items():
        node = row(con, 'SELECT * FROM snapshots WHERE id=?', (object_id,))
        source = expected.get((object_id, item['region']))
        if (node is None or source is None or item['destination'] != stored_plan['destination']
                or item['checksum'] != node['checksum'] or node['checksum'] != source['checksum']
                or item['captured_at'] != node['captured_at'] or node['captured_at'] != source['captured_at']
                or source['generation'] != node['generation']):
            bad.append(object_id)
    return missing, sorted(bad)


def restore(con, p):
    stored_plan = _plan_payload(con, p['plan_id'])
    if not stored_plan:
        return {'status': 'rejected', 'reason': 'unknown_plan'}
    targets = stored_plan['targets']
    missing, bad = _readiness(con, stored_plan)
    chain, error = _chain_union(con, targets)
    reasons = []
    if error:
        reasons.append(error)
    if missing:
        reasons.append('missing_objects')
    if bad:
        reasons.append('destination_mismatch')
    complete = not reasons and not missing and not bad
    if complete:
        for target in targets:
            node = row(con, 'SELECT * FROM snapshots WHERE id=?', (target,))
            if not node or node['state'] not in ELIGIBLE_STATES:
                reasons.append('target_unavailable')
                complete = False
                break

    clone_base = p.get('clone_id') or stored_plan['id']
    clone_ids = {target: f'{clone_base}:{target}' for target in targets}
    evidence = {'plan_id': stored_plan['id'], 'destination': stored_plan['destination'],
                'targets': targets, 'chain': [node['id'] for node in chain] if chain else [],
                'missing': missing, 'bad': bad, 'reasons': reasons,
                'cost': stored_plan['selected']['cost'],
                'ready_at': stored_plan['selected']['ready_at'],
                'ready': complete}
    if complete:
        for object_id in stored_plan['objects']:
            con.execute('UPDATE regional_protections SET active=0 WHERE plan_id=? AND snapshot_id=?',
                        (stored_plan['id'], object_id))
        for target in targets:
            con.execute('INSERT INTO clones VALUES(?,?,1) ON CONFLICT(id) DO UPDATE SET '
                        'snapshot_id=excluded.snapshot_id,active=1', (clone_ids[target], target))
        active = []
        for target in targets:
            active.extend(rows(con, 'SELECT id,snapshot_id FROM clones WHERE id=?', (clone_ids[target],)))
        evidence.update(status_detail='all_target_ancestors_replicated',
                        clone_id=clone_base, active_clones=active, ready=True)
        status = 'ready'
    else:
        evidence['status_detail'] = 'destination_incomplete'
        evidence['ready'] = False
        status = 'incomplete'
    con.execute('INSERT INTO restores VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET '
                'snapshot_id=excluded.snapshot_id,status=excluded.status,evidence=excluded.evidence',
                (p['id'], targets[0], status, json.dumps(evidence, sort_keys=True)))
    decision(con, p['id'], '整组目标祖先是否齐备并可交接活动克隆 时裁定业务可执行资格', status, evidence)
    return {'status': status, **evidence}


def blockers(con, snapshot_id):
    """Active regional plans whose protected ancestor group covers the object.

    Protection survives partial receipts and failed receipts; it is only
    released once every target ancestor has been replicated and the active
    clone reference has been registered in the same transaction.
    """
    found = rows(con, 'SELECT DISTINCT plan_id FROM regional_protections '
                      'WHERE snapshot_id=? AND active=1', (snapshot_id,))
    return ['regional_plan:' + item['plan_id'] for item in found]
