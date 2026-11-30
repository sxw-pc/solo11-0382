"""Cross-database physical-hold orchestration.

The control plane (the connection handed in here) and every provider stay in
separate SQLite files with independent, non-rollbackable commits. This module
only sequences provider primitives and records the resulting physical
promises; it never assumes a provider effect can be undone by rolling back the
control-plane transaction.

A physical hold means: for every snapshot covered by the freeze, there is a
readable blob whose bytes match the snapshot checksum and that no still
executable (prepared) provider delete job can hit. A prepared hold is only a
pending intent; it blocks new deletion authorizations and must be seen by
snapshot admission, but it is never reported as protected until every covered
node has such a binding.
"""
import base64
from pathlib import Path

from .provider import Provider, checksum
from . import snapshot
from .store import row, rows


def covering_holds(con, chain):
    """Physical holds covering any node of an ancestor chain, deepest first."""
    by_node = {node['id']: node for node in chain}
    found = rows(con, 'SELECT * FROM physical_holds WHERE snapshot_id IN (%s)'
                     % ','.join('?' * len(by_node)), tuple(by_node))
    order = {node['id']: i for i, node in enumerate(chain)}
    return sorted(found, key=lambda h: order[h['snapshot_id']])


def physical_blockers(con, snapshot_id):
    """Active and pending physical holds both block fresh deletion grants."""
    chain, error = snapshot.ancestors(con, snapshot_id)
    if error:
        return ['physical_hold:' + error]
    return ['physical_hold:' + h['id'] for h in covering_holds(con, chain)]


def initial_binding(con, snapshot_id):
    return row(con, 'SELECT * FROM provider_bindings WHERE snapshot_id=?', (snapshot_id,))


def register_initial_binding(con, provider_path, snapshot_id, blob_id):
    """Register a candidate data identity before the snapshot row exists.

    The real bytes are read and checksummed here; this grants no protection.
    The binding is immutable once written, like bind_snapshot's.
    """
    provider = Provider(provider_path)
    payload = provider.read(blob_id)
    digest = checksum(payload)
    con.execute('''CREATE TABLE IF NOT EXISTS provider_bindings(snapshot_id TEXT PRIMARY KEY,
      provider_path TEXT NOT NULL, blob_id TEXT NOT NULL, checksum TEXT NOT NULL)''')
    value = (snapshot_id, str(Path(provider_path).resolve()), blob_id, digest)
    old = row(con, 'SELECT * FROM provider_bindings WHERE snapshot_id=?', (snapshot_id,))
    if old and tuple(old) != value:
        raise ValueError('initial snapshot binding is immutable')
    con.execute('INSERT OR IGNORE INTO provider_bindings VALUES(?,?,?,?)', value)
    return {'snapshot_id': snapshot_id, 'blob_id': blob_id, 'checksum': digest}


def protected_binding(con, snapshot_id):
    return row(con, 'SELECT * FROM physical_bindings WHERE snapshot_id=?', (snapshot_id,))


def verify_candidate(provider, blob_id, expected_checksum):
    """One fresh read proves only current readability, never future safety."""
    try:
        payload = provider.read(blob_id)
    except ValueError:
        return None, 'physical_bytes_unavailable'
    if checksum(payload) != expected_checksum:
        return None, 'checksum_mismatch'
    pending = provider.pending_for(blob_id)
    if pending:
        return {'checksum': expected_checksum, 'pending_jobs': [j['id'] for j in pending]}, \
               'old_delete_work_pending'
    return {'checksum': expected_checksum, 'pending_jobs': []}, None


def _record_history(con, hold_id, node, version, binding, effect_id, reason):
    con.execute('INSERT INTO physical_binding_history'
                '(hold_id,snapshot_id,version,provider_path,source_blob_id,blob_id,checksum,effect_id,reason)'
                ' VALUES(?,?,?,?,?,?,?,?,?)',
                (hold_id, node, version, binding['provider_path'], binding['source_blob_id'],
                 binding['blob_id'], binding['checksum'], effect_id, reason))


def admit_node(con, provider, node, hold, offer=None):
    """Admit one covered node against the real provider, idempotently.

    Returns (report, blocking_reason). Existing physical bindings are
    immutable; re-admission re-verifies the same bound blob instead of
    creating a second copy.
    """
    snapshot_id = node['id']
    expected = node['checksum']
    existing = protected_binding(con, snapshot_id)
    if existing:
        info, reason = verify_candidate(provider, existing['blob_id'], existing['checksum'])
        report = {'snapshot_id': snapshot_id, 'blob_id': existing['blob_id'],
                  'source_blob_id': existing['source_blob_id'], 'checksum': existing['checksum'],
                  'effect_id': existing['effect_id'], 'protected': reason is None}
        if reason:
            report['reason'] = reason
            if info:
                report['pending_jobs'] = info['pending_jobs']
        return report, reason

    initial = initial_binding(con, snapshot_id)
    if not initial:
        return {'snapshot_id': snapshot_id, 'reason': 'no_physical_binding',
                'protected': False}, 'no_physical_binding'
    offer = offer or {}
    source_blob = initial['blob_id']

    wants_copy = bool(offer.get('effect_id') or offer.get('target_blob'))
    if not wants_copy:
        # Waiting route: re-read the original object. If every old job has a
        # cancelled terminal receipt, the original identity itself fulfills
        # the hold; while a prepared job remains, admission can only wait.
        info, reason = verify_candidate(provider, source_blob, expected)
        report = {'snapshot_id': snapshot_id, 'blob_id': source_blob,
                  'source_blob_id': source_blob, 'checksum': expected,
                  'effect_id': None, 'protected': reason is None}
        if reason:
            report['reason'] = reason
            if info:
                report['pending_jobs'] = info['pending_jobs']
            return report, reason
        bound_blob, bound_effect, history_reason = source_blob, None, 'original_retained'
    else:
        effect_id = offer.get('effect_id')
        target = offer.get('target_blob')
        if not effect_id or not target:
            return {'snapshot_id': snapshot_id, 'reason': 'copy_instruction_required',
                    'protected': False}, 'copy_instruction_required'
        try:
            receipt = provider.copy(effect_id, source_blob, target)
        except ValueError as exc:
            if 'unavailable' in str(exc):
                return {'snapshot_id': snapshot_id, 'reason': 'physical_bytes_unavailable',
                        'protected': False}, 'physical_bytes_unavailable'
            raise
        if receipt['checksum'] != expected:
            return {'snapshot_id': snapshot_id, 'reason': 'checksum_mismatch',
                    'protected': False}, 'checksum_mismatch'
        info, reason = verify_candidate(provider, target, expected)
        if reason:
            report = {'snapshot_id': snapshot_id, 'blob_id': target, 'source_blob_id': source_blob,
                      'checksum': expected, 'effect_id': effect_id,
                      'protected': False, 'reason': reason}
            if info:
                report['pending_jobs'] = info['pending_jobs']
            return report, reason
        bound_blob, bound_effect, history_reason = target, effect_id, 'independent_copy'

    binding = {'provider_path': initial['provider_path'], 'blob_id': bound_blob,
               'source_blob_id': source_blob, 'checksum': expected,
               'effect_id': bound_effect, 'hold_id': hold['id']}
    con.execute('INSERT INTO physical_bindings VALUES(?,?,?,?,?,?,?)',
                (snapshot_id, binding['provider_path'], binding['blob_id'],
                 binding['source_blob_id'], binding['checksum'], binding['effect_id'],
                 binding['hold_id']))
    _record_history(con, hold['id'], snapshot_id, hold['version'], binding,
                    bound_effect, history_reason)
    return {'snapshot_id': snapshot_id, 'blob_id': bound_blob,
            'source_blob_id': source_blob, 'checksum': expected,
            'effect_id': bound_effect, 'protected': True}, None


def _node_set(con, hold_row):
    ids = [hold_row['snapshot_id']] + snapshot.descendants(con, hold_row['snapshot_id'])
    nodes = []
    for snap_id in ids:
        node = row(con, 'SELECT * FROM snapshots WHERE id=?', (snap_id,))
        if node:
            nodes.append(node)
    return nodes


def continue_hold(con, p):
    hold = row(con, 'SELECT * FROM physical_holds WHERE id=?', (p['id'],))
    if not hold:
        return {'status': 'rejected', 'reason': 'unknown_physical_hold'}
    if p['version'] != hold['version']:
        return {'status': 'rejected', 'reason': 'stale_hold_version'}
    if hold['state'] == 'accepted':
        return query_hold(con, p)

    copies = {item['snapshot_id']: item for item in p.get('copies', ())}
    reports, reasons = [], set()
    for node in _node_set(con, hold):
        initial = initial_binding(con, node['id'])
        if not initial:
            reports.append({'snapshot_id': node['id'], 'reason': 'no_physical_binding',
                            'protected': False})
            reasons.add('no_physical_binding')
            continue
        provider = Provider(initial['provider_path'])
        report, reason = admit_node(con, provider, node, hold, copies.get(node['id']))
        reports.append(report)
        if reason:
            reasons.add(reason)

    if reasons:
        return {'status': 'pending', 'hold_id': hold['id'], 'version': hold['version'],
                'reasons': sorted(reasons), 'nodes': reports}
    con.execute("UPDATE physical_holds SET state='accepted' WHERE id=?", (hold['id'],))
    return {'status': 'accepted', 'hold_id': hold['id'], 'version': hold['version'],
            'nodes': reports}


def query_hold(con, p):
    hold = row(con, 'SELECT * FROM physical_holds WHERE id=?', (p['id'],))
    if not hold:
        return {'status': 'rejected', 'reason': 'unknown_physical_hold'}
    reports = []
    for node in _node_set(con, hold):
        binding = protected_binding(con, node['id'])
        if not binding:
            reports.append({'snapshot_id': node['id'], 'protected': False,
                            'reason': 'not_admitted'})
            continue
        provider = Provider(binding['provider_path'])
        try:
            payload = provider.read(binding['blob_id'])
            readable = checksum(payload) == binding['checksum']
        except ValueError:
            readable = False
        pending = provider.pending_for(binding['blob_id'])
        reports.append({'snapshot_id': node['id'], 'blob_id': binding['blob_id'],
                        'source_blob_id': binding['source_blob_id'],
                        'checksum': binding['checksum'], 'effect_id': binding['effect_id'],
                        'protected': readable and not pending, 'readable': readable,
                        'pending_jobs': [j['id'] for j in pending]})
    return {'status': hold['state'], 'hold_id': hold['id'], 'version': hold['version'],
            'nodes': reports}


def read_protected(con, p):
    node = row(con, 'SELECT * FROM snapshots WHERE id=?', (p['snapshot_id'],))
    if not node:
        return {'status': 'rejected', 'reason': 'unknown_snapshot'}
    binding = protected_binding(con, p['snapshot_id'])
    if not binding:
        return {'status': 'rejected', 'reason': 'no_physical_protection'}
    provider = Provider(binding['provider_path'])
    # Reads follow the actual protection binding, never a stored certificate.
    try:
        payload = provider.read(binding['blob_id'])
    except ValueError:
        return {'status': 'rejected', 'reason': 'physical_bytes_unavailable'}
    if checksum(payload) != node['checksum'] or checksum(payload) != binding['checksum']:
        return {'status': 'rejected', 'reason': 'checksum_mismatch'}
    return {'status': 'ok', 'snapshot_id': p['snapshot_id'], 'blob_id': binding['blob_id'],
            'source_blob_id': binding['source_blob_id'], 'checksum': checksum(payload),
            'bytes': len(payload), 'payload_b64': base64.b64encode(payload).decode('ascii')}
