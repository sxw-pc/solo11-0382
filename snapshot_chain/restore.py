import json
from .store import row,decision
from .snapshot import ancestors
from .hold import blockers
from . import coverage

def clone(con,p):
    node=row(con,'SELECT * FROM snapshots WHERE id=?',(p['snapshot_id'],))
    if not node or node['state']!='active': return {'status':'rejected','reason':'snapshot_unavailable'}
    con.execute('INSERT INTO clones VALUES(?,?,1) ON CONFLICT(id) DO UPDATE SET snapshot_id=excluded.snapshot_id,active=1',
                (p['id'],p['snapshot_id']))
    return {'status':'accepted','snapshot_id':p['snapshot_id']}

def evaluate(con,p):
    chain,error=ancestors(con,p['snapshot_id'])
    reasons=[]
    if error: reasons.append(error)
    if any(x['state']!='active' for x in chain): reasons.append('deleted_ancestor')
    if chain and p.get('at',chain[0]['captured_at'])<chain[0]['captured_at']:
        reasons.append('restore_before_capture')
    if p.get('expected_checksum') and chain and p['expected_checksum']!=chain[0]['checksum']:
        reasons.append('checksum_mismatch')
    if p.get('expected_capture_at') is not None and chain and p['expected_capture_at']!=chain[0]['captured_at']:
        reasons.append('capture_time_mismatch')
    status='ready' if not reasons else 'blocked'
    evidence={'chain':[x['id'] for x in chain],'reasons':reasons,'hold_blockers':blockers(con,p['snapshot_id'],p.get('at',0)) if not error else []}
    con.execute('INSERT INTO restores VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET snapshot_id=excluded.snapshot_id,status=excluded.status,evidence=excluded.evidence',
                (p['id'],p['snapshot_id'],status,json.dumps(evidence,sort_keys=True)))
    decision(con,p['snapshot_id'],'祖先缺口是否阻断恢复 时裁定业务可执行资格',status,evidence)
    return {'status':status,**evidence}

def window(con,p):
    """Resolve every window in a contract from the live retained set.

    Nothing is read from the previous ``ready`` cache or from a stored plan:
    each hand-off is picked from snapshots that currently exist and are active,
    and its ancestor chain, capture time and checksum are re-checked now.
    """
    contract=row(con,'SELECT * FROM coverage_contracts WHERE id=?',(p['contract_id'],))
    if not contract: return {'status':'rejected','reason':'unknown_contract'}
    if 'contract_version' in p and p['contract_version']!=contract['version']:
        return {'status':'rejected','reason':'stale_contract_version'}
    at=p.get('at')
    if at is not None and at<0: return {'status':'rejected','reason':'invalid_at'}
    windows=json.loads(contract['windows']); max_lag=contract['max_lag']
    graph=coverage.snapshot_graph(con)
    results=[]; reasons=[]
    for window in windows:
        chosen=None; window_reasons=[]
        for snapshot_id in sorted(graph,key=lambda s:(-graph[s]['captured_at'],s)):
            if graph[snapshot_id]['state']!='active': continue
            captured_at=graph[snapshot_id]['captured_at']
            if not (window['left']<=captured_at<=window['right']): continue
            lag=window['right']-captured_at
            if lag>max_lag:
                window_reasons.append('lag_exceeded'); continue
            chain=coverage.chain_in(graph,snapshot_id)
            if (not chain or chain[-1].get('parent') is not None
                    or any(node['state']!='active' for node in chain)):
                window_reasons.append('deleted_ancestor'); continue
            if p.get('expected_checksum') and p['expected_checksum']!=chain[0]['checksum']:
                window_reasons.append('checksum_mismatch'); continue
            if p.get('expected_capture_at') is not None and p['expected_capture_at']!=captured_at:
                window_reasons.append('capture_time_mismatch'); continue
            if at is not None and at<chain[0]['captured_at']:
                window_reasons.append('restore_before_capture'); continue
            chosen={'window':window['id'],'snapshot_id':snapshot_id,'lag':lag,
                    'chain':[{'id':node['id'],'captured_at':node['captured_at'],'checksum':node['checksum']}
                             for node in chain]}
            break
        if chosen:
            results.append(chosen)
        else:
            reasons.append({'window':window['id'],'reasons':sorted(set(window_reasons)) or ['no_retained_point']})
    status='ready' if not reasons else 'blocked'
    evidence={'contract_id':p['contract_id'],'contract_version':contract['version'],
              'windows':results,'reasons':reasons}
    con.execute('INSERT INTO window_restores VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE '
                'SET contract_id=excluded.contract_id,contract_version=excluded.contract_version,'
                'at=excluded.at,status=excluded.status,evidence=excluded.evidence',
                (p['id'],p['contract_id'],contract['version'],at if at is not None else -1,
                 status,json.dumps(evidence,sort_keys=True)))
    decision(con,p['contract_id'],'窗口恢复是否可从实际存活集合重新核链 时裁定业务可执行资格',status,evidence)
    return {'status':status,**evidence}
