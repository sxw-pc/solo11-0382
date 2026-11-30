from .store import row,rows,decision
from .snapshot import ancestors,descendants
from . import physical
from .provider import Provider

def apply(con,p):
    node=row(con,'SELECT * FROM snapshots WHERE id=?',(p['snapshot_id'],))
    if not node: return {'status':'rejected','reason':'unknown_snapshot'}
    old=row(con,'SELECT * FROM holds WHERE id=?',(p['id'],))
    if old and p['version']<=old['version']:
        return {'status':'rejected','reason':'stale_hold_version'}
    con.execute('INSERT INTO holds VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET snapshot_id=excluded.snapshot_id,active=excluded.active,version=excluded.version',
                (p['id'],p['snapshot_id'],int(p.get('active',True)),p['version']))
    affected=[p['snapshot_id']]+descendants(con,p['snapshot_id'])
    outcome={'status':'accepted','affected':affected,'active':bool(p.get('active',True))}
    decision(con,p['snapshot_id'],'冻结令覆盖哪些后代 时裁定业务可执行资格','accepted',outcome)
    return outcome

def retain(con,p):
    if not row(con,'SELECT id FROM snapshots WHERE id=?',(p['snapshot_id'],)):
        return {'status':'rejected','reason':'unknown_snapshot'}
    old=row(con,'SELECT version FROM policies WHERE id=?',(p['id'],))
    if old and p['version']<=old['version']: return {'status':'rejected','reason':'stale_policy'}
    con.execute('INSERT INTO policies VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET snapshot_id=excluded.snapshot_id,retain_until=excluded.retain_until,version=excluded.version,state=excluded.state',
                (p['id'],p['snapshot_id'],p['retain_until'],p['version'],'active'))
    return {'status':'accepted','retain_until':p['retain_until']}

def blockers(con,snapshot_id,at):
    chain,error=ancestors(con,snapshot_id)
    if error: return [error]
    blockers=[]
    for node in chain:
        for h in rows(con,'SELECT id FROM holds WHERE snapshot_id=? AND active=1',(node['id'],)):
            blockers.append('hold:'+h['id'])
    # Pending intents count too: old callers that only check the logical holds
    # table must not walk past a freeze that has not yet been physically admitted.
    blockers.extend(physical.physical_blockers(con,snapshot_id))
    for policy in rows(con,'SELECT id FROM policies WHERE snapshot_id=? AND state="active" AND retain_until>?',(snapshot_id,at)):
        blockers.append('retention:'+policy['id'])
    for clone in rows(con,'SELECT id,snapshot_id FROM clones WHERE active=1'):
        clone_chain,clone_error=ancestors(con,clone['snapshot_id'])
        if not clone_error and snapshot_id in {x['id'] for x in clone_chain}:
            blockers.append('clone:'+clone['id'])
    return blockers

def reference_count(con,snapshot_id):
    descendants_set=set(descendants(con,snapshot_id))
    descendants_set.add(snapshot_id)
    clones=rows(con,'SELECT snapshot_id FROM clones WHERE active=1')
    return sum(x['snapshot_id'] in descendants_set for x in clones)

def _record_delete_intent(con,p,refs,status):
    intent=row(con,'SELECT * FROM delete_intents WHERE id=?',(p['id'],))
    if intent and intent['observed_refs']!=refs:
        return ['references_changed_on_resume']
    if not intent:
        con.execute('INSERT INTO delete_intents VALUES(?,?,?,?)',(p['id'],p['snapshot_id'],refs,status))
    return []

def delete(con,p):
    node=row(con,'SELECT * FROM snapshots WHERE id=?',(p['snapshot_id'],))
    if not node: return {'status':'rejected','reason':'unknown_snapshot'}
    reasons=blockers(con,p['snapshot_id'],p['at'])
    expected=p.get('expected_hold_version')
    if expected is not None:
        latest=con.execute('SELECT COALESCE(MAX(version),0) FROM holds WHERE snapshot_id=?',(p['snapshot_id'],)).fetchone()[0]
        if latest!=expected:reasons.append('hold_version_changed')
    if descendants(con,p['snapshot_id']): reasons.append('descendants')
    refs=reference_count(con,p['snapshot_id'])
    reasons.extend(_record_delete_intent(con,p,refs,'prepared'))
    if p.get('prepare_only'):
        return {'status':'prepared','observed_refs':refs,'reasons':sorted(reasons)}
    outcome={'status':'blocked' if reasons else 'deleted','reasons':sorted(reasons)}
    if not reasons: con.execute('UPDATE snapshots SET state="deleted" WHERE id=?',(p['snapshot_id'],))
    con.execute('UPDATE delete_intents SET status=? WHERE id=?',(outcome['status'],p['id']))
    decision(con,p['snapshot_id'],'过期政策是否释放删除资格 时裁定业务可执行资格',outcome['status'],outcome)
    return outcome

def physical_hold_prepare(con,p):
    """Register the freeze as a pending intent; never claim protection here."""
    node=row(con,'SELECT * FROM snapshots WHERE id=?',(p['snapshot_id'],))
    if not node: return {'status':'rejected','reason':'unknown_snapshot'}
    old=row(con,'SELECT * FROM physical_holds WHERE id=?',(p['id'],))
    if old and p['version']<=old['version']:
        return {'status':'rejected','reason':'stale_hold_version'}
    if old:
        con.execute('UPDATE physical_holds SET snapshot_id=?,version=?,state=? WHERE id=?',
                    (p['snapshot_id'],p['version'],'pending',p['id']))
    else:
        con.execute('INSERT INTO physical_holds VALUES(?,?,?,?)',
                    (p['id'],p['snapshot_id'],p['version'],'pending'))
    covered=[p['snapshot_id']]+descendants(con,p['snapshot_id'])
    outcome={'status':'pending','hold_id':p['id'],'version':p['version'],
             'covered':covered,'reason':'physical_admission_required'}
    decision(con,p['snapshot_id'],'物理冻结令登记为待接纳意图 时裁定业务可执行资格','pending',outcome)
    return outcome

def physical_hold_continue(con,p):
    outcome=physical.continue_hold(con,p)
    decision(con,p['id'],'物理冻结承诺接纳 时裁定业务可执行资格',outcome['status'],outcome)
    return outcome

def physical_hold_query(con,p):
    return physical.query_hold(con,p)

def physical_read(con,p):
    outcome=physical.read_protected(con,p)
    if outcome['status']=='ok':
        decision(con,p['snapshot_id'],'物理读取跟随保护绑定 时裁定业务可执行资格','ok',
                 {k:v for k,v in outcome.items() if k!='payload_b64'})
    return outcome

def physical_delete(con,p):
    """Gated physical deletion authorization.

    Every physical deletion grant passes the same control-plane freeze,
    policy and reference checks as a logical delete; the provider only ever
    executes the fixed-blob job handed to it here and never reads the holds
    table itself.
    """
    node=row(con,'SELECT * FROM snapshots WHERE id=?',(p['snapshot_id'],))
    if not node: return {'status':'rejected','reason':'unknown_snapshot'}
    reasons=blockers(con,p['snapshot_id'],p['at'])
    if descendants(con,p['snapshot_id']): reasons.append('descendants')
    refs=reference_count(con,p['snapshot_id'])
    reasons.extend(_record_delete_intent(con,p,refs,'prepared'))
    if p.get('prepare_only'):
        return {'status':'prepared','observed_refs':refs,'reasons':sorted(reasons)}
    if reasons:
        outcome={'status':'blocked','reasons':sorted(reasons)}
        con.execute('UPDATE delete_intents SET status=? WHERE id=?',('blocked',p['id']))
        decision(con,p['snapshot_id'],'物理删除授权门禁 时裁定业务可执行资格','blocked',outcome)
        return outcome
    binding=physical.protected_binding(con,p['snapshot_id']) or physical.initial_binding(con,p['snapshot_id'])
    if not binding:
        outcome={'status':'rejected','reason':'no_physical_binding'}
        decision(con,p['snapshot_id'],'物理删除授权门禁 时裁定业务可执行资格','rejected',outcome)
        return outcome
    # An independent provider transaction: a later controller rollback cannot
    # revoke this prepared job, so it only happens after all gates passed.
    receipt=Provider(binding['provider_path']).prepare_delete(p['job_id'],binding['blob_id'])
    con.execute('UPDATE snapshots SET state="deleted" WHERE id=?',(p['snapshot_id'],))
    con.execute('UPDATE delete_intents SET status=? WHERE id=?',('deleted',p['id']))
    outcome={'status':'deleted','job':receipt,'blob_id':binding['blob_id']}
    decision(con,p['snapshot_id'],'物理删除授权门禁 时裁定业务可执行资格','deleted',outcome)
    return outcome
