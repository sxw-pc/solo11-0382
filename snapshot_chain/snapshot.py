from .store import row,rows,decision
from .provider import Provider,checksum
from . import physical

def ancestors(con,snapshot_id):
    chain=[]; seen=set(); cursor=snapshot_id
    while cursor:
        if cursor in seen: return chain,'cycle'
        seen.add(cursor)
        node=row(con,'SELECT * FROM snapshots WHERE id=?',(cursor,))
        if not node: return chain,'missing_parent'
        chain.append(node)
        cursor=node['parent']
    return chain,None

def accept(con,p):
    current=row(con,'SELECT * FROM snapshots WHERE id=?',(p['id'],))
    if current: return {'status':'rejected','reason':'snapshot_exists'}
    if p.get('requires_restore_ready'):
        ready=row(con,'SELECT status,snapshot_id FROM restores WHERE id=?',(p['requires_restore_ready'],))
        if not ready or ready['status']!='ready' or ready['snapshot_id']!=p.get('parent'):
            return {'status':'rejected','reason':'restore_not_ready'}
    parent=p.get('parent')
    if parent:
        chain,error=ancestors(con,parent)
        if error: return {'status':'rejected','reason':error}
        if any(node['state']!='active' for node in chain):
            return {'status':'rejected','reason':'deleted_ancestor'}
        if p['generation']!=chain[0]['generation']+1:
            return {'status':'rejected','reason':'generation_gap'}
        if p['captured_at']<chain[0]['captured_at']:
            return {'status':'rejected','reason':'time_regression'}
    elif p['generation']!=0:
        return {'status':'rejected','reason':'root_generation'}
    if not p.get('checksum'): return {'status':'rejected','reason':'missing_checksum'}
    new_chain=(chain+[{'id':p['id'],'parent':parent,'generation':p['generation'],
                       'checksum':p['checksum'],'captured_at':p['captured_at'],'state':'active'}]
               if parent else
               [{'id':p['id'],'parent':None,'generation':0,
                 'checksum':p['checksum'],'captured_at':p['captured_at'],'state':'active'}])
    # A physical freeze (pending or accepted) covers future descendants along
    # the original logical ancestry. The new node may enter the tree only with
    # a currently readable data binding that no executable old delete job can
    # hit; admission never happens first with an asynchronous repair afterwards.
    covers=physical.covering_holds(con,new_chain)
    provider_plan=None
    if covers:
        hold=covers[0]
        initial=physical.initial_binding(con,p['id'])
        if not initial:
            return {'status':'rejected','reason':'no_physical_binding'}
        if initial['checksum']!=p['checksum']:
            return {'status':'rejected','reason':'checksum_mismatch'}
        provider=Provider(initial['provider_path'])
        offer=p.get('physical_binding') or {}
        if offer.get('effect_id') or offer.get('target_blob'):
            if not offer.get('effect_id') or not offer.get('target_blob'):
                return {'status':'rejected','reason':'copy_instruction_required'}
            # Probe the source before any controller write; the independent
            # copy effect itself is issued only after the snapshot row lands.
            try:
                source=provider.read(initial['blob_id'])
            except ValueError:
                return {'status':'rejected','reason':'physical_bytes_unavailable'}
            if checksum(source)!=p['checksum']:
                return {'status':'rejected','reason':'checksum_mismatch'}
        else:
            _info,reason=physical.verify_candidate(provider,initial['blob_id'],p['checksum'])
            if reason:
                return {'status':'rejected','reason':reason,
                        'report':{'snapshot_id':p['id'],'reason':reason,
                                  'pending_jobs':(_info or {}).get('pending_jobs',[])}}
        provider_plan=(provider,hold,new_chain[-1],offer)
    con.execute('INSERT INTO snapshots VALUES(?,?,?,?,?,?)',
                (p['id'],parent,p['generation'],p['checksum'],p['captured_at'],'active'))
    if provider_plan:
        provider,hold,node,offer=provider_plan
        _report,reason=physical.admit_node(con,provider,node,hold,offer)
        if reason:  # pragma: no cover - probe above makes this unreachable
            raise RuntimeError('physical admission failed after snapshot insert: '+reason)
    outcome={'status':'accepted','chain':[x['id'] for x in ancestors(con,p['id'])[0]]}
    decision(con,p['id'],'增量快照父节点可否接纳 时裁定业务可执行资格','accepted',outcome)
    return outcome

def descendants(con,snapshot_id):
    result=[]; queue=[snapshot_id]
    while queue:
        head=queue.pop(0)
        for child in rows(con,'SELECT id FROM snapshots WHERE parent=? ORDER BY id',(head,)):
            result.append(child['id']); queue.append(child['id'])
    return result

def root_of(con,snapshot_id):
    chain,error=ancestors(con,snapshot_id)
    return (chain[-1]['id'] if chain and not error else None,error)
