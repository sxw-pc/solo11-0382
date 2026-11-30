from .store import row,rows,decision
from .provider import checksum,bound_bytes
from . import stream

TARGET_MIN=1
TARGET_MAX=64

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
    con.execute('INSERT INTO snapshots VALUES(?,?,?,?,?,?)',
                (p['id'],parent,p['generation'],p['checksum'],p['captured_at'],'active'))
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

_TARGET_ERRORS={'unbound':'snapshot_unbound','unavailable':'target_unavailable',
                'checksum_mismatch':'binding_checksum_mismatch'}
_PARENT_ERRORS={'unbound':'parent_unbound','unavailable':'parent_unavailable',
                'checksum_mismatch':'parent_checksum_mismatch'}

def _stream_export(con,p):
    node=row(con,'SELECT * FROM snapshots WHERE id=?',(p.get('snapshot_id'),))
    if not node or node['state']!='active': return {'status':'rejected','reason':'snapshot_unavailable'}
    kind=p.get('kind')
    if kind not in ('full','incremental'): return {'status':'rejected','reason':'unknown_kind'}
    target,error=bound_bytes(con,node['id'],node['checksum'])
    if error: return {'status':'rejected','reason':_TARGET_ERRORS[error]}
    if not TARGET_MIN<=len(target)<=TARGET_MAX: return {'status':'rejected','reason':'unsupported_length'}
    full_payload=stream.encode_full(target)
    parent_id=node['parent']
    parent_bytes=None; parent_error=None; incremental_payload=None
    if parent_id:
        parent_node=row(con,'SELECT * FROM snapshots WHERE id=?',(parent_id,))
        if not parent_node:
            parent_error='parent_missing'
        else:
            parent_bytes,error=bound_bytes(con,parent_id,parent_node['checksum'])
            if error: parent_error=_PARENT_ERRORS[error]
        if parent_bytes is not None:
            incremental_payload=stream.encode_incremental(parent_bytes,target)
    if kind=='incremental':
        if not parent_id: return {'status':'rejected','reason':'root_has_no_parent'}
        if parent_error: return {'status':'rejected','reason':parent_error}
    payload=full_payload if kind=='full' else incremental_payload
    descriptor={'kind':kind,'snapshot_id':node['id'],'captured_at':node['captured_at'],
                'length':len(target),'checksum':checksum(target),
                'parent':{'snapshot_id':parent_id,'checksum':checksum(parent_bytes)}
                          if kind=='incremental' else None}
    return {'status':'exported','kind':kind,
            'packet':{'descriptor':descriptor,'payload':payload.hex()},
            'payload_bytes':len(payload),
            'full_payload_bytes':len(full_payload),
            'incremental_payload_bytes':len(incremental_payload) if incremental_payload is not None else None}

def stream_export(con,p):
    """Export a self-contained packet from the snapshot's real binding.

    The target bytes are read from the bound provider blob and verified
    against the node digest; the incremental parent image is fixed to the
    identity and digest named by the source node's parent. Reported sizes
    measure truly emitted payload bytes only, so a smaller full image is
    reported as smaller. Export never mutates lineage, holds or delete
    permission on the source.
    """
    outcome=_stream_export(con,p)
    decision(con,p.get('snapshot_id'),'快照字节流导出是否核对真实绑定 时裁定业务可执行资格',
             outcome['status'],{k:v for k,v in outcome.items() if k!='packet'})
    return outcome
