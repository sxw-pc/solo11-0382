import json
from .store import row,decision
from .snapshot import ancestors
from .hold import blockers
from .provider import Provider,checksum
from . import stream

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

STREAM_SCHEMA='''
CREATE TABLE IF NOT EXISTS stream_restores(id TEXT PRIMARY KEY, request TEXT NOT NULL,
  status TEXT NOT NULL, receipt TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS stream_views(restore_id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL,
  captured_at INTEGER NOT NULL, length INTEGER NOT NULL, checksum TEXT NOT NULL,
  kind TEXT NOT NULL, payload BLOB NOT NULL);
'''

def _canonical(value):
    return json.dumps(value,sort_keys=True)

def _plain_int(value):
    return isinstance(value,int) and not isinstance(value,bool)

def _descriptor_shape(d):
    if not isinstance(d,dict): return False
    if d.get('kind') not in ('full','incremental'): return False
    if not isinstance(d.get('snapshot_id'),str) or not d['snapshot_id']: return False
    if not _plain_int(d.get('captured_at')): return False
    if not _plain_int(d.get('length')) or not 1<=d['length']<=64: return False
    if not isinstance(d.get('checksum'),str) or len(d['checksum'])!=64: return False
    if d['kind']=='full': return d.get('parent') is None
    parent=d.get('parent')
    return (isinstance(parent,dict) and isinstance(parent.get('snapshot_id'),str)
            and bool(parent['snapshot_id']) and isinstance(parent.get('checksum'),str)
            and len(parent['checksum'])==64)

def _receive(p):
    """Decode one packet against its trusted descriptor; no sender state is read."""
    packet=p.get('packet')
    if not isinstance(packet,dict) or not isinstance(packet.get('descriptor'),dict) \
            or not isinstance(packet.get('payload'),str):
        return {'status':'rejected','reason':'malformed_packet'},None
    descriptor=packet['descriptor']
    if not _descriptor_shape(descriptor) or not _descriptor_shape(p.get('expected')):
        return {'status':'rejected','reason':'malformed_descriptor'},None
    if _canonical(descriptor)!=_canonical(p['expected']):
        return {'status':'rejected','reason':'descriptor_mismatch'},None
    try:
        payload=bytes.fromhex(packet['payload'])
    except ValueError:
        return {'status':'rejected','reason':'malformed_packet'},None
    parent_bytes=None
    if descriptor['kind']=='incremental':
        source=p.get('parent_source')
        if not isinstance(source,dict) or not isinstance(source.get('provider_path'),str) \
                or not isinstance(source.get('blob_id'),str):
            return {'status':'rejected','reason':'parent_source_missing'},None
        try:
            parent_bytes=Provider(source['provider_path']).read(source['blob_id'])
        except ValueError:
            return {'status':'rejected','reason':'parent_unavailable'},None
        if checksum(parent_bytes)!=descriptor['parent']['checksum']:
            return {'status':'rejected','reason':'parent_checksum_mismatch'},None
    try:
        decoded=stream.decode(payload,parent=parent_bytes,kind=descriptor['kind'])
    except ValueError as exc:
        return {'status':'rejected','reason':str(exc)},None
    if len(decoded)!=descriptor['length']:
        return {'status':'rejected','reason':'output_length_mismatch'},None
    if checksum(decoded)!=descriptor['checksum']:
        return {'status':'rejected','reason':'checksum_mismatch'},None
    return {'status':'ready','id':p['id'],'snapshot_id':descriptor['snapshot_id'],
            'captured_at':descriptor['captured_at'],'length':descriptor['length'],
            'checksum':descriptor['checksum'],'kind':descriptor['kind']},decoded

def stream_restore(con,p):
    """Materialize a packet on the receiver after truly decoding its bytes.

    The restore identity binds the exact packet, trusted descriptor and
    parent read entry: identical retries return the original receipt, any
    swap is rejected. Only a decoded digest match persists the view and
    marks ready; failures leave no ready record and no partial target.
    """
    con.executescript(STREAM_SCHEMA)
    request=_canonical({'packet':p.get('packet'),'expected':p.get('expected'),
                        'parent_source':p.get('parent_source')})
    old=row(con,'SELECT * FROM stream_restores WHERE id=?',(p['id'],))
    if old:
        if old['request']!=request:
            outcome={'status':'rejected','reason':'stream_identity_conflict'}
            decision(con,p['id'],'接收端字节流是否真正还原目标 时裁定业务可执行资格','rejected',outcome)
            return outcome
        return json.loads(old['receipt'])
    receipt,decoded=_receive(p)
    con.execute('INSERT INTO stream_restores VALUES(?,?,?,?)',
                (p['id'],request,receipt['status'],_canonical(receipt)))
    if receipt['status']=='ready':
        con.execute('INSERT INTO stream_views VALUES(?,?,?,?,?,?,?)',
                    (p['id'],receipt['snapshot_id'],receipt['captured_at'],receipt['length'],
                     receipt['checksum'],receipt['kind'],decoded))
    decision(con,p['id'],'接收端字节流是否真正还原目标 时裁定业务可执行资格',receipt['status'],
             {k:v for k,v in receipt.items() if k!='id'})
    return receipt

def stream_read(con,p):
    """Read back a materialized view; independent of any source-side state."""
    con.executescript(STREAM_SCHEMA)
    view=row(con,'SELECT * FROM stream_views WHERE restore_id=?',(p['id'],))
    if not view: return {'status':'unavailable','reason':'not_ready'}
    payload=bytes(view['payload'])
    if len(payload)!=view['length'] or checksum(payload)!=view['checksum']:
        return {'status':'unavailable','reason':'materialized_checksum_mismatch'}
    return {'status':'ready','id':p['id'],'snapshot_id':view['snapshot_id'],
            'captured_at':view['captured_at'],'length':view['length'],
            'checksum':view['checksum'],'kind':view['kind'],'payload':payload.hex()}
