import argparse,json
from .store import database,prior,event
from . import snapshot,hold,restore

def run(db,command,payload):
    with database(db) as con:
        old=prior(con,payload['event_id'])
        if old:
            if old[0]!=payload: raise ValueError('event identity reused with different payload')
            return old[1]
        handlers={'snapshot':snapshot.accept,'hold':hold.apply,'policy':hold.retain,
                  'delete':hold.delete,'clone':restore.clone,'restore':restore.evaluate,
                  'physical-hold':_physical_hold,'physical-read':hold.physical_read,
                  'physical-delete':hold.physical_delete}
        result=handlers[command](con,payload)
        event(con,command,payload,result)
        return result

def _physical_hold(con,payload):
    action=payload['action']
    if action=='prepare': return hold.physical_hold_prepare(con,payload)
    if action=='continue': return hold.physical_hold_continue(con,payload)
    if action=='query': return hold.physical_hold_query(con,payload)
    raise ValueError('unknown physical-hold action')

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('command',choices=['snapshot','hold','policy','delete','clone','restore','physical-hold','physical-read','physical-delete'])
    ap.add_argument('--fixture',required=True); ap.add_argument('--db',default='snapshot-chain.sqlite')
    args=ap.parse_args()
    with open(args.fixture,encoding='utf8') as fh: payload=json.load(fh)
    print(json.dumps(run(args.db,args.command,payload),ensure_ascii=False,sort_keys=True))

if __name__=='__main__':main()
