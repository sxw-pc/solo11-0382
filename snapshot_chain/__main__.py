import argparse,json
from .store import database,prior,event
from . import snapshot,hold,restore

def run(db,command,payload):
    with database(db) as con:
        handlers={'snapshot':snapshot.accept,'hold':hold.apply,'policy':hold.retain,
                  'delete':hold.delete,'clone':restore.clone,'restore':restore.evaluate,
                  'stream-export':snapshot.stream_export,'stream-restore':restore.stream_restore,
                  'stream-read':restore.stream_read}
        if command=='stream-read':
            return handlers[command](con,payload)
        old=prior(con,payload['event_id'])
        if old:
            if old[0]!=payload: raise ValueError('event identity reused with different payload')
            return old[1]
        result=handlers[command](con,payload)
        event(con,command,payload,result)
        return result

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('command',choices=['snapshot','hold','policy','delete','clone','restore','stream-export','stream-restore','stream-read'])
    ap.add_argument('--fixture',required=True); ap.add_argument('--db',default='snapshot-chain.sqlite')
    args=ap.parse_args()
    with open(args.fixture,encoding='utf8') as fh: payload=json.load(fh)
    print(json.dumps(run(args.db,args.command,payload),ensure_ascii=False,sort_keys=True))

if __name__=='__main__':main()
