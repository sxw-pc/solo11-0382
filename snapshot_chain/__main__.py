import argparse,json
from .store import database,prior,event
from . import snapshot,hold,restore
from . import coverage_ops

def run(db,command,payload):
    with database(db) as con:
        old=prior(con,payload['event_id'])
        if old:
            if old[0]!=payload: raise ValueError('event identity reused with different payload')
            return old[1]
        handlers={'snapshot':snapshot.accept,'hold':hold.apply,'policy':hold.retain,
                  'delete':hold.delete,'clone':restore.clone,'restore':restore.evaluate,
                  'coverage-plan':coverage_ops.plan_command,'coverage-apply':coverage_ops.apply_command,
                  'coverage-cost':coverage_ops.register_cost,'restore-window':restore.window}
        result=handlers[command](con,payload)
        event(con,command,payload,result)
        return result

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('command',choices=['snapshot','hold','policy','delete','clone','restore','coverage-cost','coverage-plan','coverage-apply','restore-window'])
    ap.add_argument('--fixture',required=True); ap.add_argument('--db',default='snapshot-chain.sqlite')
    args=ap.parse_args()
    with open(args.fixture,encoding='utf8') as fh: payload=json.load(fh)
    print(json.dumps(run(args.db,args.command,payload),ensure_ascii=False,sort_keys=True))

if __name__=='__main__':main()
