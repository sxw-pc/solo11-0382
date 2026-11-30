"""Durable snapshot lineage and decision journal."""
import json
import sqlite3
from contextlib import contextmanager

SCHEMA = """
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS snapshots(id TEXT PRIMARY KEY, parent TEXT, generation INTEGER NOT NULL,
 checksum TEXT NOT NULL, captured_at INTEGER NOT NULL, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS policies(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL, retain_until INTEGER NOT NULL,
 version INTEGER NOT NULL, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS holds(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL, active INTEGER NOT NULL,
 version INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS clones(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL, active INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS restores(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL, status TEXT NOT NULL,
 evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY, kind TEXT NOT NULL, object_id TEXT NOT NULL,
 version INTEGER NOT NULL, payload TEXT NOT NULL, result TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS decisions(id INTEGER PRIMARY KEY, object_id TEXT NOT NULL,
 surface TEXT NOT NULL, result TEXT NOT NULL, evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS delete_intents(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL,
 observed_refs INTEGER NOT NULL, status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS regional_plans(id TEXT PRIMARY KEY, version INTEGER NOT NULL,
 destination TEXT NOT NULL, targets TEXT NOT NULL, objects TEXT NOT NULL,
 options TEXT NOT NULL, selected TEXT NOT NULL, status TEXT NOT NULL, evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS plan_sources(plan_id TEXT NOT NULL, snapshot_id TEXT NOT NULL,
 region TEXT NOT NULL, generation INTEGER NOT NULL, checksum TEXT NOT NULL, captured_at INTEGER,
 cost INTEGER NOT NULL, duration INTEGER NOT NULL, startup_cost INTEGER NOT NULL,
 PRIMARY KEY(plan_id,snapshot_id,region));
CREATE TABLE IF NOT EXISTS regional_protections(plan_id TEXT NOT NULL, snapshot_id TEXT NOT NULL,
 active INTEGER NOT NULL, PRIMARY KEY(plan_id,snapshot_id));
CREATE TABLE IF NOT EXISTS copy_receipts(id TEXT PRIMARY KEY, plan_id TEXT NOT NULL,
 snapshot_id TEXT NOT NULL, region TEXT NOT NULL, start_at INTEGER NOT NULL, end_at INTEGER NOT NULL,
 checksum TEXT NOT NULL, status TEXT NOT NULL, evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS replicated_objects(plan_id TEXT NOT NULL, destination TEXT NOT NULL,
 snapshot_id TEXT NOT NULL, checksum TEXT NOT NULL, captured_at INTEGER NOT NULL,
 region TEXT NOT NULL, receipt_id TEXT NOT NULL, PRIMARY KEY(plan_id,snapshot_id));
"""

@contextmanager
def database(path):
    con=sqlite3.connect(path)
    con.row_factory=sqlite3.Row
    con.executescript(SCHEMA)
    try:
        yield con
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()

def row(con,sql,args=()):
    found=con.execute(sql,args).fetchone()
    return dict(found) if found else None

def rows(con,sql,args=()):
    return [dict(item) for item in con.execute(sql,args)]

def decision(con,object_id,surface,result,evidence):
    con.execute('INSERT INTO decisions(object_id,surface,result,evidence) VALUES(?,?,?,?)',
                (object_id,surface,result,json.dumps(evidence,sort_keys=True)))

def event(con,kind,payload,result):
    con.execute('INSERT INTO events VALUES(?,?,?,?,?,?)',
                (payload['event_id'],kind,payload['id'],payload['version'],json.dumps(payload,sort_keys=True),json.dumps(result,sort_keys=True)))

def prior(con,event_id):
    item=row(con,'SELECT payload,result FROM events WHERE id=?',(event_id,))
    return (json.loads(item['payload']),json.loads(item['result'])) if item else None
