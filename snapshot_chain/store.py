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
CREATE TABLE IF NOT EXISTS snapshot_costs(snapshot_id TEXT PRIMARY KEY, cost INTEGER NOT NULL,
 version INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS coverage_contracts(id TEXT PRIMARY KEY, version INTEGER NOT NULL,
 max_lag INTEGER NOT NULL, windows TEXT NOT NULL, evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS coverage_plans(id TEXT PRIMARY KEY, contract_id TEXT NOT NULL,
 contract_version INTEGER NOT NULL, cost INTEGER NOT NULL, lag INTEGER NOT NULL,
 kept TEXT NOT NULL, coverage TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS coverage_applications(id TEXT PRIMARY KEY, contract_id TEXT NOT NULL,
 contract_version INTEGER NOT NULL, version INTEGER NOT NULL, cost INTEGER NOT NULL,
 lag INTEGER NOT NULL, kept TEXT NOT NULL, coverage TEXT NOT NULL, status TEXT NOT NULL,
 evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS window_restores(id TEXT PRIMARY KEY, contract_id TEXT NOT NULL,
 contract_version INTEGER NOT NULL, at INTEGER NOT NULL, status TEXT NOT NULL,
 evidence TEXT NOT NULL);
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
    object_id=payload.get('id') or payload.get('contract_id') or payload.get('snapshot_id')
    con.execute('INSERT INTO events VALUES(?,?,?,?,?,?)',
                (payload['event_id'],kind,object_id,payload.get('version',1),json.dumps(payload,sort_keys=True),json.dumps(result,sort_keys=True)))

def prior(con,event_id):
    item=row(con,'SELECT payload,result FROM events WHERE id=?',(event_id,))
    return (json.loads(item['payload']),json.loads(item['result'])) if item else None
