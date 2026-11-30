"""Independent physical snapshot primitives, without hold orchestration.

The provider has its own SQLite file and commits each operation independently.
A cancellation request is advisory; only a worker terminal receipt determines
whether a prepared deletion ran. Blob identifiers are never reused.
"""
import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path


def checksum(payload):
    return hashlib.sha256(payload).hexdigest()


class Provider:
    def __init__(self, path):
        self.path = str(Path(path).resolve())
        with self.connection() as con:
            con.executescript('''
            CREATE TABLE IF NOT EXISTS blobs(id TEXT PRIMARY KEY, payload BLOB NOT NULL,
              checksum TEXT NOT NULL, state TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS delete_jobs(id TEXT PRIMARY KEY, blob_id TEXT NOT NULL,
              cancel_requested INTEGER NOT NULL, state TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS provider_effects(id TEXT PRIMARY KEY, kind TEXT NOT NULL,
              request TEXT NOT NULL, result TEXT NOT NULL);
            ''')

    @contextmanager
    def connection(self):
        con = sqlite3.connect(self.path)
        con.row_factory = sqlite3.Row
        try:
            yield con
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

    def put(self, blob_id, payload):
        if not blob_id or not isinstance(payload, bytes):
            raise ValueError('invalid blob')
        with self.connection() as con:
            old = con.execute('SELECT * FROM blobs WHERE id=?', (blob_id,)).fetchone()
            if old:
                if old['state'] != 'live' or bytes(old['payload']) != payload:
                    raise ValueError('blob identity cannot be changed or reused')
            else:
                con.execute('INSERT INTO blobs VALUES(?,?,?,?)', (blob_id, payload, checksum(payload), 'live'))
        return {'blob_id': blob_id, 'checksum': checksum(payload), 'bytes': len(payload)}

    def read(self, blob_id):
        with self.connection() as con:
            found = con.execute('SELECT * FROM blobs WHERE id=?', (blob_id,)).fetchone()
            if not found or found['state'] != 'live':
                raise ValueError('physical blob unavailable')
            payload = bytes(found['payload'])
            if checksum(payload) != found['checksum']:
                raise ValueError('physical checksum mismatch')
            return payload

    def copy(self, effect_id, source_blob, target_blob):
        request = json.dumps([source_blob, target_blob])
        with self.connection() as con:
            con.execute('BEGIN IMMEDIATE')
            old = con.execute('SELECT * FROM provider_effects WHERE id=?', (effect_id,)).fetchone()
            if old:
                if old['kind'] != 'copy' or old['request'] != request:
                    raise ValueError('effect identity reused')
                return json.loads(old['result'])
            source = con.execute('SELECT * FROM blobs WHERE id=?', (source_blob,)).fetchone()
            if not source or source['state'] != 'live':
                raise ValueError('copy source unavailable')
            payload = bytes(source['payload'])
            if checksum(payload) != source['checksum']:
                raise ValueError('copy source checksum mismatch')
            if con.execute('SELECT 1 FROM blobs WHERE id=?', (target_blob,)).fetchone():
                raise ValueError('copy needs a fresh target identity')
            con.execute('INSERT INTO blobs VALUES(?,?,?,?)', (target_blob, payload, checksum(payload), 'live'))
            result = {'effect_id': effect_id, 'source_blob': source_blob,
                      'blob_id': target_blob, 'checksum': checksum(payload), 'bytes': len(payload)}
            con.execute('INSERT INTO provider_effects VALUES(?,?,?,?)',
                        (effect_id, 'copy', request, json.dumps(result, sort_keys=True)))
            return result

    def prepare_delete(self, job_id, blob_id):
        with self.connection() as con:
            old = con.execute('SELECT * FROM delete_jobs WHERE id=?', (job_id,)).fetchone()
            if old:
                if old['blob_id'] != blob_id:
                    raise ValueError('delete job identity changed')
            else:
                if not con.execute('SELECT 1 FROM blobs WHERE id=?', (blob_id,)).fetchone():
                    raise ValueError('unknown physical blob')
                con.execute('INSERT INTO delete_jobs VALUES(?,?,0,?)', (job_id, blob_id, 'prepared'))
        return self.query(job_id)

    def request_cancel(self, job_id):
        with self.connection() as con:
            old = con.execute('SELECT * FROM delete_jobs WHERE id=?', (job_id,)).fetchone()
            if not old:
                raise ValueError('unknown delete job')
            if old['state'] == 'prepared':
                con.execute('UPDATE delete_jobs SET cancel_requested=1 WHERE id=?', (job_id,))
        return self.query(job_id)

    def worker(self, job_id, terminal):
        if terminal not in ('applied', 'cancelled'):
            raise ValueError('worker terminal must be applied or cancelled')
        with self.connection() as con:
            con.execute('BEGIN IMMEDIATE')
            old = con.execute('SELECT * FROM delete_jobs WHERE id=?', (job_id,)).fetchone()
            if not old:
                raise ValueError('unknown delete job')
            if old['state'] != 'prepared':
                return dict(old)
            if terminal == 'cancelled' and not old['cancel_requested']:
                raise ValueError('no cancellation request')
            if terminal == 'applied':
                # A worker may already have committed to execution when an
                # advisory cancellation request reaches the provider.
                con.execute("UPDATE blobs SET state='deleted',payload=X'' WHERE id=?", (old['blob_id'],))
            con.execute('UPDATE delete_jobs SET state=? WHERE id=?', (terminal, job_id))
            return {'id': job_id, 'blob_id': old['blob_id'],
                    'cancel_requested': old['cancel_requested'], 'state': terminal}

    def query(self, job_id):
        with self.connection() as con:
            old = con.execute('SELECT * FROM delete_jobs WHERE id=?', (job_id,)).fetchone()
            if not old:
                raise ValueError('unknown delete job')
            return dict(old)

    def pending_for(self, blob_id):
        with self.connection() as con:
            return [dict(x) for x in con.execute(
                "SELECT * FROM delete_jobs WHERE blob_id=? AND state='prepared' ORDER BY id", (blob_id,))]


BINDINGS_SCHEMA = '''CREATE TABLE IF NOT EXISTS provider_bindings(snapshot_id TEXT PRIMARY KEY,
  provider_path TEXT NOT NULL, blob_id TEXT NOT NULL, checksum TEXT NOT NULL)'''


def bound_bytes(con, snapshot_id, expected_checksum):
    """Read live bytes behind a snapshot binding and verify the digest."""
    con.execute(BINDINGS_SCHEMA)
    binding = con.execute('SELECT * FROM provider_bindings WHERE snapshot_id=?',
                          (snapshot_id,)).fetchone()
    if not binding:
        return None, 'unbound'
    try:
        payload = Provider(binding['provider_path']).read(binding['blob_id'])
    except ValueError:
        return None, 'unavailable'
    if checksum(payload) != expected_checksum:
        return None, 'checksum_mismatch'
    return payload, None


def bind_snapshot(con, snapshot_id, provider_path, blob_id):
    """Register an initial data identity; this does not grant physical holds."""
    node = con.execute('SELECT checksum,state FROM snapshots WHERE id=?', (snapshot_id,)).fetchone()
    if not node or node['state'] != 'active':
        raise ValueError('snapshot is not active')
    payload = Provider(provider_path).read(blob_id)
    if checksum(payload) != node['checksum']:
        raise ValueError('snapshot binding checksum mismatch')
    con.execute(BINDINGS_SCHEMA)
    value = (snapshot_id, str(Path(provider_path).resolve()), blob_id, checksum(payload))
    old = con.execute('SELECT * FROM provider_bindings WHERE snapshot_id=?', (snapshot_id,)).fetchone()
    if old and tuple(old) != value:
        raise ValueError('initial snapshot binding is immutable')
    con.execute('INSERT OR IGNORE INTO provider_bindings VALUES(?,?,?,?)', value)
    return {'snapshot_id': snapshot_id, 'blob_id': blob_id, 'checksum': checksum(payload)}
