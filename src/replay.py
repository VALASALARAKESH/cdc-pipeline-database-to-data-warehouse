"""Single-writer SQLite model of transaction-aware CDC apply, not a Kafka consumer."""
import argparse
import json
import sqlite3


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'))


class Replay:
    def __init__(self, path=':memory:'):
        self.db = sqlite3.connect(path)
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS boundaries(seq INTEGER PRIMARY KEY, tx TEXT UNIQUE, count INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS pending(tx TEXT, ord INTEGER, payload TEXT NOT NULL, PRIMARY KEY(tx,ord));
        CREATE TABLE IF NOT EXISTS applied(seq INTEGER PRIMARY KEY, tx TEXT UNIQUE);
        CREATE TABLE IF NOT EXISTS history(tx TEXT, ord INTEGER, payload TEXT NOT NULL, PRIMARY KEY(tx,ord));
        CREATE TABLE IF NOT EXISTS current_state(table_name TEXT, row_key TEXT, payload TEXT, deleted INTEGER NOT NULL,
           seq INTEGER NOT NULL, ord INTEGER NOT NULL, PRIMARY KEY(table_name,row_key));
        ''')

    def ingest(self, msg):
        # Persist inbox before acknowledging transport in a real adapter.
        tx = msg['tx']
        with self.db:
            if msg['kind'] == 'END':
                seq, count = msg['seq'], msg['count']
                if not isinstance(seq, int) or seq < 1 or not isinstance(count, int) or count < 1:
                    raise ValueError('invalid boundary')
                old = self.db.execute('SELECT seq,tx,count FROM boundaries WHERE seq=? OR tx=?',(seq,tx)).fetchall()
                if old and old != [(seq,tx,count)]:
                    raise ValueError('conflicting boundary')
                self.db.execute('INSERT OR IGNORE INTO boundaries VALUES (?,?,?)',(seq,tx,count))
            elif msg['kind'] == 'ROW':
                order = msg['ord']
                if not isinstance(order,int) or order < 1 or msg['op'] not in ('c','u','d'):
                    raise ValueError('invalid row event')
                if not msg['key'] or (msg['op'] != 'd' and not isinstance(msg['after'],dict)):
                    raise ValueError('invalid key or after image')
                payload = canonical(msg)
                old = self.db.execute('SELECT payload FROM pending WHERE tx=? AND ord=?',(tx,order)).fetchone()
                if old and old[0] != payload:
                    raise ValueError('conflicting replay')
                if not old and self.db.execute('SELECT 1 FROM applied WHERE tx=?',(tx,)).fetchone():
                    raise ValueError('unexpected extra row for applied transaction')
                self.db.execute('INSERT OR IGNORE INTO pending VALUES (?,?,?)',(tx,order,payload))
            else:
                raise ValueError('unknown message kind')

    def drain(self, fail_after=None):
        """Apply only complete transactions in normalized source commit order."""
        while True:
            seq = self.db.execute('SELECT COALESCE(MAX(seq),0)+1 FROM applied').fetchone()[0]
            boundary = self.db.execute('SELECT tx,count FROM boundaries WHERE seq=?',(seq,)).fetchone()
            if not boundary:
                return
            tx,count = boundary
            rows = self.db.execute('SELECT ord,payload FROM pending WHERE tx=? ORDER BY ord',(tx,)).fetchall()
            if len(rows)>count or any(o>count for o,_ in rows):
                raise ValueError('event count mismatch')
            if [o for o,_ in rows] != list(range(1,count+1)):
                return  # Do not skip or discard incomplete transactions.
            with self.db:
                for i,(order,payload) in enumerate(rows,1):
                    e=json.loads(payload)
                    self.db.execute('INSERT INTO history VALUES (?,?,?)',(tx,order,payload))
                    self.db.execute('''INSERT INTO current_state VALUES (?,?,?,?,?,?)
                        ON CONFLICT(table_name,row_key) DO UPDATE SET payload=excluded.payload,
                        deleted=excluded.deleted, seq=excluded.seq, ord=excluded.ord''',
                        (e['table'],canonical(e['key']),canonical(e.get('before') if e['op']=='d' else e['after']),int(e['op']=='d'),seq,order))
                    if fail_after == i:
                        raise RuntimeError('simulated warehouse failure')
                self.db.execute('INSERT INTO applied VALUES (?,?)',(seq,tx))

    def report(self):
        return {'applied_transactions':self.db.execute('SELECT COUNT(*) FROM applied').fetchone()[0],
                'history_events':self.db.execute('SELECT COUNT(*) FROM history').fetchone()[0],
                'rows':[{'table':t,'key':json.loads(k),'row':json.loads(p),'deleted':bool(d),'seq':s}
                        for t,k,p,d,s in self.db.execute('SELECT table_name,row_key,payload,deleted,seq FROM current_state ORDER BY table_name,row_key')]}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('events'); parser.add_argument('--db',default=':memory:')
    args=parser.parse_args(); r=Replay(args.db)
    with open(args.events) as f:
        for line in f:
            if line.strip():
                r.ingest(json.loads(line)); r.drain()
    print(json.dumps(r.report(),indent=2)); r.db.close()

if __name__=='__main__': main()
