"""Single-process durable-log simulation; not a Kafka or Flink implementation."""
import argparse
import json
import sqlite3
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

GROUPS = ('dashboard', 'warehouse', 'ml')
PRODUCTS = {'facebook', 'instagram', 'whatsapp', 'mobile', 'web'}

def canonical(event):
    if not isinstance(event, dict):
        raise ValueError('expected object')
    for field in ('event_id', 'product', 'user_id', 'event_type'):
        if not isinstance(event.get(field), str) or not event[field].strip():
            raise ValueError('missing or invalid ' + field)
    if event['product'] not in PRODUCTS:
        raise ValueError('unknown product')
    if type(event.get('event_ts_ms')) is not int or event['event_ts_ms'] < 0:
        raise ValueError('invalid event time')
    try:
        datetime.fromtimestamp(event['event_ts_ms']/1000, timezone.utc)
    except (OverflowError, OSError, ValueError) as e:
        raise ValueError('timestamp out of range') from e
    props = event.get('properties', {})
    if not isinstance(props, dict) or any(not isinstance(v,str) for v in props.values()):
        raise ValueError('properties must contain strings')
    device = event.get('device_type')
    if device is not None and not isinstance(device,str):
        raise ValueError('invalid device_type')
    return {**{k:event[k] for k in ('event_id','product','user_id','event_type','event_ts_ms')}, 'properties':props, 'device_type':device}

class Pipeline:
    def __init__(self, path=':memory:'):
        self.db = sqlite3.connect(path)
        self.db.executescript('''
          CREATE TABLE IF NOT EXISTS raw_log(seq INTEGER PRIMARY KEY, source TEXT NOT NULL, line_no INTEGER NOT NULL, payload TEXT NOT NULL, UNIQUE(source,line_no));
          CREATE TABLE IF NOT EXISTS offsets(consumer TEXT PRIMARY KEY, seq INTEGER NOT NULL);
          CREATE TABLE IF NOT EXISTS accepted(consumer TEXT, product TEXT, event_id TEXT, payload TEXT NOT NULL, PRIMARY KEY(consumer,product,event_id));
          CREATE TABLE IF NOT EXISTS rejected(consumer TEXT, seq INTEGER, reason TEXT, PRIMARY KEY(consumer,seq));
        ''')
        with self.db:
            self.db.executemany('INSERT OR IGNORE INTO offsets VALUES(?,0)', [(g,) for g in GROUPS])

    def ingest(self, source, lines):
        # Immutable input identity: retries reuse source ID and line number.
        with self.db:
            for n, line in enumerate(lines,1):
                row=self.db.execute('SELECT payload FROM raw_log WHERE source=? AND line_no=?',(source,n)).fetchone()
                if row and row[0]!=line:
                    raise ValueError('source identity reused with different content')
                self.db.execute('INSERT OR IGNORE INTO raw_log(source,line_no,payload) VALUES(?,?,?)',(source,n,line))

    def consume(self, group, limit=100, fail=False):
        if group not in GROUPS or limit<1:
            raise ValueError('invalid consumer or limit')
        with self.db:
            # Single-writer transaction commits output and cursor together.
            self.db.execute('BEGIN IMMEDIATE')
            offset=self.db.execute('SELECT seq FROM offsets WHERE consumer=?',(group,)).fetchone()[0]
            rows=self.db.execute('SELECT seq,payload FROM raw_log WHERE seq>? ORDER BY seq LIMIT ?',(offset,limit)).fetchall()
            for seq, raw in rows:
                try:
                    e=canonical(json.loads(raw))
                    payload=json.dumps(e,sort_keys=True)
                    key=(group,e['product'],e['event_id'])
                    old=self.db.execute('SELECT payload FROM accepted WHERE consumer=? AND product=? AND event_id=?',key).fetchone()
                    if old and old[0]!=payload:
                        raise ValueError('conflicting event identity; first accepted copy retained')
                    self.db.execute('INSERT OR IGNORE INTO accepted VALUES(?,?,?,?)',(*key,payload))
                except (ValueError,TypeError) as exc:
                    self.db.execute('INSERT INTO rejected VALUES(?,?,?)',(group,seq,str(exc)))
                if fail:
                    raise RuntimeError('simulated failure before commit')
                self.db.execute('UPDATE offsets SET seq=? WHERE consumer=?',(seq,group))
        return len(rows)

    def lag(self):
        return {g:self.db.execute('SELECT COUNT(*) FROM raw_log WHERE seq>(SELECT seq FROM offsets WHERE consumer=?)',(g,)).fetchone()[0] for g in GROUPS}

    def events(self, group):
        return [json.loads(r[0]) for r in self.db.execute('SELECT payload FROM accepted WHERE consumer=? ORDER BY product,event_id',(group,))]

    def report(self):
        metrics=Counter((e['product'],e['event_ts_ms']//60000*60000) for e in self.events('dashboard'))
        features=Counter((e['product'],e['user_id']) for e in self.events('ml'))
        users=defaultdict(list)
        for e in self.events('warehouse'):
            users[e['product'],e['user_id']].append(e['event_ts_ms'])
        sessions=[]
        for (product,user),times in sorted(users.items()):
            start=last=None; count=0
            for ts in sorted(times):
                if last is not None and ts-last>=1800000:
                    sessions.append(dict(product=product,user_id=user,start_ms=start,last_ms=last,events=count)); start=None; count=0
                if start is None: start=ts
                last=ts; count+=1
            sessions.append(dict(product=product,user_id=user,start_ms=start,last_ms=last,events=count))
        return dict(lag=self.lag(),accepted={g:len(self.events(g)) for g in GROUPS}, rejected={g:self.db.execute('SELECT COUNT(*) FROM rejected WHERE consumer=?',(g,)).fetchone()[0] for g in GROUPS},dashboard=[dict(product=p,minute_ms=m,count=n) for (p,m),n in sorted(metrics.items())],features=[dict(product=p,user_id=u,event_count=n) for (p,u),n in sorted(features.items())],sessions=sessions)

if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('input',type=Path); p.add_argument('--db',default=':memory:'); p.add_argument('--output',type=Path); a=p.parse_args()
    pipeline=Pipeline(a.db); pipeline.ingest(a.input.name,a.input.read_text().splitlines())
    for g in ('dashboard','ml'):
        while pipeline.consume(g): pass
    pipeline.consume('warehouse',2); before=pipeline.lag()
    while pipeline.consume('warehouse'): pass
    result={'lag_with_slow_warehouse':before,**pipeline.report()}
    out=json.dumps(result,indent=2)+'\n'
    if a.output: a.output.write_text(out)
    print(out)
