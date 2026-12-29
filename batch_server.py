#!/usr/bin/env python3
"""Loopback-only durable job bridge. No Flow credentials or remote shell API."""
import argparse
from collections import Counter
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import sqlite3
import shutil
import threading
import time
import uuid
import requests

ORIGINS = {'https://www.flowmusic.app', 'https://flowmusic.app'}
ACTIVE = {'claimed','plan_submitting','plan_accepted','plan_ready','render_submitting','render_accepted','rendering'}


class Coordinator:
    def __init__(self, root):
        self.root = root
        self.lock = threading.RLock()
        self.db = sqlite3.connect(root/'batch.sqlite',check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')

    def meta(self):
        return {r['key']:json.loads(r['value']) for r in self.db.execute('SELECT * FROM meta')}

    def put(self,key,value):
        self.db.execute('INSERT OR REPLACE INTO meta VALUES (?,?)',(key,json.dumps(value)))

    def status(self):
        with self.lock:
            m=self.meta()
            counts=dict(self.db.execute('SELECT state,count(*) FROM jobs GROUP BY state').fetchall())
            target=m.get('target',1990)
            done=counts.get('uploaded',0)
            ready=counts.get('ready',0)+counts.get('uploading',0)
            active=sum(counts.get(k,0) for k in ACTIVE)
            recent=self.db.execute("SELECT updated_at FROM jobs WHERE state IN ('ready','uploading','uploaded') AND ordinal>0 ORDER BY updated_at DESC LIMIT 100").fetchall()
            stamps=[r[0] for r in recent]
            first=self.db.execute('SELECT min(claimed_at) FROM jobs WHERE ordinal>0').fetchone()[0]
            completed=done+ready-1
            rate=completed*3600/(time.time()-first) if first and completed>=3 and time.time()>first else 0
            if len(stamps)>=100 and max(stamps)>min(stamps):
                rate=(len(stamps)-1)*3600/(max(stamps)-min(stamps))
            terminal=done+counts.get('failed',0)
            phase=m.get('phase','preparing_prompts')
            if terminal>=target and not active and not ready:
                phase='complete';self.put('phase',phase);self.db.commit()
            elif counts.get('needs_reconciliation'):
                phase='needs_reconciliation'
            elif active and time.time()-m.get('browser_seen',0)>120:
                phase='browser_disconnected'
            elif phase=='budget_exhausted' and (active or ready):
                phase='draining'
            return {'phase':phase,'updated_at':time.time(),'target':target,'uploaded':done,
                    'generated':done+ready,'active':active,'failed':counts.get('failed',0),
                    'needs_reconciliation':counts.get('needs_reconciliation',0),
                    'queued':counts.get('queued',0),'prepared':sum(counts.values()),
                    'languages':len(m.get('language_quotas',{})),
                    'credits_remaining':m.get('latest_balance',9950),
                    'credits_reserved':self.db.execute('SELECT coalesce(sum(reserved_credits),0) FROM jobs').fetchone()[0],
                    'budget':m.get('budget',9950),'concurrency':m.get('concurrency',4),
                    'songs_per_hour':rate,'eta_seconds':max(0,(target-terminal-ready)*3600/rate) if rate else 0,
                    'browser_seen':m.get('browser_seen',0)}

    def action(self,path,data):
        with self.lock:
            if path=='/status':return self.status()
            if path=='/claim':
                balance=data.get('balance')
                if not isinstance(balance,(int,float)) or not 0<=balance<=10**7:raise ValueError('Invalid balance')
                m=self.meta();phase=m.get('phase')
                worker=data.get('worker');uuid.UUID(worker)
                if m.get('browser_worker') not in {None,worker} and time.time()-m.get('browser_seen',0)<90:
                    return {'phase':'another_browser_active','job':None}
                self.put('browser_worker',worker)
                self.put('latest_balance',balance);self.put('browser_seen',time.time())
                # An uncertain paid request stays recorded and reserved, but never blocks
                # unrelated songs or gets automatically submitted again.
                self.db.execute("UPDATE jobs SET state='failed',error='Skipped interrupted request (not retried): ' || coalesce(error,''),updated_at=? WHERE state='needs_reconciliation'",(time.time(),))
                if phase in {'needs_reconciliation','provider_paused'}:
                    phase='generating';self.put('phase',phase)
                if phase=='source_cooldown' and time.time()>=m.get('retry_at',0):
                    phase='generating';self.put('phase',phase)
                if phase not in {'ready','generating','budget_exhausted'}:
                    self.db.commit();return {'phase':phase,'job':None}
                active=self.db.execute('SELECT count(*) FROM jobs WHERE state IN (%s)'%','.join('?'*len(ACTIVE)),tuple(ACTIVE)).fetchone()[0]
                outstanding=self.db.execute('SELECT * FROM jobs WHERE state IN (%s) ORDER BY ordinal'%','.join('?'*len(ACTIVE)),tuple(ACTIVE)).fetchall()
                for pending in outstanding:
                    if pending['id'] not in data.get('inflight',[]):
                        if pending['state'] in {'plan_submitting','render_submitting'}:
                            self.db.execute("UPDATE jobs SET state='failed',error='Skipped interrupted submission before job receipt; not retried',updated_at=? WHERE id=?",(time.time(),pending['id']))
                            active-=1
                            continue
                        result=dict(pending)
                        result['task_id']=json.loads(result['analysis']).get('render_receipt',{}).get('task_id')
                        result['title']='Imagination '+pending['language'].upper()+' '+pending['id'].split(':')[-1]
                        self.db.commit()
                        return {'phase':'resuming','job':{k:result[k] for k in ['id','title','prompt','state','plan_call_id','plan_job_id','song_plan_id','render_call_id','render_job_id','clip_id','task_id']}}
                limited=self.db.execute("SELECT * FROM jobs WHERE state='rate_limited' ORDER BY ordinal LIMIT 1").fetchone()
                if limited and active<m['concurrency']:
                    resume=m.get('retry_state:'+limited['id'],'claimed')
                    self.db.execute('UPDATE jobs SET state=?,updated_at=? WHERE id=?',(resume,time.time(),limited['id']))
                    result=dict(limited);result['state']=resume
                    result['task_id']=json.loads(result['analysis']).get('render_receipt',{}).get('task_id')
                    result['title']='Imagination '+limited['language'].upper()+' '+limited['id'].split(':')[-1]
                    self.db.commit()
                    return {'phase':'resuming','job':{k:result[k] for k in ['id','title','prompt','state','plan_call_id','plan_job_id','song_plan_id','render_call_id','render_job_id','clip_id','task_id']}}
                reserved=self.db.execute('SELECT coalesce(sum(reserved_credits),0) FROM jobs').fetchone()[0]
                spent=max(m['initial_balance']-balance,reserved)
                if balance<5 or spent+5>m['budget']:
                    self.put('phase','budget_exhausted');self.db.commit();return {'phase':'budget_exhausted','job':None}
                if active>=m['concurrency']:
                    self.db.commit();return {'phase':'generating','job':None}
                if shutil.disk_usage(self.root).free < 4*1024**3:
                    self.db.commit();return {'phase':'storage_paused','job':None}
                row=self.db.execute("SELECT * FROM jobs WHERE state='queued' ORDER BY ordinal LIMIT 1").fetchone()
                if not row:
                    self.db.commit();return {'phase':'draining','job':None}
                now=time.time()
                self.db.execute("UPDATE jobs SET state='claimed',claimed_at=?,updated_at=?,reserved_credits=5 WHERE id=? AND state='queued'",(now,now,row['id']))
                self.put('phase','generating');self.db.commit()
                result=dict(row)
                result['task_id']=None
                result.update(state='claimed',title='Imagination '+row['language'].upper()+' '+row['id'].split(':')[-1])
                return {'phase':'generating','job':{k:result[k] for k in ['id','title','prompt','state','plan_call_id','plan_job_id','song_plan_id','render_call_id','render_job_id','clip_id','task_id']}}
            if path=='/event':
                row=self.db.execute('SELECT * FROM jobs WHERE id=?',(data['id'],)).fetchone()
                if not row:raise ValueError('Unknown job')
                state=data.get('state')
                if state=='needs_reconciliation':
                    state='failed'
                    data={**data,'error':'Skipped interrupted request (not retried): '+str(data.get('error','Unknown outcome'))}
                allowed={
                    'claimed':{'plan_submitting'},'plan_submitting':{'plan_accepted','failed','needs_reconciliation','rate_limited'},
                    'plan_accepted':{'plan_ready','failed','needs_reconciliation','rate_limited'},
                    'plan_ready':{'render_submitting','failed','needs_reconciliation','rate_limited'},
                    'render_submitting':{'render_accepted','failed','needs_reconciliation','rate_limited'},
                    'render_accepted':{'rendering','failed','needs_reconciliation','rate_limited'},
                    'rendering':{'ready','failed','needs_reconciliation','rate_limited'}}
                if state not in allowed.get(row['state'],set()):raise ValueError('Invalid state transition')
                if state=='rate_limited':
                    resume=data.get('resume_state')
                    if resume not in ACTIVE or resume in {'plan_submitting','render_submitting'}:raise ValueError('Invalid retry state')
                    wait=max(90,min(86400,float(data.get('retry_after',90))))
                    self.put('retry_state:'+row['id'],resume)
                    self.put('retry_at',max(self.meta().get('retry_at',0),time.time()+wait))
                    self.put('phase','source_cooldown')
                if data.get('receipt'):
                    raw=data['receipt'];receipt={k:raw[k] for k in ['task_id','operation_id','clip_id','song_plan_id'] if raw.get(k)}
                    if receipt.get('clip_id')!=data.get('clip_id'):raise ValueError('Unrelated render receipt')
                    for value in receipt.values():uuid.UUID(value)
                    self.db.execute('UPDATE jobs SET analysis=json_set(analysis,\'$.render_receipt\',json(?)) WHERE id=?',(json.dumps(receipt),row['id']))
                if data.get('plan'):
                    plan=data['plan'];lyrics=plan.get('lyrics','')
                    if not isinstance(lyrics,str) or not lyrics.strip():raise ValueError('Original lyrics missing')
                    source=json.loads(row['source'])['lyrics']
                    a=source.casefold().split();b=lyrics.casefold().split()
                    n=8
                    old={tuple(a[i:i+n]) for i in range(len(a)-n+1)}
                    matches=sum(tuple(b[i:i+n]) in old for i in range(len(b)-n+1))
                    if matches>=2:
                        self.db.execute("UPDATE jobs SET state='failed',error='Generated plan overlaps source lyrics',updated_at=? WHERE id=?",(time.time(),row['id']))
                        self.db.commit();return {'ok':False,'stop':'Generated plan overlaps source lyrics'}
                    self.db.execute('UPDATE jobs SET analysis=json_set(analysis,\'$.generated_plan\',json(?)) WHERE id=?',(json.dumps(plan),row['id']))
                updates={'state':state,'updated_at':time.time()}
                for key in ['plan_call_id','plan_job_id','song_plan_id','render_call_id','render_job_id','clip_id']:
                    if data.get(key):
                        value=data[key]
                        if not isinstance(value,str) or len(value)>100:raise ValueError('Invalid identifier')
                        uuid.UUID(value);updates[key]=value
                if 'clip' in data:
                    clip=data['clip']
                    if clip.get('id')!=row['clip_id']:raise ValueError('Unrelated output clip')
                    updates['clip']=json.dumps(clip,ensure_ascii=False)
                if 'error' in data:updates['error']=str(data['error'])[:500]
                self.db.execute('UPDATE jobs SET '+','.join(k+'=?' for k in updates)+' WHERE id=?',(*updates.values(),row['id']))
                m=self.meta()
                if state=='failed':
                    failures=m.get('consecutive_failures',0)+1;self.put('consecutive_failures',failures)
                    # Failures are per-song; continue with the next unique input.
                elif state=='ready':self.put('consecutive_failures',0)
                self.db.commit();return {'ok':True}
            raise ValueError('Unknown route')


def main(args):
    coordinator=Coordinator(args.root)
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*a):pass
        def send(self,value,code=200,content_type='application/json'):
            raw=value if isinstance(value,bytes) else json.dumps(value).encode()
            self.send_response(code)
            origin=self.headers.get('Origin')
            if origin in ORIGINS:
                self.send_header('Access-Control-Allow-Origin',origin)
                self.send_header('Vary','Origin')
            self.send_header('Content-Type',content_type)
            self.send_header('Content-Length',str(len(raw)))
            self.send_header('Cache-Control','no-store')
            self.end_headers();self.wfile.write(raw)
        def do_OPTIONS(self):
            if self.headers.get('Origin') not in ORIGINS:return self.send({},403)
            self.send_response(204)
            self.send_header('Access-Control-Allow-Origin',self.headers['Origin'])
            self.send_header('Access-Control-Allow-Methods','GET,POST,OPTIONS')
            self.send_header('Access-Control-Allow-Headers','Content-Type')
            self.send_header('Access-Control-Allow-Private-Network','true')
            self.end_headers()
        def do_GET(self):
            if self.headers.get('Origin') not in ORIGINS:return self.send({},403)
            if self.path=='/bootstrap.js':
                base=Path(__file__).parent
                return self.send((base/'flow_task_results.js').read_bytes()+b'\n'+(base/'browser_batch.js').read_bytes(),content_type='application/javascript')
            self.send({},404)
        def do_POST(self):
            origin=self.headers.get('Origin')
            if origin is not None and origin not in ORIGINS:return self.send({},403)
            # Browser requests require the exact allowed origin, even for simple POSTs.
            if origin is None and self.headers.get('Sec-Fetch-Site'):return self.send({},403)
            try:
                length=int(self.headers.get('Content-Length','0'))
                if not 0<length<250000:return self.send({},413)
                data=json.loads(self.rfile.read(length))
                self.send(coordinator.action(self.path,data))
            except Exception as error:self.send({'error':str(error)[:160]},400)
    def report():
        while True:
            try:
                data=coordinator.status()
                path=args.root/'status.json';temp=path.with_suffix('.tmp')
                temp.write_text(json.dumps(data,indent=2));temp.replace(path)
                requests.post('http://127.0.0.1:18769/aicover_report',json=data,timeout=5)
            except Exception:pass
            time.sleep(20)
    threading.Thread(target=report,daemon=True).start()
    ThreadingHTTPServer(('127.0.0.1',19451),Handler).serve_forever()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True)
    main(p.parse_args())
