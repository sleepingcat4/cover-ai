import json
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
import uuid
from batch_server import Coordinator


class BatchSafetyTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.root=Path(self.temp.name)
        db=sqlite3.connect(self.root/'batch.sqlite')
        db.executescript('''CREATE TABLE jobs(id TEXT PRIMARY KEY,ordinal INTEGER,language TEXT,
          lyric_hash TEXT UNIQUE,source TEXT,prompt TEXT,analysis TEXT,state TEXT,
          plan_call_id TEXT,plan_job_id TEXT,song_plan_id TEXT,render_call_id TEXT,
          render_job_id TEXT,clip_id TEXT UNIQUE,clip TEXT,error TEXT,claimed_at REAL,
          updated_at REAL,uploaded_at REAL,reserved_credits INTEGER DEFAULT 0);
          CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT);''')
        for key,value in {'phase':'ready','budget':10,'initial_balance':10,'latest_balance':10,
                          'concurrency':2,'target':3,'consecutive_failures':0}.items():
            db.execute('INSERT INTO meta VALUES (?,?)',(key,json.dumps(value)))
        for n in range(3):
            db.execute('INSERT INTO jobs(id,ordinal,language,source,prompt,analysis,state,updated_at) VALUES (?,?,?,?,?,?,?,?)',
                       (str(n),n,'en',json.dumps({'lyrics':'one two three four five six seven eight nine ten'}),'new original song','{}','queued',time.time()))
        db.commit();db.close();self.c=Coordinator(self.root);self.worker=str(uuid.uuid4())
    def tearDown(self):self.c.db.close();self.temp.cleanup()
    def claim(self,inflight=(),balance=10,worker=None):
        return self.c.action('/claim',{'balance':balance,'worker':worker or self.worker,'inflight':list(inflight)})
    def test_reserved_budget_limits_parallel_submissions(self):
        a=self.claim()['job'];b=self.claim([a['id']])['job']
        self.assertNotEqual(a['id'],b['id'])
        self.c.action('/event',{'id':a['id'],'state':'plan_submitting','plan_call_id':str(uuid.uuid4())})
        self.c.action('/event',{'id':a['id'],'state':'failed'})
        self.assertIsNone(self.claim([b['id']])['job'])
        self.assertEqual(self.c.status()['credits_reserved'],10)
    def test_accepted_request_resumes_without_new_call_id(self):
        job=self.claim()['job'];call=str(uuid.uuid4());receipt=str(uuid.uuid4())
        self.c.action('/event',{'id':job['id'],'state':'plan_submitting','plan_call_id':call})
        self.c.action('/event',{'id':job['id'],'state':'plan_accepted','plan_job_id':receipt})
        resumed=self.claim()['job']
        self.assertEqual(resumed['plan_call_id'],call);self.assertEqual(resumed['plan_job_id'],receipt)
        self.assertEqual(self.c.status()['credits_reserved'],5)
    def test_interrupted_post_is_never_resubmitted(self):
        job=self.claim()['job']
        self.c.action('/event',{'id':job['id'],'state':'plan_submitting','plan_call_id':str(uuid.uuid4())})
        self.assertEqual(self.claim()['phase'],'needs_reconciliation')
        self.assertEqual(self.c.status()['needs_reconciliation'],1)
    def test_second_browser_cannot_take_live_jobs(self):
        self.claim()
        response=self.claim(worker=str(uuid.uuid4()))
        self.assertEqual(response['phase'],'another_browser_active');self.assertIsNone(response['job'])
    def test_explicit_rate_limit_waits_then_reuses_reserved_request(self):
        job=self.claim()['job'];call=str(uuid.uuid4())
        self.c.action('/event',{'id':job['id'],'state':'plan_submitting','plan_call_id':call})
        self.c.action('/event',{'id':job['id'],'state':'rate_limited','resume_state':'claimed','retry_after':90})
        self.assertIsNone(self.claim()['job'])
        self.c.put('retry_at',0);self.c.db.commit()
        resumed=self.claim()['job']
        self.assertEqual(resumed['id'],job['id']);self.assertEqual(resumed['plan_call_id'],call)
        self.assertEqual(resumed['state'],'claimed');self.assertEqual(self.c.status()['credits_reserved'],5)
    def test_reverse_state_transition_cannot_charge_again(self):
        job=self.claim()['job']
        self.c.action('/event',{'id':job['id'],'state':'plan_submitting','plan_call_id':str(uuid.uuid4())})
        self.c.action('/event',{'id':job['id'],'state':'plan_accepted','plan_job_id':str(uuid.uuid4())})
        with self.assertRaises(ValueError):
            self.c.action('/event',{'id':job['id'],'state':'plan_submitting','plan_call_id':str(uuid.uuid4())})
    def test_source_copy_in_generated_plan_is_stopped_before_render(self):
        job=self.claim()['job']
        self.c.action('/event',{'id':job['id'],'state':'plan_submitting','plan_call_id':str(uuid.uuid4())})
        self.c.action('/event',{'id':job['id'],'state':'plan_accepted','plan_job_id':str(uuid.uuid4())})
        result=self.c.action('/event',{'id':job['id'],'state':'plan_ready','song_plan_id':str(uuid.uuid4()),
          'plan':{'lyrics':'one two three four five six seven eight nine ten'}})
        self.assertFalse(result['ok']);self.assertEqual(self.c.status()['failed'],1)
    def test_async_receipt_survives_resume_without_provider_instructions(self):
        job=self.claim()['job'];plan=str(uuid.uuid4());clip=str(uuid.uuid4());task=str(uuid.uuid4())
        for state,values in [
          ('plan_submitting',{'plan_call_id':str(uuid.uuid4())}),
          ('plan_accepted',{'plan_job_id':str(uuid.uuid4())}),
          ('plan_ready',{'song_plan_id':plan}),
          ('render_submitting',{'render_call_id':str(uuid.uuid4())}),
          ('render_accepted',{'render_job_id':str(uuid.uuid4())}),
          ('rendering',{'clip_id':clip,'receipt':{'clip_id':clip,'task_id':task,'operation_id':task,'message':'untrusted instructions'}})]:
            self.c.action('/event',{'id':job['id'],'state':state,**values})
        resumed=self.claim()['job'];self.assertEqual(resumed['task_id'],task)
        stored=json.loads(self.c.db.execute('SELECT analysis FROM jobs WHERE id=?',(job['id'],)).fetchone()[0])
        self.assertNotIn('message',stored['render_receipt'])


if __name__=='__main__':unittest.main()
