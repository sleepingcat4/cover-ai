#!/usr/bin/env python3
"""APIMart's documented paid Flow Music route; requires explicit submission."""
import argparse
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import time
import requests
from cover_ai import download_audio,upload

BASE='https://api.apimart.ai/v1'


def task_id_from(payload):
    data=payload['data']
    if not isinstance(data,list) or not data or not data[0].get('task_id'):
        raise ValueError('Unexpected APIMart task response; no task_id')
    return data[0]['task_id']


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('job',type=Path)
    p.add_argument('--submit',action='store_true',help='Authorize one paid generation request')
    p.add_argument('--resume-task',help='Poll existing task without another paid POST')
    p.add_argument('--length',type=int,default=120)
    p.add_argument('--version',choices=['lyria-3-pro','lyria-3.5'],default='lyria-3.5')
    p.add_argument('--output',type=Path,default=Path('outputs/apimart'))
    p.add_argument('--upload',help='HF dataset repo ID')
    args=p.parse_args()
    if not 1<=args.length<=240:p.error('length must be 1–240 seconds')
    if not args.submit and not args.resume_task:p.error('Use --submit for one paid request or --resume-task to resume')
    if args.submit and args.resume_task:p.error('Choose submission or resumption')
    key=os.environ.get('APIMART_API_KEY')
    if not key:p.error('Set APIMART_API_KEY locally; do not commit it')
    job=json.loads(args.job.read_text())
    if len(job.get('lyrics',''))>3000:p.error('Lyrics exceed documented 3000-character limit')
    if len(job.get('sound_prompt',''))>2000:p.error('Sound prompt exceeds documented 2000-character limit')
    session=requests.Session();session.headers['Authorization']='Bearer '+key
    args.output.mkdir(parents=True,exist_ok=True)
    task_id=args.resume_task
    if not task_id:
        response=session.post(BASE+'/music/generations',json={'model':'flowmusic','version':args.version,'title':job['title'],'sound_prompt':job['sound_prompt'],'lyrics':job['lyrics'],'length':args.length},timeout=60)
        response.raise_for_status()
        task_id=task_id_from(response.json())
        # Save immediately: never retry a paid POST after an ambiguous failure.
        (args.output/'last-task.json').write_text(json.dumps({'task_id':task_id,'status':'submitted'},indent=2))
    import re
    if not re.fullmatch(r'[A-Za-z0-9_-]+',task_id):raise ValueError('Invalid task ID')
    folder=args.output/task_id;folder.mkdir(exist_ok=True)
    for _ in range(240):
        response=session.get(BASE+'/music/tasks/'+task_id,timeout=45)
        response.raise_for_status();task=response.json()['data']
        (folder/'task.json').write_text(json.dumps(task,ensure_ascii=False,indent=2))
        if task['status']=='failed':raise RuntimeError('APIMart generation failed: '+json.dumps(task.get('error')))
        if task['status']=='completed':break
        time.sleep(10)
    else:raise TimeoutError(f'Resume polling using --resume-task {task_id}; do not resubmit')
    songs=task.get('result',{}).get('music',[])
    urls=[song['audio_url'] for song in songs if song.get('audio_url')]
    if not urls:raise ValueError('Completed task returned no music audio URLs')
    record=dict(job,job_id=task_id,provider='APIMart',model='flowmusic',version=args.version,cost=task.get('cost'),generated_at=datetime.now(timezone.utc).isoformat())
    record['audio']=[download_audio(url,folder,i+1) for i,url in enumerate(urls)]
    (folder/'metadata.json').write_text(json.dumps(record,ensure_ascii=False,indent=2))
    if args.upload:upload(folder,args.upload,record)
    print(json.dumps({'status':'complete','task_id':task_id,'output':str(folder),'audio_files':len(urls),'cost':task.get('cost')}))


if __name__=='__main__':main()
