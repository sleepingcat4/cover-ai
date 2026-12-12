#!/usr/bin/env python3
"""Flow Music's observed internal API: submit, watch SSE, verify audio, upload."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
from urllib.parse import urlsplit
from uuid import uuid4
import requests

BASE='https://www.flowmusic.app'


class GenerationFailed(RuntimeError):pass


def events(lines):
    event='message';data=[];event_id=None
    for line in lines:
        if isinstance(line,bytes):line=line.decode('utf-8')
        if not line:
            if data:
                yield event,event_id,json.loads('\n'.join(data))
            event='message';data=[];event_id=None
        elif line.startswith('event:'):event=line[6:].strip()
        elif line.startswith('id:'):event_id=line[3:].strip()
        elif line.startswith('data:'):data.append(line[5:].lstrip())
    if data:yield event,event_id,json.loads('\n'.join(data))


def audio_candidates(payload):
    """Only explicit audio fields; never accept an arbitrary URL or old queue song."""
    stack=[payload]
    result=[]
    while stack:
        value=stack.pop()
        if isinstance(value,list):stack.extend(value)
        elif isinstance(value,dict):
            for key,child in value.items():
                if key in {'audio_url','audio_original_url','audio_download_url','download_url'} and isinstance(child,str) and child.startswith('https://'):
                    result.append(child)
                elif isinstance(child,(list,dict)):stack.append(child)
    return list(dict.fromkeys(result))


def make_payload(job,conversation_id):
    lyrics_id=str(uuid4())
    return {'conversation_id':conversation_id,'part':{'tool_name':'audio__create_song','args':{
        'sound_prompt':job['sound_prompt'],'lyrics_id':lyrics_id,'title':job['title'],'seed':None,'image_id':None},
        'part_kind':'tool-call','tool_call_id':str(uuid4())},'client_context':{
        'current_song_id':None,'song_queue':[],'selected_model':job.get('model','Lyria 3.5'),
        'lyrics_id_map':{lyrics_id:job['lyrics']},'ghostwriter_version':'standard','onboarding_variant':None,
        'client_platform':'web','clarifying_questions':{'supports_question_options':True,'supports_multi_question_options':True}}}


class FlowClient:
    def __init__(self,cookie=None):
        self.session=requests.Session()
        self.session.headers.update({'Origin':BASE,'Referer':BASE+'/session','Accept':'application/json'})
        if cookie:self.session.headers['Cookie']=cookie

    def generate(self,payload,output,timeout=600,job_id=None):
        output.mkdir(parents=True,exist_ok=True)
        state_path=output/'state.json'
        state={'status':'submitted','title':payload['part']['args']['title'],'conversation_id':payload['conversation_id']}
        if job_id is None:
            # Never blindly retry this POST: a duplicate request can generate/charge twice.
            r=self.session.post(BASE+'/__api/producer/tool-call',json=payload,timeout=45)
            r.raise_for_status()
            job_id=r.json()['job_id']
        state.update(job_id=job_id)
        state_path.write_text(json.dumps(state,indent=2))
        deadline=time.monotonic()+timeout
        last_id='0'
        urls=[]
        try:
            with (output/'events.jsonl').open('a',encoding='utf-8') as log:
                while time.monotonic()<deadline:
                    with self.session.get(f'{BASE}/__api/messages/{job_id}/stream',params={'last_id':last_id},stream=True,timeout=(30,60)) as response:
                        response.raise_for_status()
                        if 'text/event-stream' not in response.headers.get('Content-Type',''):
                            raise GenerationFailed('Expected SSE; session may require login')
                        for event,event_id,data in events(response.iter_lines()):
                            if event_id:last_id=event_id
                            log.write(json.dumps({'event':event,'data':data},ensure_ascii=False)+'\n');log.flush()
                            if event=='error' or (isinstance(data,dict) and data.get('type')=='tool_call_failure'):
                                raise GenerationFailed(json.dumps(data,ensure_ascii=False))
                            # Echoed requests may contain an existing player URL: ignore them.
                            if event not in {'begin','conversation_id'}:
                                parts=data.get('parts',[]) if isinstance(data,dict) else []
                                filtered=[part for part in parts if part.get('part_kind')!='tool-call']
                                urls.extend(audio_candidates(filtered if parts else data))
                            if urls:
                                state.update(status='audio_ready',audio_urls=list(dict.fromkeys(urls)))
                                state_path.write_text(json.dumps(state,indent=2))
                                return list(dict.fromkeys(urls))
                            if time.monotonic()>deadline:break
                    time.sleep(2)
                raise GenerationFailed('Generation timed out; resume with saved job ID instead of resubmitting')
        except Exception as exc:
            state.update(status='failed',error=str(exc),last_event_id=last_id)
            state_path.write_text(json.dumps(state,ensure_ascii=False,indent=2))
            raise


def download_audio(url,folder,index):
    p=urlsplit(url)
    if p.scheme!='https' or not p.hostname:raise ValueError('Expected HTTPS audio URL')
    # Use a separate unauthenticated session: do not forward Flow cookies to a CDN.
    temp=folder/f'audio-{index:02d}.part'
    with requests.get(url,stream=True,timeout=(30,90)) as response:
        response.raise_for_status()
        length=response.headers.get('Content-Length')
        with temp.open('wb') as f:
            for block in response.iter_content(1024*1024):
                f.write(block)
                if f.tell()>128*1024*1024:raise ValueError('Audio exceeds 128 MiB limit')
        if length and temp.stat().st_size!=int(length):raise ValueError('Truncated audio')
    info=json.loads(subprocess.check_output(['ffprobe','-v','error','-show_format','-show_streams','-of','json',str(temp)],text=True))
    if not any(s.get('codec_type')=='audio' for s in info['streams']):raise ValueError('No valid audio stream')
    if float(info['format'].get('duration',0))<=0:raise ValueError('Empty audio')
    fmt=info['format']['format_name']
    suffix='.mp3' if 'mp3' in fmt else '.wav' if 'wav' in fmt else '.ogg' if 'ogg' in fmt else '.m4a' if 'mp4' in fmt or 'mov' in fmt else '.audio'
    final=folder/f'audio-{index:02d}{suffix}'
    temp.replace(final)
    return {'file_name':final.name,'sha256':hashlib.sha256(final.read_bytes()).hexdigest(),'bytes':final.stat().st_size,'duration':float(info['format']['duration'])}


def upload(folder,repo,record):
    from huggingface_hub import HfApi
    api=HfApi()
    prefix='songs/'+record['job_id']
    manifest=folder/'metadata.json'
    manifest.write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n')
    files=[a['file_name'] for a in record['audio']]+['metadata.json']
    api.upload_folder(repo_id=repo,repo_type='dataset',folder_path=folder,path_in_repo=prefix,allow_patterns=files,commit_message=f'Add generated song {record["title"]}')
    remote={f.path:f.size for f in api.list_repo_tree(repo,repo_type='dataset',path_in_repo=prefix) if hasattr(f,'size')}
    for name in files:
        if remote.get(prefix+'/'+name)!=(folder/name).stat().st_size:raise ValueError('Remote upload verification failed')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('job',type=Path)
    p.add_argument('--conversation-id',required=True,help='An existing Flow Music session ID')
    p.add_argument('--resume-job',help='Resume result stream without submitting another generation')
    p.add_argument('--output',type=Path,default=Path('outputs'))
    p.add_argument('--upload',help='HF dataset repo ID, e.g. teamsleeping/AI-Cover')
    args=p.parse_args()
    job=json.loads(args.job.read_text())
    folder=args.output/hashlib.sha256((job['title']+job['lyrics']+job['sound_prompt']).encode()).hexdigest()[:16]
    client=FlowClient(os.environ.get('FLOWMUSIC_COOKIE'))
    payload=make_payload(job,args.conversation_id)
    try:
        urls=client.generate(payload,folder,job_id=args.resume_job)
        state=json.loads((folder/'state.json').read_text())
        record={k:v for k,v in job.items()};record.update(job_id=state['job_id'],conversation_id=args.conversation_id,generated_at=datetime.now(timezone.utc).isoformat())
        record['audio']=[download_audio(url,folder,i+1) for i,url in enumerate(urls)]
        (folder/'metadata.json').write_text(json.dumps(record,ensure_ascii=False,indent=2))
        if args.upload:upload(folder,args.upload,record)
        print(json.dumps({'status':'complete','output':str(folder),'audio_files':len(record['audio'])}))
        return 0
    except Exception as exc:
        print(json.dumps({'status':'failed','error':str(exc),'output':str(folder)}))
        return 1


if __name__=='__main__':raise SystemExit(main())
