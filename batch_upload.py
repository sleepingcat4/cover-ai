#!/usr/bin/env python3
"""Validate new audio, publish durable HF batches, verify, then mark uploaded."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import time

import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import HfApi, CommitOperationAdd
from cover_ai import download_audio

REPO='teamsleeping/AI-Cover'
REVISION='947a3d72d6867e63e3b61599381cf747a589a4db'


def materialize(job,root):
    source=json.loads(job['source']);clip=json.loads(job['clip'])
    assert clip['id']==job['clip_id'] and clip['song_plan_id']==job['song_plan_id']
    assert clip['op_type']=='lyria__generate_song'
    assert clip['audio_url']==f'https://media.flowmusic.app/clips/{clip["id"]}.m4a'
    folder=root/'outputs'/clip['id'];folder.mkdir(parents=True,exist_ok=True)
    summary=folder/'audio-summary.json'
    if summary.exists():
        audio=json.loads(summary.read_text())
        data=(folder/audio['file_name']).read_bytes()
        assert hashlib.sha256(data).hexdigest()==audio['sha256']
    else:
        audio=download_audio(clip['audio_url'],folder,0)
        assert abs(audio['duration']-float(clip['duration']['value']))<2
        summary.write_text(json.dumps(audio,indent=2))
        data=(folder/audio['file_name']).read_bytes()
    lyrics=clip['lyrics']
    for _ in range(3):
        if isinstance(lyrics,str):break
        lyrics=lyrics.get('text',lyrics.get('value'))
    assert isinstance(lyrics,str) and lyrics.strip()
    row={
      'id':clip['id'],'title':clip['title'],'language':job['language'],'model':'Lyria 4',
      'generation_method':'original song from a non-quoting thematic brief',
      'prompt':job['prompt'],'theme_analysis':job['analysis'],
      'source_dataset':'teamsleeping/Imagination-1M','source_dataset_revision':REVISION,
      'source_id':source['id'],'source_song_title':source['song_name'],
      'source_artist':source['artist'],'source_lyric_sha256':source['lyric_sha256'],
      'source_lyrics':source['lyrics'],'source_language_method':source['language_method'],
      'source_lyrics_rights':source['lyrics_rights'],
      'source_dataset_url':'https://huggingface.co/datasets/teamsleeping/Imagination-1M',
      'generated_lyrics':lyrics,'duration_seconds':audio['duration'],
      'audio_bytes':audio['bytes'],'audio_sha256':audio['sha256'],
      'flow_song_url':f'https://www.flowmusic.app/song/{clip["id"]}',
      'song_plan_id':clip['song_plan_id'],'operation_id':clip['op_id'],
      'created_at':clip['created_at'],'verified_at':datetime.now(timezone.utc).isoformat(),
      'credits_reserved':job['reserved_credits'],
    }
    (folder/'metadata.json').write_text(json.dumps(row,ensure_ascii=False,indent=2)+'\n')
    (folder/'prompt.txt').write_text(job['prompt']+'\n')
    files={f'songs/{clip["id"]}/audio.m4a':folder/audio['file_name'],
           f'songs/{clip["id"]}/metadata.json':folder/'metadata.json',
           f'songs/{clip["id"]}/prompt.txt':folder/'prompt.txt'}
    return {**row,'audio':{'path':'audio.m4a','bytes':data}},files


def card(count,target):
    return f'''---
task_categories:
- text-to-audio
tags:
- sleeping-ai
- music
- multilingual
- lyria
- provenance
pretty_name: AI-Cover
configs:
- config_name: default
  data_files:
  - split: train
    path: data/theme-based/*.parquet
---
# AI-Cover

**Sleeping AI · New music, traceable ideas.**

Original Lyria 4 songs generated through Flow Music from broad themes in our [Imagination-1M](https://huggingface.co/datasets/teamsleeping/Imagination-1M) corpus.

**{count:,} verified songs uploaded · up to {target:,} planned attempts.** This is an ongoing release. The final count depends on available credits and successful generations.

Listen in the viewer and explore the exact prompt, generated lyrics, and source lyrics behind each brief. Every result includes source attribution, the lyric hash, audio checksum and duration. Source lyrics are included with the dataset owner's explicit authorization and retain their existing rights.

Inputs are unique and source languages are balanced where possible; scarce languages have fewer songs. The language column is the source's machine-inferred label, not an independently verified audio-language label. Broad themes are estimated by a multilingual text encoder and may be less reliable for rare languages. The first pilot used a manually written brief.

These are theme-inspired originals. Briefs request new wording, melodies and arrangements rather than recreations of the source recordings. No blanket license is granted for source text or generated audio. Historical unsuccessful generation records remain available for transparency.

[Sleeping AI](https://www.sleeping-ai.com/) · [Code](https://github.com/sleepingcat4/cover-ai)
'''


def cycle(root,batch_size,flush_seconds):
    db=sqlite3.connect(root/'batch.sqlite',timeout=30);db.row_factory=sqlite3.Row
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('''CREATE TABLE IF NOT EXISTS upload_batches(
        id INTEGER PRIMARY KEY AUTOINCREMENT, members TEXT, state TEXT,
        created_at REAL, commit_id TEXT)''');db.commit()
    batch=db.execute("SELECT * FROM upload_batches WHERE state!='verified' ORDER BY id LIMIT 1").fetchone()
    if not batch:
        jobs=db.execute("SELECT * FROM jobs WHERE state='ready' ORDER BY ordinal LIMIT ?",(batch_size,)).fetchall()
        active=db.execute("SELECT count(*) FROM jobs WHERE state NOT IN ('ready','uploaded','failed','needs_reconciliation')").fetchone()[0]
        if not jobs or (len(jobs)<batch_size and active and time.time()-min(j['updated_at'] for j in jobs)<flush_seconds):return False
        members=[j['id'] for j in jobs]
        db.execute('BEGIN IMMEDIATE')
        db.execute('INSERT INTO upload_batches(members,state,created_at) VALUES (?,?,?)',(json.dumps(members),'pending',time.time()))
        for sid in members:db.execute("UPDATE jobs SET state='uploading' WHERE id=? AND state='ready'",(sid,))
        db.commit()
        batch=db.execute("SELECT * FROM upload_batches WHERE state='pending' ORDER BY id LIMIT 1").fetchone()
    members=json.loads(batch['members'])
    jobs=[db.execute('SELECT * FROM jobs WHERE id=?',(sid,)).fetchone() for sid in members]
    rows=[];paths={}
    for job in jobs:
        row,files=materialize(job,root);rows.append(row);paths.update(files)
    folder=root/'uploads';folder.mkdir(exist_ok=True)
    parquet=folder/f'batch-{batch["id"]:05d}.parquet'
    table=pa.Table.from_pylist(rows)
    features={field.name:{'dtype':str(field.type),'_type':'Value'} for field in table.schema}
    features['audio']={'_type':'Audio'}
    features['duration_seconds']={'dtype':'float64','_type':'Value'}
    for key in ['audio_bytes','credits_reserved']:features[key]={'dtype':'int64','_type':'Value'}
    table=table.replace_schema_metadata({b'huggingface':json.dumps({'info':{'features':features}}).encode()})
    pq.write_table(table,parquet,compression='zstd')
    paths[f'data/theme-based/{parquet.name}']=parquet
    api=HfApi()
    previous=api.dataset_info(REPO).sha
    remote={f.path:f.size for f in api.list_repo_tree(REPO,repo_type='dataset',revision=previous,recursive=True) if hasattr(f,'size')}
    final_names=set(remote)|set(paths)
    folders={name.rsplit('/',1)[0] for name in paths}
    for foldername in folders:
        assert sum(name.rsplit('/',1)[0]==foldername for name in final_names)<=9000
    count=db.execute("SELECT count(*) FROM jobs WHERE state='uploaded'").fetchone()[0]+len(jobs)
    target=json.loads(db.execute("SELECT value FROM meta WHERE key='target'").fetchone()[0])
    readme=folder/'README.md';readme.write_text(card(count,target));paths['README.md']=readme
    commit=api.create_commit(repo_id=REPO,repo_type='dataset',parent_commit=previous,
        operations=[CommitOperationAdd(path_in_repo=name,path_or_fileobj=str(file)) for name,file in paths.items()],
        commit_message=f'Add verified Lyria batch {batch["id"]:05d}: {len(jobs)} songs')
    remote={f.path:f.size for f in api.list_repo_tree(REPO,repo_type='dataset',revision=commit.oid,recursive=True) if hasattr(f,'size')}
    for name,file in paths.items():assert remote.get(name)==file.stat().st_size,f'Upload verification failed: {name}'
    db.execute('BEGIN IMMEDIATE')
    for sid in members:db.execute("UPDATE jobs SET state='uploaded',uploaded_at=?,updated_at=? WHERE id=?",(time.time(),time.time(),sid))
    db.execute("UPDATE upload_batches SET state='verified',commit_id=? WHERE id=?",(commit.oid,batch['id']));db.commit()
    # These are verified, recoverable HF copies. Keep all source databases and provenance.
    for name,file in paths.items():
        if name.endswith('/audio.m4a') or name.endswith('.parquet'):
            file.unlink(missing_ok=True)
    print(json.dumps({'uploaded':len(jobs),'batch':batch['id'],'commit':commit.oid}),flush=True)
    return True


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True)
    p.add_argument('--batch-size',type=int,default=10);p.add_argument('--flush-seconds',type=int,default=600)
    args=p.parse_args()
    while True:
        try:
            if not cycle(args.root,args.batch_size,args.flush_seconds):time.sleep(20)
        except Exception as error:
            print(json.dumps({'upload_delayed':type(error).__name__,'message':str(error)[:250]}),flush=True)
            time.sleep(60)
