#!/usr/bin/env python3
"""Select unique, language-balanced provided lyrics and derive thematic briefs."""
import argparse
from collections import Counter
import hashlib
import heapq
import json
from pathlib import Path
import sqlite3
import time

import langcodes
import numpy as np
import onnxruntime as ort
import pyarrow.parquet as pq
from huggingface_hub import hf_hub_download, HfApi
from tokenizers import Tokenizer

THEMES = [
 'romantic affection and the courage to express feelings',
 'heartbreak, separation and learning to let go',
 'longing for someone far away and hoping to reunite',
 'finding self confidence and embracing personal identity',
 'grief, remembrance and carrying love after loss',
 'friendship, loyalty and supporting each other',
 'resilience, recovery and hope after difficult times',
 'joy, celebration and enjoying a shared moment',
 'adventure, travel and discovering unfamiliar places',
 'quiet introspection and trying to understand oneself',
 'faith, spirituality and searching for meaning',
 'social injustice, inequality and the wish for change',
 'everyday work, responsibility and the pressure of life',
 'nostalgia for childhood and treasured memories',
 'anxiety, vulnerability and seeking reassurance',
 'time passing and choosing how to live freely',
 'sleeplessness, restless thoughts and the atmosphere of night',
 'mortality and appreciating the fragility of life',
 'nature, seasons and feeling connected to the landscape',
 'betrayal, mistrust and rebuilding emotional boundaries',
 'home, family and a sense of belonging',
 'ambition, perseverance and pursuing a distant dream',
 'dancing, music and the excitement of a lively gathering',
 'romantic attraction, tenderness and emotional intimacy',
 'anger, resistance and refusing to be controlled',
 'escape, freedom and beginning again',
 'loneliness and the desire for human connection',
 'gratitude and recognising the beauty of ordinary life',
 'an imaginative story with contrasting characters and emotions',
 'conflicted emotions and a relationship at a turning point',
]
STYLES = [
 'intimate acoustic chamber pop; fingerpicked guitar, warm piano, brushed drums, 88 BPM',
 'warm soul pop; electric piano, rounded bass, restrained drums, 92 BPM',
 'cinematic folk pop; acoustic strings, subtle percussion, broad dynamic arc, 84 BPM',
 'dreamy electronic pop; soft synthesizers, melodic bass, crisp light drums, 104 BPM',
 'uplifting indie pop; clean guitars, melodic keyboard, live drums, 112 BPM',
 'reflective piano ballad; piano, subtle strings, sparse percussion, 76 BPM',
 'rhythmic acoustic pop; nylon guitar, hand percussion, warm bass, 100 BPM',
 'atmospheric downtempo; textured synthesizers, organic percussion, 86 BPM',
]
PILOT_SOURCE = 'lrclib:308162'
PILOT_CLIP = 'd2fa7c40-e16d-4e6c-9b3a-be75d0553666'


def quotas(counts, target):
    result = {k: 0 for k in sorted(counts)}
    while sum(result.values()) < min(target, sum(counts.values())):
        for language in result:
            if result[language] < counts[language]:
                result[language] += 1
                if sum(result.values()) == target:
                    return result
    return result


def select(corpus, target):
    files = sorted(corpus.glob('*.parquet'))
    counts = Counter()
    for file in files:
        counts.update(pq.read_table(file, columns=['language'])['language'].to_pylist())
    limits = quotas(counts, target)
    heaps = {language: [] for language in limits}
    seen = set()
    pilot = None
    for file in files:
        for batch in pq.ParquetFile(file).iter_batches(batch_size=2048):
            for row in batch.to_pylist():
                sha = row['lyric_sha256']
                if not row['lyrics'] or sha in seen:
                    continue
                seen.add(sha)
                if row['id'] == PILOT_SOURCE:
                    pilot = row
                    continue
                n = limits[row['language']] - (1 if row['language'] == 'en' else 0)
                if n <= 0:
                    continue
                heap = heaps[row['language']]
                value = (row['quality_score'], sha, row)
                if len(heap) < n:
                    heapq.heappush(heap, value)
                elif value[:2] > heap[0][:2]:
                    heapq.heapreplace(heap, value)
        print(json.dumps({'stage':'selecting','shards_finished':files.index(file)+1,
                          'shards_total':len(files)}), flush=True)
    assert pilot, 'The uploaded pilot source must be preserved'
    queues = {k: [r for _, _, r in sorted(v, reverse=True)] for k, v in heaps.items()}
    priority = ['ru', 'tr', 'zh', 'ja', 'en', 'de', 'fr', 'es', 'ro', 'ko', 'pt', 'it']
    languages = [x for x in priority if x in queues] + [x for x in queues if x not in priority]
    result = [pilot]
    while any(queues.values()):
        for language in languages:
            if queues[language]:
                result.append(queues[language].pop(0))
    assert len({r['lyric_sha256'] for r in result}) == len(result)
    return result, limits


class Encoder:
    def __init__(self):
        repo = 'Xenova/multilingual-e5-small'
        self.revision = HfApi().model_info(repo).sha
        model = hf_hub_download(repo, 'onnx/model_quantized.onnx', revision=self.revision)
        tokenizer = hf_hub_download(repo, 'tokenizer.json', revision=self.revision)
        config = json.loads(Path(tokenizer).read_text())
        config['truncation'] = {'direction':'Right','max_length':384,'strategy':'LongestFirst','stride':0}
        config['padding'] = {'strategy':'BatchLongest','direction':'Right','pad_to_multiple_of':None,
                             'pad_id':0,'pad_type_id':0,'pad_token':'[PAD]'}
        self.tokenizer = Tokenizer.from_str(json.dumps(config))
        if hasattr(self.tokenizer,'compile'):
            self.tokenizer = self.tokenizer.compile()
        options = ort.SessionOptions()
        options.intra_op_num_threads = 2
        options.inter_op_num_threads = 1
        self.session = ort.InferenceSession(model, options, providers=['CPUExecutionProvider'])
        self.inputs = {x.name for x in self.session.get_inputs()}
        self.themes = self.encode(['query: A song about '+t for t in THEMES])

    def encode(self, texts):
        all_vectors = []
        for start in range(0, len(texts), 8):
            enc = self.tokenizer.encode_batch(texts[start:start+8])
            mask = np.array([x.attention_mask for x in enc], dtype=np.int64)
            feed = {'input_ids':np.array([x.ids for x in enc],dtype=np.int64),
                    'attention_mask':mask,
                    'token_type_ids':np.array([x.type_ids for x in enc],dtype=np.int64)}
            out = self.session.run(None, {k:v for k,v in feed.items() if k in self.inputs})[0]
            pooled = (out * mask[...,None]).sum(1) / mask.sum(1,keepdims=True)
            pooled /= np.linalg.norm(pooled,axis=1,keepdims=True).clip(min=1e-12)
            all_vectors.extend(pooled)
        return np.array(all_vectors)

    def describe(self, text):
        # Analyse windows from across the lyric; preserve the complete input separately.
        if len(text) > 4500:
            windows = [text[:1600], text[max(0,len(text)//2-800):len(text)//2+800], text[-1600:]]
        else:
            windows = [text]
        vector = self.encode(['query: '+x for x in windows]).mean(0)
        vector /= np.linalg.norm(vector)
        scores = self.themes @ vector
        indices = np.argsort(scores)[-2:][::-1]
        return [THEMES[i] for i in indices], [float(scores[i]) for i in indices]


def main(args):
    args.root.mkdir(parents=True,exist_ok=True)
    selected_file = args.root/'selected.jsonl'
    if selected_file.exists():
        selected = [json.loads(x) for x in selected_file.read_text().splitlines()]
        limits = dict(Counter(r['language'] for r in selected))
    else:
        selected, limits = select(args.corpus, args.target)
        selected_file.write_text(''.join(json.dumps(r,ensure_ascii=False)+'\n' for r in selected))
        selected_file.chmod(0o600)
    db = sqlite3.connect(args.root/'batch.sqlite')
    db.execute('PRAGMA journal_mode=WAL')
    db.executescript('''
      CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY, ordinal INTEGER UNIQUE, language TEXT,
        lyric_hash TEXT UNIQUE, source TEXT, prompt TEXT, analysis TEXT,
        state TEXT, plan_call_id TEXT, plan_job_id TEXT, song_plan_id TEXT,
        render_call_id TEXT, render_job_id TEXT, clip_id TEXT UNIQUE,
        clip TEXT, error TEXT, claimed_at REAL, updated_at REAL,
        uploaded_at REAL, reserved_credits INTEGER DEFAULT 0);
      CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY,value TEXT);
    ''')
    defaults = {'phase':'preparing_prompts','target':len(selected),'budget':9950,
                'initial_balance':9950,'latest_balance':9950,'attempt_limit':1990,
                'concurrency':4,'consecutive_failures':0,'started_at':time.time(),
                'language_quotas':limits,'max_seconds':300}
    for key,value in defaults.items():
        db.execute('INSERT OR IGNORE INTO meta VALUES (?,?)',(key,json.dumps(value)))
    db.commit()
    encoder = Encoder()
    for ordinal,row in enumerate(selected):
        if db.execute('SELECT 1 FROM jobs WHERE id=?',(row['id'],)).fetchone():
            continue
        themes,scores = encoder.describe(row['lyrics'])
        try:
            language = langcodes.Language.get(row['language']).display_name('en')
        except Exception:
            language = row['language']
        # fastText's Wikipedia-derived `als` label is Alemannic, not ISO 639-3 Tosk Albanian.
        if row['language']=='als':language='Alemannic German (Swiss German)'
        style = STYLES[int(row['lyric_sha256'][:8],16)%len(STYLES)]
        title = 'Imagination '+row['language'].upper()+' '+row['id'].split(':')[-1]
        prompt = (f'Create a fully original song. Title: {title}. Sing in {language} '
                  f'(language label {row["language"]}). Broad themes: {themes[0]}; {themes[1]}. '
                  f'Production: {style}; expressive natural vocals, around two minutes, '
                  'a clear verse/chorus structure, a contrasting bridge and a resolved ending. '
                  'Write entirely new lyrics and invent all wording, imagery, melodies, hooks '
                  'and arrangements from scratch. Do not quote, translate, paraphrase or '
                  'recreate any existing song, and do not imitate any named artist or recording.')
        analysis = {'method':'multilingual embedding similarity to a fixed broad-theme catalogue',
                    'model':'Xenova/multilingual-e5-small','revision':encoder.revision,
                    'themes':themes,'similarities':scores,
                    'note':'Automatic thematic estimates, not calibrated confidence; rare languages may be less reliable.'}
        pilot = row['id']==PILOT_SOURCE
        if pilot:
            verified = json.loads((args.root/'pilot-request.json').read_text())
            prompt = verified['prompt']
            analysis = {'method':'manually written thematic brief', 'themes':[verified['source_theme']]}
        db.execute('''INSERT INTO jobs(id,ordinal,language,lyric_hash,source,prompt,analysis,
                    state,clip_id,updated_at,uploaded_at,reserved_credits)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
                   (row['id'],ordinal,row['language'],row['lyric_sha256'],json.dumps(row,ensure_ascii=False),
                    prompt,json.dumps(analysis,ensure_ascii=False),'uploaded' if pilot else 'queued',
                    PILOT_CLIP if pilot else None,time.time(),time.time() if pilot else None,5 if pilot else 0))
        db.commit()
        if ordinal%20==0:
            print(json.dumps({'stage':'analysing_lyrics','prepared':ordinal+1,'target':len(selected)}),flush=True)
    db.execute('INSERT OR REPLACE INTO meta VALUES (?,?)',('phase',json.dumps('ready')))
    db.commit()
    print(json.dumps({'stage':'ready','target':len(selected),'languages':len(limits),'quotas':limits}),flush=True)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',type=Path,required=True)
    p.add_argument('--corpus',type=Path,required=True)
    p.add_argument('--target',type=int,default=1990)
    main(p.parse_args())
