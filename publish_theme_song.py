#!/usr/bin/env python3
"""Validate and publish a new Flow output with its prompt and corpus provenance.

This command never submits generation requests and never needs Flow credentials.
It uses the machine's existing Hugging Face login for the requested upload.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from huggingface_hub import CommitOperationAdd, HfApi


def publish(args):
    clip = json.loads(args.clip.read_text())
    request = json.loads(args.request.read_text())
    assert clip['id'] == request['clip_id'], 'Unexpected output clip'
    assert clip['song_plan_id'] == request['song_plan_id'], 'Unexpected song plan'
    assert clip['duration']['status'] == 'completed', 'Generation is incomplete'
    url = urlsplit(clip['audio_url'])
    assert url.scheme == 'https' and url.hostname == 'media.flowmusic.app'
    assert url.path == f'/clips/{clip["id"]}.m4a', 'Unexpected audio location'

    source = None
    for file in sorted(args.corpus.glob('*.parquet')):
        for batch in pq.ParquetFile(file).iter_batches(batch_size=4096):
            source = next((r for r in batch.to_pylist()
                           if r['id'] == request['source_id']), None)
            if source:
                break
        if source:
            break
    assert source, 'Source lyric not found in the provided corpus'
    assert source['lyric_sha256'] == request['source_lyric_sha256']

    folder = args.output / clip['id']
    folder.mkdir(parents=True, exist_ok=True)
    audio = folder / 'audio.m4a'
    temporary = folder / 'audio.part'
    if not audio.exists():
        # Separate, unauthenticated CDN request; never forward login cookies.
        with requests.get(clip['audio_url'], stream=True, timeout=(30, 120)) as r:
            r.raise_for_status()
            expected = r.headers.get('Content-Length')
            with temporary.open('wb') as f:
                for block in r.iter_content(1024 * 1024):
                    f.write(block)
                    if f.tell() > 128 * 1024 * 1024:
                        raise ValueError('Unexpected audio size')
            if expected and temporary.stat().st_size != int(expected):
                raise ValueError('Incomplete audio download')
        temporary.replace(audio)

    probe = json.loads(subprocess.check_output([
        'ffprobe', '-v', 'error', '-show_format', '-show_streams',
        '-of', 'json', str(audio)], text=True))
    stream = next(s for s in probe['streams'] if s['codec_type'] == 'audio')
    duration = float(probe['format']['duration'])
    assert duration > 0 and abs(duration - float(clip['duration']['value'])) < 2
    raw = audio.read_bytes()
    generated = clip['lyrics']
    if isinstance(generated, dict):
        generated = generated.get('value', generated.get('text'))
    if isinstance(generated, dict):
        generated = generated.get('text')
    assert isinstance(generated, str), 'Generated lyrics were not returned'
    row = {
        'id': clip['id'], 'title': clip['title'],
        'language': source['language'], 'model': request['model'],
        'generation_method': 'original song from a non-quoting thematic brief',
        'prompt': request['prompt'], 'source_theme': request['source_theme'],
        'source_dataset': 'teamsleeping/Imagination-1M',
        'source_dataset_revision': request['source_dataset_revision'],
        'source_id': source['id'], 'source_song_title': source['song_name'],
        'source_artist': source['artist'], 'source_lyric_sha256': source['lyric_sha256'],
        'source_dataset_url': 'https://huggingface.co/datasets/teamsleeping/Imagination-1M',
        'source_lyrics': source['lyrics'],
        'source_language_method': source['language_method'],
        'source_lyrics_rights': source['lyrics_rights'],
        'generated_lyrics': generated, 'duration_seconds': duration,
        'sample_rate': int(stream['sample_rate']),
        'channels': stream['channels'], 'codec': stream['codec_name'],
        'audio_bytes': len(raw), 'audio_sha256': hashlib.sha256(raw).hexdigest(),
        'flow_song_url': f'https://www.flowmusic.app/song/{clip["id"]}',
        'song_plan_id': clip['song_plan_id'], 'operation_id': clip['op_id'],
        'created_at': clip['created_at'],
        'verified_at': datetime.now(timezone.utc).isoformat(),
        'credits_before': request['credits_before'],
        'credits_last_observed': request['credits_last_observed'],
        'credit_note': 'Observed balance; final billing may settle later.',
    }
    metadata = folder / 'metadata.json'
    metadata.write_text(json.dumps(row, ensure_ascii=False, indent=2) + '\n')
    (folder / 'prompt.txt').write_text(request['prompt'] + '\n')
    viewer_row = {**row, 'audio': {'path': 'audio.m4a', 'bytes': raw}}
    table = pa.Table.from_pylist([viewer_row])
    features = {k: {'dtype': str(field.type), '_type': 'Value'}
                for k, field in zip(table.column_names, table.schema)}
    for key in ('audio_bytes', 'sample_rate', 'channels', 'credits_before', 'credits_last_observed'):
        features[key] = {'dtype': 'int64', '_type': 'Value'}
    features['duration_seconds'] = {'dtype': 'float64', '_type': 'Value'}
    features['audio'] = {'_type': 'Audio'}
    table = table.replace_schema_metadata({
        b'huggingface': json.dumps({'info': {'features': features}}).encode()})
    parquet = folder / 'viewer.parquet'
    pq.write_table(table, parquet, compression='zstd')
    prefix = f'songs/{clip["id"]}'
    paths = {f'{prefix}/audio.m4a': audio,
             f'{prefix}/metadata.json': metadata,
             f'{prefix}/prompt.txt': folder / 'prompt.txt',
             f'data/theme-based/{clip["id"]}.parquet': parquet}
    api = HfApi()
    parent = api.dataset_info(args.repo).sha
    if args.card:
        paths['README.md'] = args.card
    result = api.create_commit(
        repo_id=args.repo, repo_type='dataset', parent_commit=parent,
        operations=[CommitOperationAdd(path_in_repo=p, path_or_fileobj=str(f))
                    for p, f in paths.items()],
        commit_message=f'Add verified theme-inspired song: {clip["title"]}')
    remote = {f.path: f.size for f in api.list_repo_tree(
        args.repo, repo_type='dataset', revision=result.oid, recursive=True)
        if hasattr(f, 'size')}
    for name, file in paths.items():
        assert remote.get(name) == file.stat().st_size, f'Upload mismatch: {name}'
    print(json.dumps({'status': 'uploaded_verified', 'clip_id': clip['id'],
                      'commit': result.oid, 'duration_seconds': duration,
                      'bytes': len(raw), 'sha256': row['audio_sha256']}, indent=2))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--clip', type=Path, required=True)
    parser.add_argument('--request', type=Path, required=True)
    parser.add_argument('--corpus', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--repo', default='teamsleeping/AI-Cover')
    parser.add_argument('--card', type=Path)
    publish(parser.parse_args())
