# cover-ai

Python pipeline for the internal Flow Music website API: submit supplied lyrics, read generation events, download and validate returned audio, and upload audio plus metadata to Hugging Face.

## Live status

On 12 December 2026 the website accepted the Kalinka generation request and returned a job ID, but the result stream ended with `tool_call_failure: Error while streaming parts`. No newly generated audio was returned. HTTP 200 on submission is not successful generation. The pipeline records failure and never substitutes the existing player's unrelated song.

## Run

Python 3.10+ and `ffprobe` on PATH:

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m unittest -v
python cover_ai.py examples/kalinka.json --conversation-id YOUR_SESSION_UUID --upload teamsleeping/AI-Cover
```

Use a session ID from your Flow Music session URL. Website authentication uses your own session cookie in the `FLOWMUSIC_COOKIE` environment variable if required. Keep credentials local; never commit them or HAR captures. Audio downloads use a separate unauthenticated request. HF authentication uses the existing local login; the destination dataset must exist.

Generation is submitted once, without blind POST retries that could consume credits twice. Resume a saved job's event stream using `--resume-job SAVED_JOB_UUID` with the same arguments.

## Observed API

- `POST https://www.flowmusic.app/__api/producer/tool-call` with the `audio__create_song` tool, sound prompt, lyrics ID, title, conversation ID and `client_context.lyrics_id_map`.
- Submission returns `job_id`.
- `GET /__api/messages/{job_id}/stream?last_id=...` returns SSE. Errors stop the run; explicit audio URL fields in result payloads are collected.
- Audio is downloaded to temporary files, checked for truncation and validated using ffprobe, then checksummed with SHA-256.
- Audio and metadata upload to `songs/{job_id}/`. Remote file sizes are verified. No cookies, request headers or HAR captures are published.

These are undocumented website endpoints. The request contract and failure handling were observed live. Successful result shape, audio downloads and uploads still need end-to-end live confirmation when generation works. The client does not invent an unobserved lookup endpoint. Models, authentication requirements, credit costs and response shapes can change.

The sample uses original 1860 Kalinka lyrics by Ivan Larionov (1830–1889) for a new arrangement. It does not imitate a named performer's voice. Use supplied or otherwise permitted lyrics for additional jobs. No blanket license is asserted for generated audio or third-party lyrics.
