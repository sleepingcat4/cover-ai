# AI-Cover

**Sleeping AI · New music, traceable ideas.**

A resumable pipeline that turns the broad themes of provided lyrics into original Lyria 4 songs, validates the returned audio, and publishes it with prompt and source provenance.

[Listen to the dataset](https://huggingface.co/datasets/teamsleeping/AI-Cover) · [Sleeping AI](https://www.sleeping-ai.com/)

## How it works

1. Select unique lyrics from the provided local Imagination release, balancing languages where enough distinct inputs exist.
2. Estimate broad themes with a multilingual text encoder and construct a non-quoting production brief. The estimates are automatic and may be less reliable for rare languages.
3. Run Flow's song-plan and Lyria generation tools through the user's authenticated browser. Authentication stays inside Flow's own browser SDK.
4. Save request identifiers before advancing. Interrupted or failed requests are recorded and skipped without automatically repeating a paid submission; the queue continues with the next unique input. Receipts and conservative credit reservations are retained for audit. Provider rate limits still trigger a cooldown, and login, credit-budget and storage checks remain active.
5. Download only the new clip returned by that request, validate it with `ffprobe`, and record its checksum.
6. Upload batches of 10 songs, or flush a smaller batch after 10 minutes. Verify remote file sizes before marking a batch complete. Verified local audio caches can then be removed; source databases and provenance are retained.

Each row contains the exact generation prompt, generated lyrics and audio, source title and artist, original source lyrics, language label, source ID and hash, analysis method, model, timestamps and audio checksum. Full source text is published only for the explicitly authorized corpus and destination. Source rights remain unchanged; no blanket license is asserted.

## Components

- `prepare_batch.py`: deterministic selection, language quotas and thematic briefs.
- `batch_server.py`: SQLite queue, credit reservations, concurrency limits and an origin-restricted loopback bridge.
- `browser_batch.js`: authenticated generation and result retrieval. It submits each paid step once and safely reconnects to existing result streams.
- `batch_upload.py`: durable upload outbox, audio validation, HF verification and recoverable cache cleanup.
- `mac_relay.py`: reconnecting SSH tunnel and an idle-sleep guard while the browser works.
- `publish_theme_song.py`: publish a single already-generated clip with its prompt and authorized source provenance.

The Telegram monitor receives aggregate counts only: preparation, generated/uploaded totals, active jobs, failures, reported credits and ETA. It receives no lyrics, cookies or access tokens.

## Run

Python 3.10+, `ffprobe`, an existing HF login on the processing server, and an authenticated Flow browser session are required.

```sh
pip install -r requirements.txt
python -m unittest -v test_batch test_cover_ai
python prepare_batch.py --root /path/to/state --corpus /path/to/combined-parquet --target 1990
python batch_server.py --root /path/to/state
python batch_upload.py --root /path/to/state --batch-size 10
```

The active release includes an already-uploaded pilot. To reproduce this particular selection, provide its verified request manifest as `pilot-request.json` in the state directory. Adapt the pilot constants for a separate experiment.

On the Mac:

```sh
AICOVER_SSH_HOST=user@your-server python mac_relay.py
```

Open the intended Flow session and load the prepared local worker from its console:

```js
fetch('http://127.0.0.1:19451/bootstrap.js')
  .then(r => r.text())
  .then(code => (0, eval)(code));
```

Chrome may request local-device connection permission. Keep the Flow tab and Mac running while generation is active. The server continues verification and uploads independently. The batch stops claiming new work when its credit allowance is reserved, after repeated provider failures, or when an interrupted submission needs reconciliation. Reported credit balances may settle later; reservations are conservative estimates, not billing receipts.

The internal Flow API and webpack SDK module can change. This is a tested integration with the observed website version, not an official Flow API client. Older experimental clients remain in the repository as historical work and are not the current generation path.
