# tgtransfer

An asynchronous Telegram transfer bot built with **Pyrofork** (the Pyrogram-compatible client), MongoDB, and a separate bot interface. Link one or more Telegram user accounts, then use the bot to download messages from a source chat and re-upload them to one or more destinations.

The user-facing transfer workflow uses **Download and re-upload**.

## Features

- Private bot interface with transfer, account, job, settings, status, and statistics screens.
- User commands: `/start`, `/help`, `/transfer`, `/batch`, `/dw`, `/accounts`, `/status`, `/jobs`, `/settings`, `/stats`, `/cleanup`, `/skip`, and `/cancel`.
- Admin commands: `/authorize`, `/revoke`, and `/authorized_users`.
- Link Telegram accounts with a phone number, login code, and optional two-step verification password. Account sessions are encrypted before being stored in MongoDB.
- Select source chats using a public/private link, username, numeric chat ID, forwarded message, or the linked account's groups/channels where it is an owner or administrator. The chat browser removes duplicate chat entries.
- Select multiple destinations from browsable chats, the linked account's groups/channels, saved destinations, or manual IDs.
- One-time transfer wizard with a message range, strict message-type filter, caption and thumbnail options, duplicate protection, review, scheduling, and saved-job support.
- Strict filters: Everything, Media, Photos, Videos (including GIF animations), Documents, or Text. Service messages and other message types are excluded when they do not match the selected filter.
- Saved HTML custom captions, with controls to keep or remove the source caption. Thumbnail choices are preserve the source cover/thumbnail (with a random sharp-frame fallback), the video's first frame, or a random sharp frame. Source images are converted to JPEG thumbnails within Telegram's size limits. FFmpeg is bundled through the `imageio-ffmpeg` dependency; a system FFmpeg installation is also supported. Existing saved jobs keep their thumbnail settings.
- Album grouping, retry and file-reference refresh handling, bounded message-fetch windows, sequential downloads, and parallel chunk uploads for large files.
- A shared progress card for active tasks with Previous/Next navigation, task details, skipped-item reasons, per-task pause/resume/skip/stop controls, refresh, and Pause All/Resume All when multiple tasks are active.
- Saved jobs can be viewed, edited, run immediately, enabled/disabled, deleted, or scheduled once, daily, or weekly.
- Task history, restart recovery checkpoints, FloodWait handling, instance locking, graceful shutdown, an HTTP health endpoint, and optional batched log forwarding to Telegram.

## Requirements

- Python 3.10 or newer
- MongoDB 5 or newer
- Telegram API credentials from <https://my.telegram.org/apps>
- A bot token from [@BotFather](https://t.me/BotFather)
- At least one Telegram user account to link

This project uses Pyrofork rather than Telethon. Pyrogram session strings and Telethon sessions are not interchangeable; linked accounts must authenticate again when moving between the two projects.

## Installation

### Windows PowerShell

Run these commands from the `pyro-forward` project folder:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -U pip
python -m pip install -r requirements.txt
.\.venv\Scripts\Activate.ps1
python -m pip install -U pip
python -m pip install -r requirements.txt
```

Create or edit the project's `.env` file and fill in the required values. To install the optional test dependencies as well, use:

```powershell
python -m pip install -e ".[test]"
```

### Linux / macOS

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -U pip
python -m pip install -r requirements.txt
```

For development and tests, install `python -m pip install -e ".[test]"`.

### Session encryption key

Generate a Fernet key once:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Put it in `SESSION_ENCRYPTION_KEY` in `.env`, or store it in a protected file and set `SESSION_KEY_FILE`. Keep backups of the key separately from MongoDB. If the key is lost, encrypted account sessions in MongoDB cannot be decrypted and accounts need to be linked again.

Never commit `.env`, session keys, bot tokens, login codes, or passwords.

## Configuration

`.env.example` contains the full configuration template. The main settings are:

| Variable | Purpose |
| --- | --- |
| `API_ID`, `API_HASH` | Telegram application credentials |
| `BOT_TOKEN` | Bot token from @BotFather |
| `MONGO_URI`, `MONGO_DB` | MongoDB connection and database name |
| `SESSION_ENCRYPTION_KEY` or `SESSION_KEY_FILE` | Encryption key for linked account sessions |
| `ADMIN_IDS` | Comma-separated Telegram user IDs for bot administrators |
| `CONTACT_URL` | Contact button shown to unauthorized users |
| `DOWNLOAD_DIR` | Temporary media folder; paths are restricted to this project directory |
| `FETCH_WINDOW`, `METADATA_CONCURRENCY` | Message-fetch window size and metadata request concurrency |
| `DOWNLOAD_PARALLEL_MIN`, `DOWNLOAD_PARALLEL_WORKERS` | Download chunk threshold and worker count (default 8, maximum 16) |
| `DOWNLOAD_PREFETCH_WORKERS` | Background file downloads per transfer (default 10, range 1–10) |
| `DOWNLOAD_SPECULATIVE_RETRIES` | Retry a slow in-flight chunk in parallel before it times out (default `false`, avoids duplicate requests) |
| `DOWNLOAD_STRAGGLER_DELAY`, `DOWNLOAD_RECOVERY_RETRY_DELAY` | Initial/subsequent slow-chunk retry delay in seconds (defaults 8/5; range 1–900) |
| `UPLOAD_PARALLEL_WORKERS` | Concurrent upload chunks, shared per account (effective cap: 16) |
| `UPLOAD_PARALLEL_CONNECTIONS` | Media connections per file (1–4, default 4) |
| `CHUNK_PART_SIZE`, `CHUNK_OPERATION_TIMEOUT`, `CHUNK_STALL_TIMEOUT` | Chunk transfer size and overall download stall timeout (900 seconds / 15 minutes by default) |
| `DOWNLOAD_REQUEST_TIMEOUT` | Maximum time for one pooled `GetFile` request before it fails and can be retried (default 30 seconds; range 1–900) |
| `PROGRESS_EDIT_INTERVAL`, `FLOODWAIT_MARGIN` | Progress update pacing and FloodWait handling |
| `SCHEDULER_INTERVAL` | Scheduler tick interval |
| `LOG_LEVEL`, `LOG_FILE`, `LOG_CHANNEL_ID` | Console/file logging and optional Telegram log forwarding |

The sample config sets `DOWNLOAD_DIR=temp`, so downloaded media is stored under `pyro-forward/temp` instead of the operating system's temporary directory. Temporary files are removed after processing; leftovers from an abrupt stop can be cleaned after confirming no transfer is running.

Downloads use a strict account-wide window of 16 parallel 1 MiB requests, shared fairly between background files. Media under 10 MiB use Pyrofork's normal downloader. A request can remain in flight for up to 15 minutes before retrying, so transient Telegram slowness does not create duplicate recovery traffic. Upload concurrency is capped at 16 in code. Local uploads from 1 MiB use concurrent 512 KiB chunks distributed over up to four media connections. The configured in-flight chunk limit is shared across concurrent uploads on the same account. Every chunk must be acknowledged before the upload finishes, and files up to 10 MiB retain Telegram's required MD5 checksum. Tiny files, file-like inputs, and missing-part repairs use Pyrofork. Raising upload concurrency values above 16 has no effect. This project does not expose a separate `UPLOAD_PARALLEL_MIN` setting. New transfers default to no delay between messages; existing saved jobs retain their selected delay. Upload completion logs include the measured average data-transfer rate; additional connections improve parallelism but do not guarantee a particular Telegram upload speed.

## Run locally

Start MongoDB, activate the virtual environment, and run from the project folder:

```powershell
python -m tgtransfer
```

The equivalent command works on Linux/macOS. After installing the package in editable mode, the `tgtransfer` command is also available.

On startup the application acquires the process lock, connects to MongoDB, starts the bot and linked account clients, initializes the scheduler, starts the health endpoint, and checks for unfinished runs. Run only one process for a given bot token and linked account session.

## How transfers work

1. Choose a linked account, source chat, destination chat or chats, and the start/end message links for a one-time transfer.
2. Select the message filter and transfer options. The bot downloads each eligible item from the source and uploads it to the selected destinations.
3. Review and start the transfer, save it as a reusable job, or schedule it.
4. Follow the progress card. Use Task details to inspect skipped or failed messages and their recorded reasons.

Menus and setup reuse their current message as you navigate. If Telegram temporarily rejects an update, the visible setup and its input state stay available. Completing setup replaces it with a confirmation. Use `/start` to return to the main menu, `/status` to check transfers while entering setup information, or `/cancel` to cancel setup. **Close** explicitly dismisses the current menu or setup.

The progress card shows current fetching, downloading, and uploading activity where applicable. Download and upload progress are separate; completed stages remain marked complete. A downloaded item and its thumbnail are reused across destinations and upload retries, then removed after the item finishes. Download/re-upload runs, including `/batch`, use up to five background file downloads while a single uploader sends items in source order. Later files may finish downloading first, but wait for earlier items to complete or be recorded as failed/skipped. Albums stay together and reply mappings are committed in order.

Lookahead is bounded to five upcoming media files plus the current item or album. The five-download worker limit is shared across the transfer's background downloads; chunks within each file use the configured parallel chunk limit. Pause prevents new downloads and uploads until resumed; already running downloads may finish. Skip cancels only the current item/album, and Stop/shutdown cancels all background work. Temporary files and partial-download state are cleaned up as before. Thumbnail preparation and caption settings are preserved. Copy/forward paths retain their existing behavior.

Each download uses up to 16 chunk workers, further limited by the configured setting and available chunks. A 12.4 MiB file has only 13 one-MiB chunks, so it cannot use all 16 requests; a file of at least 16 MiB can. Downloads to foreign data centers reuse the authorized connections for subsequent files. Connections close when the linked client stops and are replaced on retry. CDN redirects use Pyrofork's existing download path to retain its decryption and hash verification.

The pooled downloader schedules missing chunks across the active file's workers. Every 10 seconds, `Download progress` reports recent throughput and each connection's active requests and latency. These measurements help distinguish slow or stalled requests from changes in the progress card's instantaneous speed.

Speculative duplicate requests for slow chunks are disabled by default (`DOWNLOAD_SPECULATIVE_RETRIES=false`). The downloader still starts chunks immediately and reconnects/retries when an RPC actually fails or reaches its configured hard timeout. Set `DOWNLOAD_SPECULATIVE_RETRIES=true` to enable parallel recovery of slow in-flight chunks; `DOWNLOAD_STRAGGLER_DELAY` and `DOWNLOAD_RECOVERY_RETRY_DELAY` then control the initial and subsequent retry thresholds (8 and 5 seconds by default). Recovery is bounded to three attempts per chunk. Time spent waiting for an account request slot does not count as a network stall. Logs include the chunk ID, attempt number, exact remaining chunks/bytes, and percentage.

Download logs include connection startup time and total download duration/average. The start line shows both `stall_timeout` and `request_timeout`: `CHUNK_STALL_TIMEOUT` limits how long a chunk read can wait, while `DOWNLOAD_REQUEST_TIMEOUT` independently caps one pooled Pyrofork `GetFile` RPC (30 seconds by default). When a request times out or has a transient network error, only that chunk is retried on another connection; other active chunks continue. This prevents a single unresponsive request from holding up its 16-chunk batch for the full 15-minute stall timeout. Upload completion logs retain the data-transfer duration/average and additionally show setup time and total duration/average, making comparisons that include connection setup possible.

If a pooled download is interrupted, completed 1 MiB chunks are retained and only missing chunks are requested after reconnecting. Up to three consecutive reconnect attempts without progress are made before using the task's retry policy; subsequent task retries also retain partial bytes. Telegram waits and refreshed file references preserve completed chunks when the media ID, variant, and size match. Logs show the exception type, reason, completed bytes, and `resumed_bytes`; task-level retries use `Download resumed` when partial data is available. Partial-download state is held in memory for the running bot process. Bot restarts recover at the existing message checkpoint, rather than trusting incomplete files without their chunk state. Partial files and state are removed when the item completes, fails permanently, is skipped, or is cancelled.

Protected or expired media references can prevent Telegram from sending an already-fetched media object. The engine refreshes the source message/reference and retries where possible. Some media can still be unavailable, such as deleted or self-destructing content; those items are reported in the task details and final summary.

## Save directly to your Saved Messages

Choose your linked Telegram account in `/accounts` first. These commands use download and re-upload, with **Saved Messages** as the default destination. Source captions and thumbnail preservation are enabled by default and can be changed in `/settings`. The linked account must already be a member of the source group/channel; otherwise the bot shows an error. Each invocation is an explicit save request; repeating a command creates another copy rather than sharing the normal wizard's deduplication state.

- `/batch`: first choose **Yes** or **No** to using another destination. **No** uses your linked account's Saved Messages. **Yes** asks for a numeric destination ID (for example `-1001234567890`) and checks that the account can upload there; this replaces Saved Messages for that batch. The bot then asks for the **start message**, followed by the **end message**. Send original message links or identifiable forwarded source messages. Both endpoints must exist in the same source, and the end must be at or after the start. The entire inclusive range is downloaded and re-uploaded to the selected destination.
- `/dw https://t.me/channel/123`: download and re-upload only the linked message to Saved Messages. Private links such as `https://t.me/c/1234567890/123` and topic message links are supported when the linked account has access.

In `/batch` setup, an accepted start message sends a new end-message prompt and removes the previous start prompt. An accepted end message sends a new transfer card and removes the end prompt. Each replacement is sent before the previous prompt is removed; if sending fails, the existing prompt and setup step remain available for retry.

Each command has its own compact card: **Trying to download → Downloading + bar → Uploading + bar → final result**. The card shows the filename, original message link, transferred bytes, percentage, speed, elapsed time, and estimated remaining time when a speed is available. The upload stage replaces the download stage, and the result edits the same message. Completed uploads confirm their destination; completed batches show the processed count and a `/batch` hint. **Stop** cancels that run; `/cancel` cancels a pending batch setup. These cards are separate from the normal transfer wizard and shared progress card. Their workflow and card IDs are saved for restart recovery.

Open `/settings` → **Batch / DW settings** to set the starting caption and thumbnail choices for `/batch` and `/dw`: **Keep source; random fallback**, **First frame**, or **Random sharp frame**. Each command then asks you to confirm or change those choices for that run; run-specific changes do not alter your saved defaults. Each settings click updates the same settings screen. Keep original caption is On by default; Use saved caption is Off. With both caption switches On, the saved text is appended below the original. With both Off, captions are removed. Set the saved text using **Custom caption** in the main settings menu; it supports HTML formatting. Enabling Use saved caption requires saved text. Existing saved caption modes are retained.

The default preserves a source cover/thumbnail; if neither can be used, FFmpeg samples five random video positions and uses a sharpness score to prefer the clearest frame. You can instead always use the first frame or choose a sharp frame from random positions. This sharpness check is local and does not guarantee a clear image if the video itself has no sharp frames. These choices apply to both commands, including batches with a custom destination, and are saved with each new run; queued, active, and recovered runs retain their original options. Normal transfer wizard options are independent.

Active `/batch` and `/dw` cards have **Refresh** on the left and **Stop** on the right. Refresh immediately displays the latest transfer progress on the same card. Both buttons are removed when the run finishes.

## Settings and saved jobs

Settings include the default delay between messages, retry count, saved HTML custom caption, and Task History. Custom captions accept the supported HTML formatting tags shown by the bot; a saved caption is applied only when enabled in the transfer setup. The setup controls whether to preserve the source caption alongside it.

Jobs store reusable transfer configuration. From a job's detail screen, you can edit it, run it, enable/disable it, or delete it. Scheduled runs use the configured timezone for display and UTC internally.

## Health checks and hosting

The application is a single long-running worker. Configure one replica and provide the environment values above. Use persistent MongoDB storage for application state. `DOWNLOAD_DIR` and log files need a persistent volume only if you want temporary media or local logs to survive a restart.

The HTTP health service uses `HEALTH_PORT` when set, then the platform-provided `PORT`, and otherwise defaults to `8080`:

```text
/health
/ready
/healthz
```

Set `HEALTH_HOST=0.0.0.0` and expose `HEALTH_PORT` on a hosting platform. The instance lock only protects processes sharing the same filesystem; do not run multiple replicas with the same bot and account sessions unless you add a distributed lock.

Example systemd service:

```ini
[Unit]
Description=tgtransfer Telegram bot
After=network-online.target mongod.service

[Service]
WorkingDirectory=/opt/tgtransfer/pyro-forward
EnvironmentFile=/opt/tgtransfer/pyro-forward/.env
ExecStart=/opt/tgtransfer/pyro-forward/.venv/bin/python -m tgtransfer
Restart=always
RestartSec=10
User=tgtransfer
Group=tgtransfer

[Install]
WantedBy=multi-user.target
```

## Recovery and backups

MongoDB stores account records, jobs, runs, task checkpoints, deduplication data, message mappings, and cooldown state. Back up MongoDB and the session encryption key independently. A MongoDB backup without its matching key cannot restore linked account sessions.

Example backup commands:

```bash
mongodump --uri="$MONGO_URI" --db="$MONGO_DB" --archive=tgtransfer.archive --gzip
mongorestore --uri="$MONGO_URI" --archive=tgtransfer.archive --gzip
```

When a process restarts, unfinished runs are recovered from saved checkpoints. Telegram does not provide an exactly-once send guarantee if a process stops after a destination accepted a message but before that send is recorded in MongoDB; recovery can therefore have an ambiguity around the last in-flight item.

## Tests

The offline test suite uses fake Telegram clients and sinks with an in-memory Mongo-compatible database. Real Telegram credentials are not required.

```powershell
python -m pip install -e ".[test]"
python -m pytest -q
```

The tests cover transfer filtering and captions, chunk transfers, albums, retries and source-reference refresh, controls and progress cards, FloodWait handling, scheduling, recovery, and wizard flows.

## Troubleshooting

- **Configuration error at startup:** check required values in `.env`, especially Telegram credentials, MongoDB URI, and the session encryption key.
- **Another instance is running:** stop the other process first. Remove a stale lock file only after confirming the bot is no longer running.
- **Groups/channels are missing from “My groups/channels”:** verify the selected linked account is an owner or administrator and has access to the chat.
- **FloodWait:** affected work waits for Telegram's cooldown. Avoid restarting repeatedly to bypass it; use `/status` or `/start` when Telegram accepts the request.
- **Slow or stalled large-file transfer:** check free space in `DOWNLOAD_DIR`, network stability, and worker/chunk settings. Reducing concurrency can help on unstable networks.
- **Recovery or duplicate uncertainty after a crash:** check task details and the last committed message in the run state; the destination may have accepted the final in-flight send before the checkpoint was saved.
