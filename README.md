# qq-tg-bridge

`qq-tg-bridge` archives QQ group messages from an external OneBot 11 gateway into a local SQLite database and mirrors them to a Telegram Bot API supergroup, with opt-in Telegram-to-QQ forwarding.

## Architecture

The split runtime is driven by `split_bridge.py` as two separate processes:

- `split_bridge.py receive` holds the exclusive SQLite writer lock (`state/writer.lock`), connects to the OneBot 11 forward WebSocket gateway, archives incoming messages and media originals, tracks receive gaps, runs history backfill scans, and executes outbound QQ sends when reverse routing is enabled.
- `split_bridge.py send` never opens the SQLite database. It connects to the receiver over a `0600` Unix socket (`state/delivery.sock`) to claim, start, and confirm Telegram delivery jobs, then calls the Telegram Bot API. When reverse routing is enabled, it also polls Telegram `getUpdates` and submits batches to the receiver over `state/reverse.sock`.

Either side can be stopped and restarted independently. The receiver continues archiving while the sender is down, and unconfirmed delivery leases are recovered on restart. `bridge.py` is the older single-process entry point; it accepts `qq_to_tg` routes only and does not expose the split delivery or operator IPC sockets.

## Features

- Local SQLite archive in WAL mode (`synchronous = FULL`, `foreign_keys = ON`) with deduplication on `(group_id, qq_message_id)` and FTS5 trigram full-text search (falling back to escaped `LIKE` when the trigram tokenizer is unavailable).
- Durable outbox with live and history priorities, job dependencies, leases, exponential backoff retries, per-bot and per-chat cooldowns and pauses, and dead-letter tracking.
- Original media files stored outside SQLite under `media/sha256/<prefix>/<sha256>` with SHA-256 deduplication, per-type byte limits, and disk quota enforcement.
- Per-group routing (`[[routes]]`) with per-route direction (`qq_to_tg`, `tg_to_qq`, or `both`), optional separate Telegram forum topics for live and history delivery, and and explicit Telegram user ID allowlists for reverse forwarding (`tg_allowed_user_ids = ["*"]` forwards every human sender in the group while still dropping bots).
- Conservative gap recording in `qq_receive_gaps` for startup, collector restarts, OneBot disconnects, offline heartbeats, and unconfirmed feed timeouts, plus bounded `get_group_msg_history` scans and optional local-only gap repair.
- Structured handling of QQ replies, group recall notices (annotated in Telegram while retaining the archived original), bounded text summaries of rich cards, and opt-in bounded expansion of merged forwards (`get_forward_msg`).
- Companion CLIs for history backfill (`backfill.py`), delivery inspection and recovery (`egress_ops.py`), local read-only archive queries (`archive_query.py`), and GPG-encrypted snapshot creation, verification, restore, and orphan cleanup (`archive_backup.py`).

## Requirements

Python 3.11 or newer and `aiohttp>=3.9` (the single runtime dependency, listed in `requirements.txt`). The QQ side requires an external OneBot 11 gateway over forward WebSocket (developed against LLBot). The Telegram side requires a bot in a private supergroup, optionally with forum topics. Linux is required for the delivery paths this project was built around: `SO_PEERCRED` peer authentication on the internal sockets, `/proc/self/fd` path pinning, `renameat2` for exclusive publication, an abstract Unix address for poller ownership, and Landlock read-only query workers on `x86_64`, `aarch64` and `riscv64`. `archive_backup.py` requires `gpg` in `PATH`.

## Install and run

Create a virtual environment and install the runtime dependency:

```sh
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

Copy `config.example.toml` to a private file (`chmod 600`), write the Telegram bot token to a separate `0600` file referenced by `tg_token_file` (or provide `TG_BOT_TOKEN` to the sender), set `storage.root` to a `0700` directory whose ancestors are not group- or other-writable, and enable at least one route under `[[routes]]`.

Start the receiver and sender independently:

```sh
.venv/bin/python -B split_bridge.py receive /path/to/bridge.toml
.venv/bin/python -B split_bridge.py send /path/to/bridge.toml
```

Reference systemd unit files for the receiver, sender, local query service, and legacy single-process bridge are provided in `deploy/`.

## Configuration

`config.example.toml` lists the supported TOML keys and defaults. `dry_run` defaults to `true`: incoming QQ messages and media originals are archived locally, while Telegram jobs are marked simulation-only and are not replayed if `dry_run` is later changed to `false`.

- Top-level keys configure `qq_ws_url`, `bot_uin`, `tg_token_file`, `tg_bot_id` (`0` binds on first live sender), `tg_api_base`, `tg_poll_timeout`, `split_tg_to_qq`, `dry_run`, and `max_text` (200 to 4096).
- `[[routes]]` defines one entry per `qq_group_id` with `tg_chat_id`, `direction` (`qq_to_tg`, `tg_to_qq`, or `both`), `tg_allowed_user_ids`, `tg_topic_live`, `tg_topic_history`, `backfill`, `show_sender`, and `enabled`. Telegram-to-QQ forwarding in split mode requires `split_tg_to_qq = true`, `dry_run = false`, an explicit `direction`, and `tg_allowed_user_ids` that is either a list of user IDs or `["*"]` to forward every human sender in the chat (bot accounts and the bridge's own bot are still rejected). Changing the allowlist changes the route policy fingerprint, so pending reverse jobs retire and a new activation cutoff applies.
- `[media]` configures `max_store_bytes`, `max_store_video_bytes`, `keep_originals`, `download_timeout_seconds`, and opt-in non-image sources (`trusted_origins`, `resolve_file_ids`, `export_root`).
- `[storage]` sets `root` (required in split mode), `soft_limit_gb`, `hard_limit_gb`, and `retention_days` (must be `0`).
- `[outbox]` and `[ratelimit]` set `max_backlog`, `max_retry`, `late_after_seconds`, and rolling rate limits (`tg_per_chat_per_min`, `tg_global_per_sec`, `tg_history_per_sec`, `qq_per_group_per_min`).
- `[archive]` sets `target_kind`, `allow_backfill`, `backfill_page_size`, `backfill_interval_seconds`, `backfill_max_backlog`, `auto_gap_repair`, `gap_repair_max_pages`, and opt-in forward expansion (`expand_forwards`, `forward_max_depth`, `forward_max_nodes`, `forward_max_bytes`, `forward_timeout_seconds`).

## Operator commands

`backfill.py` and `egress_ops.py` talk to the running receiver over `0600` Unix sockets under `<storage.root>/state/`. `archive_query.py` runs as a separate read-only Unix socket service for local tools. `archive_backup.py` handles encrypted snapshots and offline maintenance.

```sh
# Bounded history scans inside the running receiver (paged by message_seq)
python3 -B backfill.py bridge.toml start <group_id> --since 2025-01-01T00:00:00Z --limit 500 --max-pages 50
python3 -B backfill.py bridge.toml start <group_id> --limit 100 --mirror
python3 -B backfill.py bridge.toml status <group_id> [--gap <gap_id>]
python3 -B backfill.py bridge.toml pause|resume|abandon <group_id>

# Telegram delivery status and guarded manual recovery
python3 -B egress_ops.py bridge.toml status [--chat <chat_id> | --after-chat <chat_id> | --job <job_id>]
python3 -B egress_ops.py bridge.toml resume --chat <chat_id> --bot-id <bot_id> --event <event_id>
python3 -B egress_ops.py bridge.toml retry|requeue <job_id> --chat <chat_id> --bot-id <bot_id> --event <event_id>
python3 -B egress_ops.py bridge.toml reverse-status [--group <group_id> | --job <job_id>]
python3 -B egress_ops.py bridge.toml reverse-pause|reverse-resume --group <group_id> --bot-id <bot_id> --revision <rev>
python3 -B egress_ops.py bridge.toml reverse-retry|reverse-close <job_id> --group <group_id> --bot-id <bot_id> --revision <rev>

# Local read-only query service and client
python3 -B archive_query.py --socket /run/tgqq-query/query.sock serve --archive-root /path/to/archive [--allow-uid <uid>]
python3 -B archive_query.py --socket /run/tgqq-query/query.sock search "keyword" --group <group_id> --limit 20
python3 -B archive_query.py --socket /run/tgqq-query/query.sock get --archive-id <32-hex-id>
python3 -B archive_query.py --socket /run/tgqq-query/query.sock file --archive-id <32-hex-id> --media-id <id> --output /path/to/out

# Encrypted snapshots, verified restore, replay approval, and offline orphan cleanup
python3 -B archive_backup.py backup /path/to/archive /path/to/snapshot.gpg --gnupg-home /path/to/gnupg --key <fingerprint>
python3 -B archive_backup.py restore /path/to/snapshot.gpg /path/to/new-archive --sha256 <hex> --snapshot-id <id> --gnupg-home /path/to/gnupg --key <fingerprint>
python3 -B archive_backup.py approve-replay /path/to/new-archive --snapshot-id <id>
python3 -B archive_backup.py cleanup /path/to/archive --grace-hours 24 [--quarantine] [--purge-after-days 7]
```

## Security and privacy

The receiver never loads the Telegram bot token, and the sender never opens the SQLite database. Internal Unix sockets are created `0600` and enforce same-UID peers via `SO_PEERCRED`. `archive_query.py` enforces peer UIDs (the owning UID by default, plus any `--allow-uid` entries), opens SQLite with `mode=ro` and `PRAGMA query_only=ON`, and confines query worker threads on Linux using Landlock so they cannot write to the filesystem.

The archive root must be owned by the running user with mode `0700`. The archive reader and backup layer also walk every path component from `/` with `O_NOFOLLOW` and refuse any component that is group- or other-writable unless its sticky bit is set (`unsafe_directory`). An archive created under a `umask 0002` home directory is rejected until ancestor permissions are tightened or the archive is placed under a non-group-writable parent.

Image downloads are restricted to HTTPS port 443 on QQ's multimedia CDN, refuse HTTP redirects, require DNS results to resolve only to public IP addresses, and verify image file headers. Media locators and adapter handles are redacted from archived raw JSON, message bodies, search text, and Telegram output. Restored snapshots verify ciphertext digests, GPG key fingerprints, manifest hashes, and SQLite integrity into a new directory, then open in a `restore_held` state that blocks outbound delivery, polling, and backfill until `archive_backup.py approve-replay` is run offline.

## Testing

The test suite contains 234 offline tests using synthetic OneBot pages, a stub Telegram server (`tests/stub_tg.py`), and loopback or Unix sockets. Run it with `umask 022` and a temporary directory whose parent directories are not group-writable:

```sh
umask 022
TMPDIR=/tmp python3 -B -m unittest discover -s tests -q
```

## Known limitations

- Telegram-to-QQ forwarding (`reverse.py`) forwards plain text messages only; commands starting with `/`, forwarded or proxied messages, bot messages, edited messages, and media-only messages are filtered out.
- Reconnects do not claim to recover missed messages: `qq_receive_gaps` rows stay `unverified`, and optional `auto_gap_repair` scans closed windows locally within a page budget without mirroring to Telegram.
- `storage.retention_days` must be `0`; automatic expiry is not implemented, and unreferenced media files must be quarantined and purged offline using `archive_backup.py cleanup`.
- Non-image QQ media requires explicit HTTPS hosts in `media.trusted_origins` or `media.resolve_file_ids = true` (plus `media.export_root` for local exports); otherwise only metadata and failure reasons are stored.
- Opt-in merged forward expansion (`archive.expand_forwards = true`) requires an OneBot gateway whose `get_forward_msg` returns group-scoped responses matching the expected group and forward ID.
- The legacy `bridge.py` entry point supports `qq_to_tg` routes only and does not provide the split delivery, backfill, egress, or reverse IPC sockets.

## License

[PolyForm Noncommercial License 1.0.0](LICENSE.md) — see `LICENSE.md` for the full text.

You may use, change and share this software for **any noncommercial purpose**, including personal
projects, research, study and use by nonprofit organizations. **Commercial use is not licensed.**
If you want to use it commercially, ask the author for a separate license first.
