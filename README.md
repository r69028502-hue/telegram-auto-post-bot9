# Advanced Telegram Auto Post Bot — 3 Connections

One Telegram bot manages three independent source → destination channel connections. Each has its own settings, persistent queue, scheduler, counters and error state.

## Important Telegram Bot API limitations

- The bot must be an administrator in every source and destination channel. In the destination it needs **Post Messages**.
- Private channels must be added to the bot first. Use the numeric `-100...` ID when a private channel cannot be resolved by username. A username does not grant private-channel access.
- Telegram Bot API does not provide a method to enumerate/read arbitrary old channel history. The **Import ID range** feature queues the supplied message IDs and attempts to copy them; invalid, deleted or inaccessible IDs will be marked failed. This is not a history scanner.
- New channel posts are automatically queued after the bot is added as an administrator and the source is configured.
- As in the supplied Node bot, admins can also forward a source-channel post to the bot's private chat to add it to that connection's queue.
- `copyMessages` preserves supported media and albums when the supplied message IDs are in their original order. Telegram may omit service messages or messages that cannot be copied.
- Bot API copying cannot guarantee support for every protected-content or restricted message.

## Files

- `main.py` — bot, admin dashboard, three schedulers and posting logic
- `requirements.txt` — Python dependency
- `schema.sql` — SQLite schema (also initialized automatically)
- `.env.example` — environment variable template
- `Procfile` — Railway worker command

## Run locally

Python 3.11 or newer:

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS/Termux: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Set `BOT_TOKEN` and `ADMIN_ID` in the environment (or export them in the shell). Then:

```bash
python main.py
```

The bot uses long polling. Do not run another polling instance with the same token at the same time.

## Railway deployment

1. Create a GitHub repository and upload all project files.
2. In Railway, create a project → Deploy from GitHub repo → select this repository.
3. Add variables:
   - `BOT_TOKEN`: token from BotFather
   - `ADMIN_ID`: your numeric Telegram user ID; multiple admins separated by commas
   - `DB_PATH`: `/data/autopost.sqlite3` (recommended with a mounted volume), or `autopost.sqlite3`
   - `GAP_SECONDS`: optional delay between operations; default `3`
4. Add a Railway **Volume** and mount it at `/data` if you want SQLite to survive container replacement/redeploy. Set `DB_PATH=/data/autopost.sqlite3`.
5. Ensure the service runs as a Worker using the included Procfile (`python main.py`).
6. Deploy and check logs for `Advanced Auto Post Bot starting`.

SQLite on ephemeral container storage can be lost when Railway replaces the container. A mounted persistent volume is strongly recommended. For multiple replicas, use exactly one worker/replica because SQLite plus long polling is designed for a single process.

## Configure six channels

For each of Connection 1, 2 and 3:

1. Open the bot privately and send `/start`.
2. Open the connection panel.
3. Add the Database Channel. Add the bot as an administrator in that source channel first. Send `@publicname` or a numeric ID such as `-1001234567890`.
4. Add the Main Channel. Add the bot as an administrator and grant **Post Messages**. The bot sends and deletes a short permission-test message.
5. Set interval in minutes (`120` = 2 hours), batch size (`5` = five source messages), and optional next time in IST (`18:30`).
6. Press **Resume** or **Restart connection** to enable scheduled posting. **Start now** runs one batch immediately.

Use distinct source/destination pairs for each connection. The database prevents duplicate source message IDs within the same connection.

## Queue controls

- New posts in the configured source channel are added automatically.
- Import ID range accepts `2-500`. This queues those message IDs; it cannot discover which IDs exist.
- Clear queue asks for confirmation.
- Retry failed returns failed items to the queue.
- Skip next batch moves the next run forward by one interval.
- Posting history and queue state are stored in SQLite.

## Preserved behavior from the supplied bot

The original Node bot had `/start` and `/admin`, admin-only private control, source/destination channel setup, interval and batch settings, IST next-time input, pause/resume, immediate posting, queue clearing with confirmation, automatic intake from source channel posts, duplicate prevention, `copyMessage`-style copying and flood-limit handling. This Python version retains those user-facing workflows and expands them to three independent connections, persistent tables, media copying, failed-item tracking and ID-range import.

## Security

Never commit `.env`, bot tokens or the SQLite database. Keep `ADMIN_ID` restricted to trusted numeric Telegram user IDs. Revoke and regenerate the bot token through BotFather if it is exposed.
