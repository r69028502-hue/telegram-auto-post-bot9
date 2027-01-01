"""
Advanced Telegram Auto Post Bot — three independent source → destination connections.
Python 3.11+, python-telegram-bot 22.x, SQLite.
"""
import asyncio
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.constants import ChatType
from telegram.error import (
    BadRequest, Forbidden, NetworkError, RetryAfter, TimedOut, TelegramError
)
from telegram.ext import (
    Application, ApplicationBuilder, CallbackQueryHandler, CommandHandler,
    ContextTypes, MessageHandler, filters
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
log = logging.getLogger("autopost")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_IDS = {int(x.strip()) for x in os.getenv("ADMIN_ID", "").split(",") if x.strip().isdigit()}
DB_PATH = os.getenv("DB_PATH", "autopost.sqlite3")
IST = timezone(timedelta(hours=5, minutes=30))
GAP_SECONDS = max(0.0, float(os.getenv("GAP_SECONDS", "3")))
MAX_BATCH = 100
CONNECTIONS = (1, 2, 3)

if not BOT_TOKEN or not ADMIN_IDS:
    raise RuntimeError("BOT_TOKEN and ADMIN_ID (comma-separated Telegram user IDs) are required.")


def now_ts() -> int:
    return int(time.time())


def ist_string(ts: Optional[int]) -> str:
    if not ts:
        return "Not scheduled"
    return datetime.fromtimestamp(ts, IST).strftime("%d-%m-%Y %H:%M:%S IST")


class Store:
    def __init__(self, path: str):
        self.path = path
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self._schema()

    def _schema(self):
        self.conn.executescript("""
        CREATE TABLE IF NOT EXISTS connections (
          id INTEGER PRIMARY KEY CHECK(id BETWEEN 1 AND 3),
          source_id INTEGER, source_title TEXT,
          destination_id INTEGER, destination_title TEXT,
          interval_minutes INTEGER NOT NULL DEFAULT 180,
          batch_size INTEGER NOT NULL DEFAULT 5,
          next_run INTEGER NOT NULL DEFAULT 0,
          paused INTEGER NOT NULL DEFAULT 1,
          enabled INTEGER NOT NULL DEFAULT 0,
          last_error TEXT,
          created_at INTEGER NOT NULL DEFAULT (unixepoch()),
          updated_at INTEGER NOT NULL DEFAULT (unixepoch())
        );
        CREATE TABLE IF NOT EXISTS queue (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          connection_id INTEGER NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
          source_message_id INTEGER NOT NULL,
          media_group_id TEXT,
          status TEXT NOT NULL DEFAULT 'queued',
          attempts INTEGER NOT NULL DEFAULT 0,
          last_error TEXT,
          added_at INTEGER NOT NULL DEFAULT (unixepoch()),
          posted_at INTEGER,
          UNIQUE(connection_id, source_message_id)
        );
        CREATE INDEX IF NOT EXISTS idx_queue_pending
          ON queue(connection_id, status, source_message_id);
        CREATE TABLE IF NOT EXISTS posting_history (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          connection_id INTEGER NOT NULL,
          source_message_ids TEXT NOT NULL,
          destination_message_ids TEXT,
          result TEXT NOT NULL,
          error TEXT,
          posted_at INTEGER NOT NULL DEFAULT (unixepoch())
        );
        """)
        for cid in CONNECTIONS:
            self.conn.execute("INSERT OR IGNORE INTO connections(id) VALUES(?)", (cid,))
        self.conn.commit()

    def connection(self, cid):
        return self.conn.execute("SELECT * FROM connections WHERE id=?", (cid,)).fetchone()

    def update(self, cid, **values):
        if not values:
            return
        allowed = {
            "source_id", "source_title", "destination_id", "destination_title",
            "interval_minutes", "batch_size", "next_run", "paused", "enabled", "last_error"
        }
        if not set(values).issubset(allowed):
            raise ValueError("Unsupported connection field")
        values["updated_at"] = now_ts()
        sql = ", ".join(f"{k}=?" for k in values)
        self.conn.execute(f"UPDATE connections SET {sql} WHERE id=?", (*values.values(), cid))
        self.conn.commit()

    def add(self, cid, message_id, media_group_id=None):
        cur = self.conn.execute(
            """INSERT OR IGNORE INTO queue(connection_id,source_message_id,media_group_id)
               VALUES(?,?,?)""", (cid, message_id, media_group_id)
        )
        self.conn.commit()
        return cur.rowcount == 1

    def pending(self, cid, limit):
        return self.conn.execute(
            """SELECT * FROM queue WHERE connection_id=? AND status='queued'
               ORDER BY source_message_id LIMIT ?""", (cid, limit)
        ).fetchall()

    def count(self, cid, status="queued"):
        return self.conn.execute(
            "SELECT COUNT(*) FROM queue WHERE connection_id=? AND status=?", (cid, status)
        ).fetchone()[0]

    def total(self, cid):
        return self.conn.execute(
            "SELECT COUNT(*) FROM queue WHERE connection_id=?", (cid,)
        ).fetchone()[0]

    def clear(self, cid):
        self.conn.execute("DELETE FROM queue WHERE connection_id=?", (cid,))
        self.conn.commit()

    def mark_posted(self, cid, rows, dest_ids):
        ids = [r["source_message_id"] for r in rows]
        with self.conn:
            self.conn.executemany(
                "UPDATE queue SET status='posted',posted_at=? WHERE id=?",
                [(now_ts(), r["id"]) for r in rows]
            )
            self.conn.execute(
                """INSERT INTO posting_history(connection_id,source_message_ids,
                   destination_message_ids,result) VALUES(?,?,?,'success')""",
                (cid, ",".join(map(str, ids)), ",".join(map(str, dest_ids)))
            )

    def mark_failed(self, cid, rows, error, permanent=False):
        with self.conn:
            for r in rows:
                attempts = r["attempts"] + 1
                status = "failed" if permanent or attempts >= 5 else "queued"
                self.conn.execute(
                    "UPDATE queue SET status=?,attempts=?,last_error=? WHERE id=?",
                    (status, attempts, str(error)[:1000], r["id"])
                )
            self.conn.execute(
                """INSERT INTO posting_history(connection_id,source_message_ids,
                   result,error) VALUES(?,?,'failed',?)""",
                (cid, ",".join(str(r["source_message_id"]) for r in rows), str(error)[:1000])
            )

    def retry_failed(self, cid):
        cur = self.conn.execute(
            "UPDATE queue SET status='queued',attempts=0,last_error=NULL "
            "WHERE connection_id=? AND status='failed'", (cid,)
        )
        self.conn.commit()
        return cur.rowcount

    def close(self):
        self.conn.close()


store = Store(DB_PATH)
scheduler_tasks = {}
posting_locks = {cid: asyncio.Lock() for cid in CONNECTIONS}
waiting = {}


def admin_ok(update: Update) -> bool:
    return bool(update.effective_user and update.effective_user.id in ADMIN_IDS)


def cb(text, data):
    return InlineKeyboardButton(text, callback_data=data)


def home_keyboard():
    return InlineKeyboardMarkup([
        [cb("📊 Overall status", "overview")],
        [cb("🔌 Connection 1", "conn:1"), cb("🔌 Connection 2", "conn:2"), cb("🔌 Connection 3", "conn:3")],
    ])


def connection_keyboard(cid):
    c = store.connection(cid)
    paused = bool(c["paused"])
    return InlineKeyboardMarkup([
        [cb("📊 Status", f"status:{cid}"), cb("⚙️ Settings", f"settings:{cid}")],
        [cb("🗄 Database Channel", f"setsource:{cid}"), cb("📢 Main Channel", f"setdest:{cid}")],
        [cb("⏱ Interval", f"interval:{cid}"), cb("🔢 Batch size", f"batch:{cid}")],
        [cb("📅 Next posting time", f"time:{cid}"), cb("▶️ Start now", f"now:{cid}")],
        [cb("▶️ Resume" if paused else "⏸ Pause", f"pause:{cid}")],
        [cb("📥 Import ID range", f"import:{cid}"), cb("⏭ Skip next batch", f"skip:{cid}")],
        [cb("🗑 Clear queue", f"clear:{cid}"), cb("♻️ Retry failed", f"retry:{cid}")],
        [cb("🔄 Restart connection", f"restart:{cid}"), cb("⬅️ Dashboard", "home")],
    ])


def status_text(cid):
    c = store.connection(cid)
    return (
        f"**Connection {cid}**\n"
        f"Database: {c['source_title'] or 'Not set'} (`{c['source_id'] or '-'}`)\n"
        f"Main: {c['destination_title'] or 'Not set'} (`{c['destination_id'] or '-'}`)\n"
        f"Queue remaining: {store.count(cid)}\n"
        f"Posted: {store.count(cid, 'posted')}\n"
        f"Failed: {store.count(cid, 'failed')}\n"
        f"Total records: {store.total(cid)}\n"
        f"Interval: {c['interval_minutes']} minutes\n"
        f"Batch size: {c['batch_size']}\n"
        f"Next post: {ist_string(c['next_run'])}\n"
        f"Status: {'PAUSED' if c['paused'] else ('RUNNING' if c['enabled'] else 'STOPPED')}\n"
        f"Last error: {c['last_error'] or '-'}"
    )


def overview_text():
    lines = ["**Advanced Auto Post Bot — 3 Connections**", "Overall: Online"]
    for cid in CONNECTIONS:
        c = store.connection(cid)
        state = "Paused" if c["paused"] else ("Running" if c["enabled"] else "Stopped")
        lines.append(
            f"\n**Connection {cid}: {state}**\n"
            f"{c['source_title'] or 'Source not set'} → {c['destination_title'] or 'Destination not set'}\n"
            f"Queue {store.count(cid)} | Posted {store.count(cid, 'posted')} | Failed {store.count(cid, 'failed')}\n"
            f"Next: {ist_string(c['next_run'])}"
        )
    return "\n".join(lines)


async def send_admins(app, message):
    for aid in ADMIN_IDS:
        try:
            await app.bot.send_message(aid, message)
        except TelegramError:
            log.exception("Could not notify admin %s", aid)


async def verify_channel(app, chat_ref, destination=False):
    try:
        chat = await app.bot.get_chat(chat_ref)
    except TelegramError as exc:
        raise ValueError(
            "Channel access nahi mila. Private channel ke liye bot ko pehle channel mein add/admin karein "
            "aur exact -100... channel ID dein. Username private channel access ka substitute nahi hai."
        ) from exc
    if chat.type != ChatType.CHANNEL:
        raise ValueError("Yeh Telegram channel nahi hai.")
    me = await app.bot.get_me()
    try:
        member = await app.bot.get_chat_member(chat.id, me.id)
    except TelegramError as exc:
        raise ValueError("Bot channel membership verify nahi kar saka. Bot ko channel mein add karein.") from exc
    if member.status not in ("administrator", "creator"):
        raise ValueError("Bot ko is channel ka administrator banana zaroori hai.")
    if destination and member.status != "creator" and not getattr(member, "can_post_messages", False):
        raise ValueError('Destination channel mein bot ko "Post Messages" permission dein.')
    return chat


async def post_batch(app, cid, manual=False):
    async with posting_locks[cid]:
        c = store.connection(cid)
        if not c["source_id"] or not c["destination_id"]:
            return "Pehle Database aur Main channel configure karein."
        if c["paused"] and not manual:
            return "Connection paused hai."
        rows = store.pending(cid, c["batch_size"])
        if not rows:
            return "Queue empty hai. Naye source posts aane par queue update hogi."
        ids = [r["source_message_id"] for r in rows]
        try:
            # copy_messages preserves media albums when their messages are adjacent.
            result = await app.bot.copy_messages(
                chat_id=c["destination_id"], from_chat_id=c["source_id"],
                message_ids=ids, remove_caption=False
            )
            dest_ids = [m.message_id for m in result]
            store.mark_posted(cid, rows, dest_ids)
            store.update(cid, last_error=None)
            return f"✅ Connection {cid}: {len(result)} message(s) posted. Queue remaining: {store.count(cid)}"
        except RetryAfter as exc:
            delay = int(exc.retry_after) + 1
            store.update(cid, last_error=f"Flood limit; retry in {delay}s")
            await asyncio.sleep(delay)
            # Leave queue untouched for the next scheduled retry.
            return f"Telegram flood limit. {delay}s baad retry hoga."
        except (TimedOut, NetworkError) as exc:
            store.mark_failed(cid, rows, exc, permanent=False)
            store.update(cid, last_error=str(exc))
            return f"Network issue; automatic retry queue mein rahega: {exc}"
        except (BadRequest, Forbidden) as exc:
            msg = str(exc)
            permanent = any(x in msg.lower() for x in (
                "message to copy not found", "message_id_invalid", "can't be copied",
                "chat not found", "not enough rights"
            ))
            store.mark_failed(cid, rows, msg, permanent=permanent)
            store.update(cid, last_error=msg)
            return f"❌ Connection {cid} copy error: {msg}"
        except TelegramError as exc:
            store.mark_failed(cid, rows, exc, permanent=False)
            store.update(cid, last_error=str(exc))
            return f"❌ Telegram error: {exc}"


async def scheduler(app, cid):
    while True:
        try:
            c = store.connection(cid)
            if c["enabled"] and not c["paused"] and c["source_id"] and c["destination_id"]:
                current = now_ts()
                if c["next_run"] <= 0:
                    store.update(cid, next_run=current)
                elif current >= c["next_run"]:
                    result = await post_batch(app, cid)
                    # Always move forward to avoid a tight loop; independent per connection.
                    latest = store.connection(cid)
                    store.update(cid, next_run=now_ts() + latest["interval_minutes"] * 60)
                    if result.startswith("❌"):
                        await send_admins(app, result)
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.exception("Scheduler %s crashed temporarily", cid)
            store.update(cid, last_error=str(exc))
            await asyncio.sleep(10)


async def post_init(app):
    for cid in CONNECTIONS:
        scheduler_tasks[cid] = asyncio.create_task(scheduler(app, cid), name=f"connection-{cid}-scheduler")


async def post_shutdown(app):
    for task in scheduler_tasks.values():
        task.cancel()
    if scheduler_tasks:
        await asyncio.gather(*scheduler_tasks.values(), return_exceptions=True)
    store.close()


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not admin_ok(update):
        return
    await update.effective_message.reply_text(
        "Advanced Telegram Auto Post Bot\nEk bot, teen independent connections.",
        reply_markup=home_keyboard()
    )


async def cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not admin_ok(update):
        return
    waiting.pop(update.effective_chat.id, None)
    await update.effective_message.reply_text("Cancelled.", reply_markup=home_keyboard())


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not admin_ok(update) or update.effective_chat.type != ChatType.PRIVATE:
        return
    chat_id = update.effective_chat.id
    prompt = waiting.get(chat_id)
    if not prompt:
        return
    kind, cid = prompt
    value = (update.effective_message.text or "").strip()
    try:
        if kind in ("source", "destination"):
            chat = await verify_channel(context.application, value, destination=(kind == "destination"))
            c = store.connection(cid)
            if kind == "source":
                if c["destination_id"] == chat.id:
                    raise ValueError("Source aur destination channel alag hone chahiye.")
                store.update(cid, source_id=chat.id, source_title=chat.title, last_error=None)
                message = f"✅ Database channel set: {chat.title}"
            else:
                if c["source_id"] == chat.id:
                    raise ValueError("Source aur destination channel alag hone chahiye.")
                # Verify destination send permission by sending and deleting a small test message.
                test = await context.bot.send_message(chat.id, f"✅ Connection {cid} permission test")
                try:
                    await context.bot.delete_message(chat.id, test.message_id)
                except TelegramError:
                    pass
                store.update(cid, destination_id=chat.id, destination_title=chat.title, last_error=None)
                message = f"✅ Main channel set: {chat.title}"
        elif kind == "interval":
            n = int(value)
            if not 1 <= n <= 10080:
                raise ValueError("Interval 1–10080 minutes ke beech rakhein.")
            store.update(cid, interval_minutes=n, next_run=now_ts() + n * 60)
            message = f"Interval saved: {n} minutes."
        elif kind == "batch":
            n = int(value)
            if not 1 <= n <= MAX_BATCH:
                raise ValueError("Batch size 1–100 ke beech rakhein.")
            store.update(cid, batch_size=n)
            message = f"Batch size saved: {n}."
        elif kind == "time":
            match = re.fullmatch(r"([01]?\d|2[0-3]):([0-5]\d)", value)
            if not match:
                raise ValueError("IST time HH:MM format mein bhejein, jaise 18:30.")
            now = datetime.now(IST)
            target = now.replace(hour=int(match.group(1)), minute=int(match.group(2)), second=0, microsecond=0)
            if target <= now:
                target += timedelta(days=1)
            store.update(cid, next_run=int(target.timestamp()))
            message = f"Next posting time: {ist_string(int(target.timestamp()))}"
        elif kind == "import":
            match = re.fullmatch(r"(\d+)\s*[- ]\s*(\d+)", value)
            if not match:
                raise ValueError("Range aise bhejein: 2-500")
            first, last = map(int, match.groups())
            c = store.connection(cid)
            if not c["source_id"]:
                raise ValueError("Pehle Database Channel set karein.")
            if first < 1 or last < first or last - first > 9999:
                raise ValueError("Valid range dein; maximum 10,000 message IDs.")
            added = 0
            # Bot API cannot enumerate channel history. IDs are queued and validated on copy.
            for mid in range(first, last + 1):
                if store.add(cid, mid):
                    added += 1
            message = (f"Import queue mein {added} new message IDs add hue. "
                       "Telegram Bot API historical messages ki listing nahi deta; unavailable/non-copyable IDs posting par failed mark honge.")
        else:
            raise ValueError("Unknown setting.")
        waiting.pop(chat_id, None)
        await update.effective_message.reply_text(message, reply_markup=connection_keyboard(cid))
    except (ValueError, TelegramError) as exc:
        await update.effective_message.reply_text(f"❌ {exc}\nDobara bhejein ya /cancel karein.")


async def handle_forwarded(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Accept a forwarded source-channel post in the admin's private chat."""
    if not admin_ok(update) or update.effective_chat.type != ChatType.PRIVATE:
        return
    msg = update.effective_message
    origin = getattr(msg, "forward_origin", None)
    if not origin or getattr(origin, "type", None) != "channel":
        return
    source_chat = getattr(origin, "chat", None)
    source_message_id = getattr(origin, "message_id", None)
    if not source_chat or not source_message_id:
        return
    for cid in CONNECTIONS:
        c = store.connection(cid)
        if c["source_id"] == source_chat.id:
            added = store.add(cid, source_message_id, getattr(msg, "media_group_id", None))
            text = (
                f"✅ Forwarded post queue mein add hua. Connection {cid}; "
                f"queue: {store.count(cid)}"
                if added else "Yeh message pehle se queue mein hai ya post ho chuka hai."
            )
            await msg.reply_text(text, reply_markup=connection_keyboard(cid))
            return
    await msg.reply_text("❌ Yeh forwarded post kisi configured Database Channel se nahi hai.")


async def on_channel_post(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.channel_post
    if not msg:
        return
    for cid in CONNECTIONS:
        c = store.connection(cid)
        if c["source_id"] == msg.chat_id:
            added = store.add(cid, msg.message_id, msg.media_group_id)
            if added:
                log.info("Queued source message %s for connection %s", msg.message_id, cid)


async def callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not q:
        return
    if q.from_user.id not in ADMIN_IDS:
        await q.answer("Not authorized", show_alert=True)
        return
    await q.answer()
    data = q.data or ""
    chat_id = q.message.chat_id
    if data == "home":
        await q.edit_message_text("Admin dashboard", reply_markup=home_keyboard())
        return
    if data == "overview":
        await q.edit_message_text(overview_text(), parse_mode="Markdown", reply_markup=home_keyboard())
        return
    if data.startswith("conn:"):
        cid = int(data.split(":")[1])
        await q.edit_message_text(status_text(cid), parse_mode="Markdown", reply_markup=connection_keyboard(cid))
        return
    if ":" not in data:
        return
    action, raw_cid = data.split(":", 1)
    if not raw_cid.isdigit() or int(raw_cid) not in CONNECTIONS:
        return
    cid = int(raw_cid)
    c = store.connection(cid)
    if action == "status":
        await q.edit_message_text(status_text(cid), parse_mode="Markdown", reply_markup=connection_keyboard(cid))
    elif action == "settings":
        await q.edit_message_text("Connection settings\nHar connection ki settings alag save hoti hain.", reply_markup=connection_keyboard(cid))
    elif action in ("setsource", "setdest", "interval", "batch", "time", "import"):
        kind = {"setsource": "source", "setdest": "destination"}.get(action, action)
        prompts = {
            "source": "Database channel ka @username ya numeric ID (-100...) bhejein. Private channel mein bot admin hona chahiye.",
            "destination": "Main channel ka @username ya numeric ID (-100...) bhejein. Bot ko Post Messages permission chahiye.",
            "interval": "Posting interval minutes mein bhejein (example 120 = 2 hours).",
            "batch": "Har batch mein kitne messages copy karne hain? (1–100)",
            "time": "Agla posting time IST mein HH:MM bhejein, example 18:30.",
            "import": "Historical message ID range bhejein, example 2-500."
        }
        waiting[chat_id] = (kind, cid)
        await q.message.reply_text(prompts[kind])
    elif action == "pause":
        new = 0 if c["paused"] else 1
        store.update(cid, paused=new, enabled=1)
        await q.edit_message_text(status_text(cid), parse_mode="Markdown", reply_markup=connection_keyboard(cid))
    elif action == "now":
        result = await post_batch(context.application, cid, manual=True)
        await q.message.reply_text(result, reply_markup=connection_keyboard(cid))
    elif action == "clear":
        await q.edit_message_text(
            f"Connection {cid} ki poori queue clear karni hai? Yeh action undo nahi hoga.",
            reply_markup=InlineKeyboardMarkup([[cb("Yes, clear queue", f"clear_yes:{cid}"), cb("Cancel", f"conn:{cid}")]])
        )
    elif action == "clear_yes":
        store.clear(cid)
        await q.edit_message_text("Queue cleared.", reply_markup=connection_keyboard(cid))
    elif action == "skip":
        store.update(cid, next_run=now_ts() + c["interval_minutes"] * 60)
        await q.edit_message_text("Next scheduled batch skip kar diya. Agla time update ho gaya.", reply_markup=connection_keyboard(cid))
    elif action == "retry":
        count = store.retry_failed(cid)
        await q.edit_message_text(f"{count} failed item(s) retry queue mein wapas aaye.", reply_markup=connection_keyboard(cid))
    elif action == "restart":
        store.update(cid, enabled=1, paused=0, next_run=now_ts())
        await q.edit_message_text("Connection scheduler restarted.", reply_markup=connection_keyboard(cid))


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    log.exception("Unhandled update error", exc_info=context.error)
    if isinstance(update, Update) and update.effective_user and update.effective_user.id in ADMIN_IDS:
        try:
            await update.effective_message.reply_text(f"Bot error: {context.error}")
        except Exception:
            pass


def build_app():
    app = ApplicationBuilder().token(BOT_TOKEN).post_init(post_init).post_shutdown(post_shutdown).build()
    app.add_handler(CommandHandler(["start", "admin"], start))
    app.add_handler(CommandHandler("cancel", cancel))
    app.add_handler(CallbackQueryHandler(callback))
    app.add_handler(MessageHandler(filters.ChatType.PRIVATE & filters.TEXT & ~filters.COMMAND, handle_text))
    app.add_handler(MessageHandler(filters.ChatType.PRIVATE & ~filters.TEXT & ~filters.COMMAND, handle_forwarded))
    app.add_handler(MessageHandler(filters.ChatType.CHANNEL, on_channel_post))
    app.add_error_handler(error_handler)
    return app


if __name__ == "__main__":
    application = build_app()
    log.info("Advanced Auto Post Bot starting; 3 independent connections.")
    application.run_polling(
        allowed_updates=["message", "channel_post", "callback_query"],
        drop_pending_updates=False,
        close_loop=False
    )
