// Telegram Auto Post Bot - Node.js 18+ (koi npm package nahi chahiye)
const fs = require('fs');
const path = require('path');

const TOKEN = process.env.BOT_TOKEN;
const ADMINS = (process.env.ADMIN_ID || '').split(',').map(s => Number(s.trim())).filter(Boolean);
if (!TOKEN || !ADMINS.length) { console.error('BOT_TOKEN aur ADMIN_ID set karo'); process.exit(1); }

const FILE = process.env.DATA_FILE || path.join(__dirname, 'data.json');
let S = { db: null, main: null, hours: 3, count: 5, paused: false, nextRun: 0, queues: {}, done: {} };
if (fs.existsSync(FILE)) S = { ...S, ...JSON.parse(fs.readFileSync(FILE, 'utf8')) };
const save = () => { fs.writeFileSync(FILE + '.tmp', JSON.stringify(S)); fs.renameSync(FILE + '.tmp', FILE); };

const sleep = ms => new Promise(r => setTimeout(r, ms));
async function api(method, body = {}) {
  for (;;) {
    const r = await fetch(`https://api.telegram.org/bot${TOKEN}/${method}`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body), signal: AbortSignal.timeout(60000)
    });
    const j = await r.json();
    if (j.ok) return j.result;
    if (j.error_code === 429) { await sleep((j.parameters?.retry_after || 5) * 1000); continue; }
    const e = new Error(j.description); e.code = j.error_code; throw e;
  }
}

const say = (chat, text, extra = {}) => api('sendMessage', { chat_id: chat, text, ...extra });
const alertAdmins = async text => { for (const a of ADMINS) await say(a, text).catch(() => {}); };
const queue = (db = S.db?.id) => (S.queues[db] ||= []);
const ist = t => t ? new Date(t).toLocaleString('en-IN', { timeZone: 'Asia/Kolkata' }) : '-';

function addVideo(chatId, msgId) {
  const q = queue(chatId), done = (S.done[chatId] ||= []);
  if (q.includes(msgId) || done.includes(msgId)) return false;
  q.push(msgId); q.sort((a, b) => a - b); save();
  return true;
}
const isVideo = m => m.video || m.document?.mime_type?.startsWith('video/');

// ---------- Posting ----------
let posting = false;
async function postBatch() {
  if (posting) return 'Posting chal rahi hai, thoda ruko.';
  if (!S.db || !S.main) return 'Pehle dono channel set karo.';
  posting = true;
  const db = S.db.id, main = S.main.id, q = queue(db);
  let sent = 0, problem = '';
  try {
    while (sent < S.count && q.length) {
      const id = q[0];
      try {
        await api('copyMessage', { chat_id: main, from_chat_id: db, message_id: id });
        sent++;
        (S.done[db] ||= []).push(id);
      } catch (e) {
        // Delete ho chuka video skip karo; baaki error par video queue mein hi rahega
        if (!/message to copy not found|message can't be copied|MESSAGE_ID_INVALID/i.test(e.message)) {
          problem = e.message; break;
        }
        await alertAdmins(`Video #${id} skip hua: ${e.message}`);
      }
      const i = q.indexOf(id); if (i > -1) q.splice(i, 1);
      save();
      await sleep(Number(process.env.GAP_MS ?? 3000));
    }
  } finally { posting = false; }
  const msg = `${sent} video post hue. Queue mein ${q.length} bache.` + (problem ? `\nError: ${problem}` : '');
  if (problem || q.length < S.count) await alertAdmins(msg + (q.length < S.count ? '\nQueue khatam hone wali hai, aur videos daalo.' : ''));
  return msg;
}

async function tick() {
  if (S.paused || posting || !S.db || !S.main || Date.now() < S.nextRun) return;
  if (!queue().length) return; // video aate hi post ho jayega
  S.nextRun = Date.now() + S.hours * 3600e3; save();
  await postBatch();
}

// ---------- Admin panel ----------
const waiting = {};
const btn = (text, callback_data) => ({ text, callback_data });
const panel = () => ({
  inline_keyboard: [
    [btn('📊 Status', 'status')],
    [btn('🗄 Database Channel', 'db'), btn('📢 Main Channel', 'main')],
    [btn('⏱ Ghante', 'hours'), btn('🔢 Videos per batch', 'count')],
    [btn('📅 Next time set', 'time'), btn(S.paused ? '▶️ Resume' : '⏸ Pause', 'pause')],
    [btn('🚀 Abhi post karo', 'now'), btn('🗑 Queue clear', 'clear')]
  ]
});
const showPanel = (chat, text = 'Admin Panel') => say(chat, text, { reply_markup: panel() });
const status = () =>
  `Database: ${S.db?.title || 'set nahi'}\nMain: ${S.main?.title || 'set nahi'}\n` +
  `Schedule: har ${S.hours} ghante mein ${S.count} video\nQueue: ${S.db ? queue().length : 0}\n` +
  `Next post: ${S.paused ? 'Paused' : S.nextRun > Date.now() ? ist(S.nextRun) : 'video aate hi'}`;

const prompts = {
  db: 'Database channel ka ID (-100...) ya @username bhejo, ya us channel ka koi post forward karo.\n/cancel se band karo.',
  main: 'Main channel ka ID (-100...) ya @username bhejo, ya us channel ka koi post forward karo.\n/cancel se band karo.',
  hours: 'Kitne ghante ka gap? (1-168)',
  count: 'Ek baar mein kitne video? (1-20)',
  time: 'Agla batch kab? 24-ghante format mein IST time bhejo, jaise 18:30'
};

async function setChannel(kind, m) {
  const ref = m.forward_origin?.chat?.id ?? m.text?.trim();
  if (!ref) throw new Error('Channel samajh nahi aaya');
  const chat = await api('getChat', { chat_id: ref });
  if (chat.type !== 'channel') throw new Error('Yeh channel nahi hai');
  const me = await api('getMe');
  const mem = await api('getChatMember', { chat_id: chat.id, user_id: me.id });
  if (mem.status !== 'administrator') throw new Error('Bot ko us channel mein admin banao');
  if (kind === 'main' && !mem.can_post_messages) throw new Error('Bot ko "Post Messages" permission do');
  const other = kind === 'db' ? S.main : S.db;
  if (other?.id === chat.id) throw new Error('Database aur Main channel alag hone chahiye');
  S[kind] = { id: chat.id, title: chat.title }; save();
}

async function onInput(m, kind) {
  const text = m.text?.trim() || '';
  if (kind === 'db' || kind === 'main') await setChannel(kind, m);
  else if (kind === 'time') {
    const t = text.match(/^([01]?\d|2[0-3]):([0-5]\d)$/);
    if (!t) throw new Error('Time aise bhejo: 18:30');
    const IST = 5.5 * 3600e3;
    const day = new Date(Date.now() + IST);
    day.setUTCHours(+t[1], +t[2], 0, 0);
    let when = day.getTime() - IST;
    if (when <= Date.now()) when += 86400e3;
    S.nextRun = when; save();
  } else {
    const n = Number(text), max = kind === 'hours' ? 168 : 20;
    if (!Number.isInteger(n) || n < 1 || n > max) throw new Error(`1 se ${max} ke beech number bhejo`);
    S[kind] = n;
    if (kind === 'hours' && S.nextRun) S.nextRun = Date.now() + n * 3600e3;
    save();
  }
}

async function onMessage(m) {
  if (m.chat.type !== 'private' || !ADMINS.includes(m.from?.id)) return;
  const chat = m.chat.id, kind = waiting[chat];
  if (m.text === '/start' || m.text === '/admin' || m.text === '/cancel') { delete waiting[chat]; return showPanel(chat); }
  if (kind) {
    try { await onInput(m, kind); delete waiting[chat]; return showPanel(chat, '✅ Save ho gaya\n\n' + status()); }
    catch (e) { return say(chat, '❌ ' + e.message + '\nDobara bhejo ya /cancel'); }
  }
  // Purane videos: database channel se bot ko forward karo
  if (isVideo(m)) {
    const o = m.forward_origin;
    if (o?.type !== 'channel' || o.chat.id !== S.db?.id) return say(chat, '❌ Video database channel se forward karo.');
    const added = addVideo(o.chat.id, o.message_id);
    return say(chat, added ? `✅ Queue mein add. Total: ${queue().length}` : 'Yeh video pehle se add/post ho chuka hai.');
  }
  return showPanel(chat);
}

async function onButton(c) {
  await api('answerCallbackQuery', { callback_query_id: c.id }).catch(() => {});
  if (!ADMINS.includes(c.from.id)) return;
  const chat = c.message.chat.id, a = c.data;
  delete waiting[chat];
  if (prompts[a]) { waiting[chat] = a; return say(chat, prompts[a]); }
  if (a === 'pause') { S.paused = !S.paused; save(); return showPanel(chat, status()); }
  if (a === 'status') return showPanel(chat, status());
  if (a === 'clear') return say(chat, 'Pakka queue clear karni hai?', { reply_markup: { inline_keyboard: [[btn('Haan, clear', 'clear_yes'), btn('Nahi', 'status')]] } });
  if (a === 'clear_yes') { if (S.db) queue().length = 0; save(); return showPanel(chat, 'Queue clear ho gayi.'); }
  if (a === 'now') {
    // background mein chalao taaki panel atke nahi
    postBatch().then(r => showPanel(chat, r)).catch(e => alertAdmins('Error: ' + e.message));
  }
}

async function handle(u) {
  const p = u.channel_post;
  if (p && p.chat.id === S.db?.id && isVideo(p)) addVideo(p.chat.id, p.message_id);
  else if (u.message) await onMessage(u.message);
  else if (u.callback_query) await onButton(u.callback_query);
}

async function main() {
  await api('deleteWebhook');
  setInterval(() => tick().catch(e => console.error(e.message)), 20000);
  console.log('Bot chalu hai');
  let offset = 0;
  for (;;) {
    try {
      const updates = await api('getUpdates', { offset, timeout: 30, allowed_updates: ['message', 'channel_post', 'callback_query'] });
      for (const u of updates) {
        offset = u.update_id + 1;
        await handle(u).catch(e => console.error(e.message));
      }
    } catch (e) { console.error(e.message); await sleep(5000); }
  }
}

if (require.main === module) main().catch(e => { console.error(e.message); process.exit(1); });
module.exports = { handle, postBatch, tick, state: () => S };
