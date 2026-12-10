'use strict';
/*
  Сервер рассылки для игры «Ангел-Брейнрот: Тапалка».
  Делает одно: админ шлёт ивент или сообщение — все игроки, которые сейчас в игре, получают его сразу.
  Без зависимостей: нужен только Node.js 16+.  Запуск:  node server.js
*/
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 3000;
const ADMIN_KEY = process.env.ADMIN_KEY || '20142014'; // код root (он же ключ сервера)
const STATE_FILE = process.env.STATE_FILE || path.join(__dirname, 'state.json');
const MAX_CLIENTS = 20000;

// id ивентов — те же, что в игре (EVD)
const EVENT_IDS = ['rb','gr','tm','sh','cs','cb','sl','bf','an','ld','gf','pp','nt','jp'];

const clients = new Set();
const events = new Map();   // id -> время окончания (мс)
let lastMsg = null;         // { id, text, ts }
let lock = { mode: 'open', text: '' };  // open | closed | update
let updateAt = null;        // когда обновление (мс), null = как в игре по умолчанию

// помним закрытие и таймер, если сервер перезапустят (на бесплатных хостингах файл может не сохраниться)
try {
  const s = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
  if (s && s.lock && ['open', 'closed', 'update'].includes(s.lock.mode)) lock = { mode: s.lock.mode, text: String(s.lock.text || '').slice(0, 140) };
  if (s && typeof s.updateAt === 'number') updateAt = s.updateAt;
} catch (e) {}
function persist() { try { fs.writeFileSync(STATE_FILE, JSON.stringify({ lock, updateAt })); } catch (e) {} }

const rid = () => crypto.randomBytes(5).toString('hex');
const now = () => Date.now();

function sseSend(res, name, data) {
  try { res.write('event: ' + name + '\ndata: ' + JSON.stringify(data) + '\n\n'); } catch (e) {}
}
function broadcast(name, data) { clients.forEach(r => sseSend(r, name, data)); }

function stateNow() {
  const n = now(), list = [];
  events.forEach((end, id) => { if (end > n) list.push({ id, left: end - n }); });
  return {
    events: list,
    msg: lastMsg ? { id: lastMsg.id, text: lastMsg.text, age: n - lastMsg.ts } : null,
    lock,
    timer: updateAt === null ? null : updateAt - n
  };
}

// чистим закончившиеся ивенты
setInterval(() => { const n = now(); events.forEach((end, id) => { if (end <= n) events.delete(id); }); }, 30000);
// «пульс», чтобы соединения не рвались
setInterval(() => { clients.forEach(r => { try { r.write(': ping\n\n'); } catch (e) {} }); }, 25000);

// защита от подбора ключа
const fails = new Map();
const ipOf = req => String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
function blocked(ip) { const f = fails.get(ip); return !!f && f.n >= 10 && now() - f.t < 10 * 60000; }
function fail(ip) { const f = fails.get(ip); if (!f || now() - f.t > 10 * 60000) fails.set(ip, { n: 1, t: now() }); else { f.n++; f.t = now(); } }
setInterval(() => { const n = now(); fails.forEach((f, ip) => { if (n - f.t > 10 * 60000) fails.delete(ip); }); }, 60000);

function keyOk(k) {
  const a = Buffer.from(String(k || '')), b = Buffer.from(ADMIN_KEY);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

function cors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
}
function json(res, code, obj) {
  cors(res);
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(obj));
}
function readBody(req, cb) {
  let s = '', dead = false;
  req.on('data', c => { s += c; if (s.length > 4096 && !dead) { dead = true; req.destroy(); } });
  req.on('end', () => { if (dead) return; try { cb(null, JSON.parse(s || '{}')); } catch (e) { cb(e); } });
  req.on('error', () => {});
}

http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (req.method === 'OPTIONS') { cors(res); res.writeHead(204); return res.end(); }

  // игроки подключаются сюда
  if (req.method === 'GET' && url === '/events') {
    if (clients.size >= MAX_CLIENTS) { res.writeHead(503); return res.end(); }
    cors(res);
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache, no-transform',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no'
    });
    res.write('retry: 3000\n\n');
    sseSend(res, 'state', stateNow());
    clients.add(res);
    req.on('close', () => clients.delete(res));
    return;
  }

  if (req.method === 'GET' && (url === '/' || url === '/health')) {
    return json(res, 200, { ok: true, online: clients.size });
  }

  // команды админа
  if (req.method === 'POST' && url.startsWith('/admin/')) {
    const ip = ipOf(req);
    if (blocked(ip)) return json(res, 429, { ok: false, error: 'too_many_attempts' });
    return readBody(req, (err, b) => {
      if (err) return json(res, 400, { ok: false, error: 'bad_json' });
      if (!keyOk(b.key)) { fail(ip); return json(res, 401, { ok: false, error: 'bad_key' }); }

      if (url === '/admin/login') {
        return json(res, 200, { ok: true, online: clients.size });
      }
      if (url === '/admin/lock') {
        if (!['open', 'closed', 'update'].includes(b.mode)) return json(res, 400, { ok: false, error: 'bad_mode' });
        lock = { mode: b.mode, text: b.mode === 'open' ? '' : String(b.text || '').trim().slice(0, 140) };
        persist();
        broadcast('lock', lock);
        return json(res, 200, { ok: true, online: clients.size });
      }
      if (url === '/admin/timer') {
        const ms = b.minutes !== undefined ? +b.minutes * 60000 : +b.days * 86400000;
        if (!isFinite(ms) || ms < 0 || ms > 365 * 86400000) return json(res, 400, { ok: false, error: 'bad_time' });
        updateAt = now() + ms;
        persist();
        broadcast('timer', { left: ms });
        return json(res, 200, { ok: true, online: clients.size });
      }
      if (url === '/admin/event') {
        if (!EVENT_IDS.includes(b.id)) return json(res, 400, { ok: false, error: 'bad_event' });
        const min = Math.min(240, Math.max(1, Math.floor(+b.minutes) || 10));
        events.set(b.id, now() + min * 60000);
        broadcast('event', { id: b.id, left: min * 60000 });
        return json(res, 200, { ok: true, online: clients.size });
      }
      if (url === '/admin/message') {
        const text = String(b.text || '').trim().slice(0, 140);
        if (!text) return json(res, 400, { ok: false, error: 'empty' });
        lastMsg = { id: rid(), text, ts: now() };
        broadcast('msg', { id: lastMsg.id, text });
        return json(res, 200, { ok: true, online: clients.size });
      }
      if (url === '/admin/stop') {
        if (b.id) { events.delete(b.id); broadcast('stop', { id: b.id }); }
        else { events.clear(); broadcast('stop', {}); }
        return json(res, 200, { ok: true, online: clients.size });
      }
      return json(res, 404, { ok: false, error: 'not_found' });
    });
  }

  json(res, 404, { ok: false, error: 'not_found' });
}).listen(PORT, () => console.log('Сервер рассылки запущен на порту ' + PORT));
