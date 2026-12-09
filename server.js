// Zero-dependency server: static pages + live name list over Server-Sent Events.
// Names persist to Upstash Redis when UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN are set.
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 3000;
const MAX_NAMES = 300;
const REDIS_URL = process.env.UPSTASH_REDIS_REST_URL;
const REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
const REDIS_KEY = 'prize_wheel_names';
const HOST_PIN = process.env.HOST_PIN || '';

let names = []; // [{id, name}]
let nextId = 1;
let entriesOpen = true;
const clients = new Set();
const hits = new Map(); // ip -> [timestamps]

const pages = {
  '/': 'host.html',
  '/join': 'join.html',
  '/watch': 'watch.html',
  '/qr': 'qr.html',
  '/qrcode.js': 'qrcode.js',
  '/theme.css': 'theme.css',
};
const types = { '.js': 'text/javascript', '.css': 'text/css', '.html': 'text/html; charset=utf-8' };

// --- Redis helpers (REST API, no dependencies) ---
async function redisGet() {
  if (!REDIS_URL || !REDIS_TOKEN) return null;
  try {
    const res = await fetch(`${REDIS_URL}/get/${REDIS_KEY}`, {
      headers: { Authorization: `Bearer ${REDIS_TOKEN}` },
    });
    const json = await res.json();
    return json.result ? JSON.parse(json.result) : null;
  } catch (e) {
    console.error('Redis GET failed:', e.message);
    return null;
  }
}

async function redisSave() {
  if (!REDIS_URL || !REDIS_TOKEN) return;
  try {
    const value = JSON.stringify({ nextId, names });
    const res = await fetch(`${REDIS_URL}`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${REDIS_TOKEN}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(['SET', REDIS_KEY, value]),
    });
    const json = await res.json();
    if (json.error) console.error('Redis SET error:', json.error);
  } catch (e) {
    console.error('Redis SET failed:', e.message);
  }
}

async function loadFromRedis() {
  const data = await redisGet();
  if (data && Array.isArray(data.names)) {
    names = data.names;
    nextId = data.nextId || (names.length ? Math.max(...names.map((n) => n.id)) + 1 : 1);
    console.log(`Loaded ${names.length} names from Redis`);
  }
}

// --- Core helpers ---
function broadcast() {
  const data = `data: ${JSON.stringify(names)}\n\n`;
  for (const res of clients) res.write(data);
}

function broadcastEvent(event, data) {
  const msg = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const res of clients) res.write(msg);
}

function limited(ip) {
  const now = Date.now();
  const arr = (hits.get(ip) || []).filter((t) => now - t < 60000);
  arr.push(now);
  hits.set(ip, arr);
  return arr.length > 120; // high because a whole room often shares one wifi IP
}

function readJson(req) {
  return new Promise((resolve) => {
    let body = '';
    req.on('data', (c) => {
      body += c;
      if (body.length > 2000) req.destroy();
    });
    req.on('end', () => {
      try { resolve(JSON.parse(body || '{}')); } catch { resolve({}); }
    });
  });
}

function send(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(obj));
}

// --- HTTP Server ---
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();

  if (req.method === 'GET' && pages[url.pathname]) {
    res.writeHead(200, { 'Content-Type': types[path.extname(pages[url.pathname])] });
    return fs.createReadStream(path.join(__dirname, 'public', pages[url.pathname])).pipe(res);
  }

  if (url.pathname === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    return res.end('ok');
  }

  if (req.method === 'GET' && url.pathname === '/api/info') {
    const ips = Object.values(require('os').networkInterfaces()).flat().filter((i) => i.family === 'IPv4' && !i.internal).map((i) => i.address);
    return send(res, 200, { ips });
  }

  if (req.method === 'GET' && url.pathname === '/api/status') {
    return send(res, 200, { entriesOpen });
  }

  if (req.method === 'POST' && url.pathname === '/api/entries') {
    const body = await readJson(req);
    entriesOpen = !!body.open;
    broadcastEvent('entries', { open: entriesOpen });
    return send(res, 200, { ok: true, entriesOpen });
  }

  if (req.method === 'GET' && url.pathname === '/events') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      Connection: 'keep-alive',
    });
    res.write(`data: ${JSON.stringify(names)}\n\n`);
    clients.add(res);
    const ping = setInterval(() => res.write(': ping\n\n'), 25000);
    req.on('close', () => { clearInterval(ping); clients.delete(res); });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/api/join') {
    if (!entriesOpen) return send(res, 403, { error: 'Entries are closed.' });
    if (limited(ip)) return send(res, 429, { error: 'Too many attempts. Wait a minute.' });
    const { name } = await readJson(req);
    const clean = String(name || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 30);
    if (!clean) return send(res, 400, { error: 'Please enter a name.' });
    if (names.length >= MAX_NAMES) return send(res, 400, { error: 'The wheel is full.' });
    if (names.some((n) => n.name.toLowerCase() === clean.toLowerCase()))
      return send(res, 409, { error: 'That name is already on the wheel.' });
    names.push({ id: nextId++, name: clean });
    broadcast();
    redisSave(); // fire and forget
    return send(res, 200, { ok: true, name: clean });
  }

  if (req.method === 'POST' && url.pathname === '/api/spin') {
    const body = await readJson(req);
    broadcastEvent('spin', { targetAngle: body.targetAngle });
    return send(res, 200, { ok: true });
  }

  if (req.method === 'POST' && url.pathname === '/api/winner') {
    const body = await readJson(req);
    broadcastEvent('winner', { name: body.name });
    return send(res, 200, { ok: true });
  }

  if (req.method === 'POST' && url.pathname === '/api/dismiss') {
    broadcastEvent('dismiss', {});
    return send(res, 200, { ok: true });
  }

  if (req.method === 'POST' && url.pathname === '/api/remove') {
    const body = await readJson(req);
    names = names.filter((n) => n.id !== body.id);
    broadcast();
    redisSave();
    return send(res, 200, { ok: true });
  }

  if (req.method === 'POST' && url.pathname === '/api/reset') {
    const body = await readJson(req);
    if (HOST_PIN && body.pin !== HOST_PIN) {
      return send(res, 403, { error: 'Invalid PIN.' });
    }
    names = [];
    broadcast();
    redisSave();
    return send(res, 200, { ok: true });
  }

  res.writeHead(404);
  res.end('Not found');
});

// --- Startup ---
(async () => {
  await loadFromRedis();
  server.listen(PORT, () => console.log(`Running on http://localhost:${PORT}`));
})();
