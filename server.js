// Zero-dependency server: static pages + live name list over Server-Sent Events.
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 3000;
const MAX_NAMES = 300;

let names = []; // [{id, name}]
let nextId = 1;
const clients = new Set();
const hits = new Map(); // ip -> [timestamps]

const pages = {
  '/': 'host.html',
  '/join': 'join.html',
  '/qrcode.js': 'qrcode.js',
  '/theme.css': 'theme.css',
};
const types = { '.js': 'text/javascript', '.css': 'text/css', '.html': 'text/html; charset=utf-8' };

function broadcast() {
  const data = `data: ${JSON.stringify(names)}\n\n`;
  for (const res of clients) res.write(data);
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

http.createServer(async (req, res) => {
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
    if (limited(ip)) return send(res, 429, { error: 'Too many attempts. Wait a minute.' });
    const { name } = await readJson(req);
    const clean = String(name || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 30);
    if (!clean) return send(res, 400, { error: 'Please enter a name.' });
    if (names.length >= MAX_NAMES) return send(res, 400, { error: 'The wheel is full.' });
    if (names.some((n) => n.name.toLowerCase() === clean.toLowerCase()))
      return send(res, 409, { error: 'That name is already on the wheel.' });
    names.push({ id: nextId++, name: clean });
    broadcast();
    return send(res, 200, { ok: true, name: clean });
  }

  if (req.method === 'POST' && (url.pathname === '/api/remove' || url.pathname === '/api/reset')) {
    const body = await readJson(req);
    if (url.pathname === '/api/reset') names = [];
    else names = names.filter((n) => n.id !== body.id);
    broadcast();
    return send(res, 200, { ok: true });
  }

  res.writeHead(404);
  res.end('Not found');
}).listen(PORT, () => console.log(`Running on http://localhost:${PORT}`));
