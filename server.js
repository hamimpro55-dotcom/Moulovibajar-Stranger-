const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const app = express();
app.set('trust proxy', 1);
app.use(express.static(__dirname + '/public'));
const server = http.createServer(app);
const crypto = require('crypto');
const KEY = process.env.ADMIN_KEY || '';
const log = []; let nextId = 1; const fails = new Map();
const hash = v => crypto.createHash('sha256').update(String(v)).digest();
function auth(req, res, next) {
  const ip = req.ip, f = fails.get(ip) || { n: 0, t: 0 };
  if (f.n >= 5 && Date.now() - f.t < 9e5) return res.sendStatus(429);
  if (!KEY || !crypto.timingSafeEqual(hash(req.get('x-key') || ''), hash(KEY))) {
    fails.set(ip, { n: f.n >= 5 ? 1 : f.n + 1, t: Date.now() });
    return res.sendStatus(401);
  }
  fails.delete(ip); next();
}
app.get('/api/admin', auth, (req, res) => {
  const all = [...io.sockets.sockets.values()];
  res.json({
    online: all.length, waiting: waiting.length, chats: all.filter(x => x.partner).length / 2,
    reports: log.map(({ ip, ...r }) => ({ ...r, banned: (banned.get(ip) || 0) > Date.now() }))
  });
});
app.post('/api/admin/:act/:id', auth, (req, res) => {
  const r = log.find(x => x.id === Number(req.params.id));
  if (!r || !['ban', 'unban'].includes(req.params.act)) return res.sendStatus(404);
  if (req.params.act === 'unban') { banned.delete(r.ip); reports.delete(r.ip); }
  else {
    banned.set(r.ip, Date.now() + 7 * 864e5);
    for (const x of io.sockets.sockets.values()) if (x.ip === r.ip) { leave(x); x.emit('banned'); }
  }
  res.sendStatus(204);
});
const io = new Server(server, { maxHttpBufferSize: 4000 });

const AREAS = ['সদর','শ্রীমঙ্গল','কমলগঞ্জ','কুলাউড়া','রাজনগর','বড়লেখা','জুড়ী'];
let waiting = [];
const reports = new Map(); // ip -> Set of reporter ips
const banned = new Map();  // ip -> ban end time
const ipOf = s => (s.handshake.headers['x-forwarded-for'] || s.handshake.address).split(',').pop().trim();
const online = () => io.emit('online', io.engine.clientsCount);

function leave(s) {
  waiting = waiting.filter(x => x !== s);
  clearTimeout(s.timer);
  const p = s.partner;
  if (!p) return;
  s.partner = p.partner = null;
  p.emit('left');
}
function canMatch(a, b) {
  return a !== b && !a.blocked.has(b.ip) && !b.blocked.has(a.ip)
    && (!a.strict || a.area === b.area) && (!b.strict || b.area === a.area);
}
function find(s) {
  leave(s);
  const i = waiting.findIndex(o => canMatch(s, o));
  if (i < 0) {
    waiting.push(s);
    s.emit('waiting');
    // prefer own upazila for 8 seconds, then anyone
    s.timer = setTimeout(() => { if (s.strict) { s.strict = false; find(s); } }, 8000);
    return;
  }
  const o = waiting.splice(i, 1)[0];
  clearTimeout(o.timer);
  s.partner = o; o.partner = s; s.recent = []; o.recent = [];
  s.emit('matched', o.area); o.emit('matched', s.area);
}

io.on('connection', s => {
  s.ip = ipOf(s); s.blocked = new Set(); s.recent = []; s.last = 0;
  online();
  s.on('find', d => {
    if ((banned.get(s.ip) || 0) > Date.now()) return s.emit('banned');
    if (!d || d.adult !== true || !AREAS.includes(d.area)) return;
    s.area = d.area; s.wantNear = !!d.near; s.strict = s.wantNear;
    find(s);
  });
  s.on('msg', t => {
    if (!s.partner || typeof t !== 'string' || Date.now() - s.last < 400) return;
    t = t.trim().slice(0, 500);
    if (!t) return;
    s.last = Date.now();
    for (const [x, who] of [[s, 'নিজে'], [s.partner, 'অন্যজন']]) x.recent = [...x.recent, who + ': ' + t].slice(-10);
    s.emit('msg', { t, me: true }); s.partner.emit('msg', { t, me: false });
  });
  s.on('typing', () => s.partner && s.partner.emit('typing'));
  s.on('stop', () => leave(s));
  s.on('report', reason => {
    const p = s.partner;
    if (!p) return;
    const set = reports.get(p.ip) || new Set();
    set.add(s.ip); reports.set(p.ip, set);
    console.log('REPORT', new Date().toISOString(), String(reason).slice(0, 40), p.id);
    log.unshift({ id: nextId++, time: Date.now(), reason: String(reason).slice(0, 40), ip: p.ip,
      msgs: s.recent.map(m => m.replace(/^নিজে/, 'রিপোর্টকারী').replace(/^অন্যজন/, 'অভিযুক্ত')) });
    log.length = Math.min(log.length, 100);
    s.blocked.add(p.ip);
    leave(s);
    if (set.size >= 3) { banned.set(p.ip, Date.now() + 864e5); reports.delete(p.ip); p.emit('banned'); }
    s.emit('reported');
  });
  s.on('disconnect', () => { leave(s); online(); });
});
server.listen(process.env.PORT || 3000, () => console.log('running'));
