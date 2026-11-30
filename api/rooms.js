// 라이브룸 서버 함수
// - LiveKit: 방 만들기, 입장권(토큰) 발급, 방송 목록, 썸네일, 강퇴
// - 데이터 저장소(Upstash Redis): 계정, 채팅 기록, 좋아요, 팔로우, 차단 목록
// 필요한 환경 변수: LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET
//                 + Vercel Storage에서 Upstash Redis를 연결하면 자동으로 생기는 KV_REST_API_URL, KV_REST_API_TOKEN
const crypto = require('crypto');

const URL_WSS = (process.env.LIVEKIT_URL || '').trim();
const KEY = (process.env.LIVEKIT_API_KEY || '').trim();
const SECRET = (process.env.LIVEKIT_API_SECRET || '').trim();
const HTTP_URL = URL_WSS.replace(/^wss:/, 'https:').replace(/^ws:/, 'http:').replace(/\/$/, '');
const envEnd = (suffixes) => {
  for (const s of suffixes) { const k = Object.keys(process.env).find((n) => n === s || n.endsWith('_' + s)); if (k && process.env[k]) return process.env[k].trim(); }
  return '';
};
const DB_URL = envEnd(['KV_REST_API_URL', 'UPSTASH_REDIS_REST_URL']).replace(/\/$/, '');
const DB_TOKEN = envEnd(['KV_REST_API_TOKEN', 'UPSTASH_REDIS_REST_TOKEN']);

const ID_RE = /^[a-z0-9]{4}-[a-z0-9]{4}-[a-z0-9]{4}$/;
const USER_RE = /^[a-z0-9_]{4,16}$/;
const ABC = 'abcdefghjkmnpqrstuvwxyz23456789';

const b64u = (b) => Buffer.from(b).toString('base64').replace(/=+$/, '').replace(/\+/g, '-').replace(/\//g, '_');
const hmac = (s) => crypto.createHmac('sha256', SECRET).update(s).digest('hex');
const newId = () => {
  const bytes = crypto.randomBytes(12);
  let s = '';
  for (let i = 0; i < 12; i++) s += ABC[bytes[i] % ABC.length];
  return s.slice(0, 4) + '-' + s.slice(4, 8) + '-' + s.slice(8);
};
const clean = (v, n) => String(v || '').replace(/[\u0000-\u001f]/g, '').trim().slice(0, n);
class Oops extends Error { constructor(code, msg) { super(msg); this.code = code; } }

// ---------- LiveKit ----------
function token(grant, identity, name, ttlSec) {
  const now = Math.floor(Date.now() / 1000);
  const head = b64u(JSON.stringify({ alg: 'HS256', typ: 'JWT' }));
  const body = b64u(JSON.stringify({ iss: KEY, sub: identity || 'server', name: name || undefined, nbf: now - 10, exp: now + (ttlSec || 600), video: grant }));
  const sig = b64u(crypto.createHmac('sha256', SECRET).update(head + '.' + body).digest());
  return head + '.' + body + '.' + sig;
}
async function lk(method, data, grant) {
  const r = await fetch(HTTP_URL + '/twirp/livekit.RoomService/' + method, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + token(grant, 'server', '', 60) },
    body: JSON.stringify(data),
  });
  if (!r.ok) throw new Error('LiveKit ' + method + ' ' + r.status + ' ' + (await r.text()).slice(0, 200));
  return r.json();
}
const roomName = (kind, id) => (kind === 'live' ? 'l-' : 'r-') + id;
const meta = (room) => { try { return JSON.parse(room.metadata || '{}'); } catch (e) { return {}; } };
const count = (room) => Number(room.num_participants ?? room.numParticipants ?? 0);
async function getRoom(kind, id) {
  const out = await lk('ListRooms', { names: [roomName(kind, id)] }, { roomList: true });
  return (out.rooms || [])[0] || null;
}
async function setMeta(name, m) { await lk('UpdateRoomMetadata', { room: name, metadata: JSON.stringify(m) }, { roomAdmin: true, room: name }); }
async function sendData(name, topic, obj) {
  await lk('SendData', { room: name, data: Buffer.from(JSON.stringify(obj)).toString('base64'), kind: 0, topic }, { roomAdmin: true, room: name });
}
async function kick(name, identity) {
  try { await lk('RemoveParticipant', { room: name, identity }, { roomAdmin: true, room: name }); } catch (e) { /* 이미 나간 경우 */ }
}

// ---------- 데이터 저장소 ----------
async function db(...cmds) {
  if (!DB_URL || !DB_TOKEN) throw new Oops(500, '데이터 저장소가 아직 연결되지 않았어요. Vercel Storage에서 Upstash Redis를 연결해 주세요.');
  const r = await fetch(DB_URL + '/pipeline', { method: 'POST', headers: { Authorization: 'Bearer ' + DB_TOKEN, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds) });
  if (!r.ok) throw new Error('DB ' + r.status + ' ' + (await r.text()).slice(0, 200));
  const out = await r.json();
  return out.map((x) => { if (x.error) throw new Error('DB ' + x.error); return x.result; });
}
const one = async (...cmd) => (await db(cmd))[0];

// ---------- 계정 ----------
const hashPw = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
function makeSession(u) {
  const body = b64u(JSON.stringify({ u, exp: Date.now() + 30 * 864e5 }));
  return body + '.' + hmac('sess:' + body);
}
function readSession(t) {
  const [body, sig] = String(t || '').split('.');
  if (!body || !sig || hmac('sess:' + body) !== sig) return null;
  try { const s = JSON.parse(Buffer.from(body, 'base64url').toString()); return s.exp > Date.now() && USER_RE.test(s.u) ? s.u : null; } catch (e) { return null; }
}
const needUser = (q) => { const u = readSession(q.auth); if (!u) throw new Oops(401, '로그인이 필요해요.'); return u; };

async function liveOwner(id, u) {
  if (!ID_RE.test(id)) throw new Oops(400, '잘못된 요청이에요.');
  const room = await getRoom('live', id);
  if (!room) throw new Oops(404, '이미 끝난 방송이에요.');
  const m = meta(room);
  if (u && m.owner !== u) throw new Oops(403, '방송자만 할 수 있어요.');
  return { room, m, name: 'l-' + id };
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!URL_WSS || !KEY || !SECRET) return res.status(500).json({ error: '서버 설정(LIVEKIT 환경 변수)이 비어 있어요.' });
  const q = req.method === 'GET' ? req.query || {} : req.body || {};
  const action = clean(q.action, 20);
  const kind = q.kind === 'live' ? 'live' : 'room';
  const id = clean(q.id, 14).toLowerCase();
  const ok = (j) => res.status(200).json(j);

  try {
    // ===== 계정 =====
    if (action === 'check') {
      const u = clean(q.username, 16).toLowerCase();
      if (!USER_RE.test(u)) throw new Oops(400, '영문 소문자·숫자·밑줄(_) 4~16자로 정해 주세요.');
      return ok({ available: !(await one('EXISTS', 'user:' + u)) });
    }
    if (action === 'signup' && req.method === 'POST') {
      const u = clean(q.username, 16).toLowerCase(), pw = String(q.password || '');
      if (!USER_RE.test(u)) throw new Oops(400, '아이디는 영문 소문자·숫자·밑줄(_) 4~16자로 정해 주세요.');
      if (pw.length < 8 || pw.length > 64) throw new Oops(400, '비밀번호는 8자 이상이어야 해요.');
      const salt = crypto.randomBytes(16).toString('hex');
      const done = await one('SET', 'user:' + u, JSON.stringify({ u, salt, hash: hashPw(pw, salt), created: Date.now() }), 'NX');
      if (!done) throw new Oops(409, '이미 쓰고 있는 아이디예요.');
      return ok({ username: u, auth: makeSession(u) });
    }
    if (action === 'login' && req.method === 'POST') {
      const u = clean(q.username, 16).toLowerCase(), pw = String(q.password || '');
      if (await one('GET', 'lock:' + u)) throw new Oops(429, '로그인을 너무 많이 틀렸어요. 5분 뒤 다시 해 주세요.');
      const raw = USER_RE.test(u) ? await one('GET', 'user:' + u) : null;
      const rec = raw ? JSON.parse(raw) : null;
      const good = rec && crypto.timingSafeEqual(Buffer.from(hashPw(pw, rec.salt), 'hex'), Buffer.from(rec.hash, 'hex'));
      if (!good) {
        if (USER_RE.test(u)) { const [n] = await db(['INCR', 'fail:' + u], ['EXPIRE', 'fail:' + u, 300]); if (n >= 10) await one('SET', 'lock:' + u, 1, 'EX', 300); }
        throw new Oops(401, '아이디 또는 비밀번호가 맞지 않아요.');
      }
      return ok({ username: u, auth: makeSession(u) });
    }
    if (action === 'me') {
      const u = needUser(q);
      const [blocked, lives] = await db(['SMEMBERS', 'block:' + u], ['LRANGE', 'lives:' + u, 0, 19]);
      return ok({ username: u, blocked: (blocked || []).sort(), lives: (lives || []).map((x) => JSON.parse(x)) });
    }
    if (action === 'unblock' && req.method === 'POST') {
      const u = needUser(q);
      await one('SREM', 'block:' + u, clean(q.username, 16).toLowerCase());
      return ok({ ok: true });
    }
    if (action === 'chatlog') {
      const u = needUser(q);
      if (!ID_RE.test(id)) throw new Oops(400, '잘못된 요청이에요.');
      const owner = await one('GET', 'owner:' + id);
      if (owner !== u) throw new Oops(403, '내 방송의 채팅만 볼 수 있어요.');
      const list = await one('LRANGE', 'chat:' + id, 0, -1);
      return ok({ chat: (list || []).map((x) => JSON.parse(x)) });
    }

    // ===== 방 만들기 =====
    if (action === 'create' && req.method === 'POST') {
      const nid = newId();
      const name = roomName(kind, nid);
      if (kind === 'live') {
        const u = needUser(q);
        const title = clean(q.title, 30) || u + '님의 방송';
        const m = { title, by: u, owner: u, started: Date.now() };
        await lk('CreateRoom', { name, empty_timeout: 60, departure_timeout: 20, max_participants: 0, metadata: JSON.stringify(m) }, { roomCreate: true });
        await db(['SET', 'owner:' + nid, u, 'EX', 30 * 86400], ['LPUSH', 'lives:' + u, JSON.stringify({ id: nid, title, started: m.started })], ['LTRIM', 'lives:' + u, 0, 19]);
        const t = token({ room: name, roomJoin: true, canPublish: true, canSubscribe: true, canPublishData: false }, 'host-' + u, u, 6 * 3600);
        return ok({ id: nid, url: URL_WSS, token: t });
      }
      const nick = clean(q.name, 10) || '방장';
      const pw = clean(q.password, 12);
      const m = { title: clean(q.title, 20) || '비밀방', max: Math.min(4, Math.max(2, Number(q.max) || 4)), pwh: pw ? hmac('pw:' + nid + ':' + pw) : '', locked: false, by: nick };
      await lk('CreateRoom', { name, empty_timeout: 300, departure_timeout: 20, max_participants: m.max, metadata: JSON.stringify(m) }, { roomCreate: true });
      return ok({ id: nid, hostKey: hmac('host:' + name), url: URL_WSS });
    }

    // ===== 방 정보 =====
    if (action === 'info') {
      if (!ID_RE.test(id)) throw new Oops(400, '링크가 올바르지 않아요.');
      const room = await getRoom(kind, id);
      if (!room) throw new Oops(404, kind === 'live' ? '이미 끝난 방송이에요.' : '방이 없거나 이미 끝났어요.');
      const m = meta(room);
      return ok({ title: m.title, by: m.by, max: m.max, n: count(room), hasPassword: !!m.pwh, locked: !!m.locked });
    }

    // ===== 입장권 =====
    if (action === 'join' && req.method === 'POST') {
      if (!ID_RE.test(id)) throw new Oops(400, '링크가 올바르지 않아요.');
      const room = await getRoom(kind, id);
      if (!room) throw new Oops(404, kind === 'live' ? '이미 끝난 방송이에요.' : '방이 없거나 이미 끝났어요.');
      const m = meta(room);
      const name = roomName(kind, id);
      if (kind === 'live') {
        const u = readSession(q.auth);
        let extra = { likes: 0, followers: 0, following: false, chat: [] };
        if (DB_URL) {
          const [blocked, likes, followers, following, chat] = await db(
            ['SISMEMBER', 'block:' + m.owner, u || '-'], ['GET', 'likes:' + id], ['SCARD', 'followers:' + m.owner],
            ['SISMEMBER', 'followers:' + m.owner, u || '-'], ['LRANGE', 'chat:' + id, -50, -1]);
          if (u && blocked) throw new Oops(403, '방송자가 차단한 계정이라 볼 수 없어요.');
          extra = { likes: Number(likes) || 0, followers: followers || 0, following: !!following, chat: (chat || []).map((x) => JSON.parse(x)) };
        }
        const identity = u ? 'u-' + u : 'g-' + crypto.randomBytes(4).toString('hex');
        if (u && u === m.owner) throw new Oops(400, '내 방송은 방송 중 화면에서 볼 수 있어요.');
        const t = token({ room: name, roomJoin: true, canPublish: false, canSubscribe: true, canPublishData: false }, identity, u || '손님', 6 * 3600);
        return ok({ token: t, url: URL_WSS, title: m.title, by: m.by, me: u, ...extra });
      }
      const nick = clean(q.name, 10);
      if (!nick) throw new Oops(400, '닉네임을 적어 주세요.');
      const isHost = q.hostKey && q.hostKey === hmac('host:' + name);
      if (m.locked && !isHost) throw new Oops(403, '방장이 방을 잠갔어요.');
      if (m.pwh && !isHost && hmac('pw:' + id + ':' + clean(q.password, 12)) !== m.pwh) throw new Oops(403, '비밀번호가 맞지 않아요.');
      if (count(room) >= (m.max || 4)) throw new Oops(403, '자리가 다 찼어요.');
      const t = token({ room: name, roomJoin: true, canPublish: true, canSubscribe: true, canPublishData: true }, (isHost ? 'host-' : 'u-') + crypto.randomBytes(4).toString('hex'), nick, 6 * 3600);
      return ok({ token: t, url: URL_WSS, title: m.title, max: m.max, isHost: !!isHost });
    }

    // ===== 방송 목록 =====
    if (action === 'lives') {
      const out = await lk('ListRooms', {}, { roomList: true });
      const lives = (out.rooms || []).filter((r) => String(r.name).startsWith('l-')).map((r) => {
        const m = meta(r);
        return { id: r.name.slice(2), title: m.title, by: m.by, viewers: Math.max(0, count(r) - 1), started: m.started, thumb: m.thumb || '', ts: m.ts || 0 };
      }).filter((l) => ID_RE.test(l.id));
      return ok({ lives });
    }

    // ===== 방송 안에서: 채팅 · 좋아요 · 팔로우 =====
    if (action === 'chat' && req.method === 'POST') {
      const u = needUser(q);
      const text = clean(q.text, 100);
      if (!text) throw new Oops(400, '채팅을 입력해 주세요.');
      const { m, name } = await liveOwner(id);
      if (await one('SISMEMBER', 'block:' + m.owner, u)) throw new Oops(403, '방송자가 차단해서 채팅할 수 없어요.');
      if (!(await one('SET', 'rl:' + u, 1, 'PX', 700, 'NX'))) throw new Oops(429, '조금 천천히 보내 주세요.');
      const msg = { id: crypto.randomBytes(5).toString('hex'), u, t: text, ts: Date.now(), host: u === m.owner };
      await db(['RPUSH', 'chat:' + id, JSON.stringify(msg)], ['LTRIM', 'chat:' + id, -500, -1], ['EXPIRE', 'chat:' + id, 30 * 86400]);
      await sendData(name, 'chat', msg);
      return ok({ msg });
    }
    if (action === 'like' && req.method === 'POST') {
      const u = needUser(q);
      const { name } = await liveOwner(id);
      if (!(await one('SET', 'rll:' + u, 1, 'PX', 300, 'NX'))) return ok({ skipped: true });
      const [n] = await db(['INCR', 'likes:' + id], ['EXPIRE', 'likes:' + id, 30 * 86400]);
      await sendData(name, 'like', { n });
      return ok({ n });
    }
    if (action === 'follow' && req.method === 'POST') {
      const u = needUser(q);
      const target = clean(q.target, 16).toLowerCase();
      if (!USER_RE.test(target) || target === u) throw new Oops(400, '팔로우할 수 없어요.');
      const on = !!q.on;
      const [, , n] = await db(on ? ['SADD', 'followers:' + target, u] : ['SREM', 'followers:' + target, u],
        on ? ['SADD', 'following:' + u, target] : ['SREM', 'following:' + u, target], ['SCARD', 'followers:' + target]);
      return ok({ following: on, followers: n });
    }

    // ===== 방송자 전용: 강퇴 · 차단 · 썸네일 · 종료 =====
    if ((action === 'kick' || action === 'ban') && req.method === 'POST') {
      const u = needUser(q);
      const { name } = await liveOwner(id, u);
      const identity = clean(q.identity, 40);
      if (!/^(u|g)-[a-z0-9_]+$/.test(identity)) throw new Oops(400, '내보낼 사람을 찾지 못했어요.');
      if (action === 'ban') {
        if (!identity.startsWith('u-')) throw new Oops(400, '손님(로그인 안 한 사람)은 계정이 없어서 강퇴만 할 수 있어요.');
        await one('SADD', 'block:' + u, identity.slice(2));
      }
      await kick(name, identity);
      await sendData(name, 'sys', { t: (action === 'ban' ? '방송자가 한 시청자를 차단했어요' : '방송자가 한 시청자를 내보냈어요') }).catch(() => {});
      return ok({ ok: true });
    }
    if (action === 'thumb' && req.method === 'POST') {
      const u = needUser(q);
      const { room, name } = await liveOwner(id, u);
      const t = String(q.thumb || '');
      if (!t.startsWith('data:image/jpeg;base64,') || t.length > 14000) throw new Oops(400, '썸네일이 너무 커요.');
      const m = meta(room); m.thumb = t; m.ts = Date.now();
      await setMeta(name, m);
      return ok({ ok: true });
    }
    if (action === 'end' && req.method === 'POST') {
      const u = needUser(q);
      const { name } = await liveOwner(id, u);
      await lk('DeleteRoom', { room: name }, { roomCreate: true });
      return ok({ ok: true });
    }

    // ===== 비밀방: 방장 잠그기 =====
    if (action === 'lock' && req.method === 'POST') {
      if (!ID_RE.test(id)) throw new Oops(400, '잘못된 요청이에요.');
      const name = roomName('room', id);
      if (q.hostKey !== hmac('host:' + name)) throw new Oops(403, '방장만 할 수 있어요.');
      const room = await getRoom('room', id);
      if (!room) throw new Oops(404, '방이 없어요.');
      const m = meta(room); m.locked = !!q.locked;
      await setMeta(name, m);
      return ok({ ok: true });
    }

    throw new Oops(400, '알 수 없는 요청이에요.');
  } catch (e) {
    if (e instanceof Oops) return res.status(e.code).json({ error: e.message });
    console.error(e);
    return res.status(502).json({ error: '서버에서 문제가 생겼어요. 잠시 뒤 다시 해 주세요.' });
  }
};
