// 라이브룸 서버 함수 — LiveKit 방 만들기, 입장권(토큰) 발급, 방송 목록, 썸네일 저장
// Vercel 환경 변수 3개가 필요해요: LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET
const crypto = require('crypto');

const URL_WSS = (process.env.LIVEKIT_URL || '').trim();
const KEY = (process.env.LIVEKIT_API_KEY || '').trim();
const SECRET = (process.env.LIVEKIT_API_SECRET || '').trim();
const HTTP_URL = URL_WSS.replace(/^wss:/, 'https:').replace(/^ws:/, 'http:').replace(/\/$/, '');

const ID_RE = /^[a-z0-9]{4}-[a-z0-9]{4}-[a-z0-9]{4}$/;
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

// LiveKit 입장권(JWT) 만들기
function token(grant, identity, name, ttlSec) {
  const now = Math.floor(Date.now() / 1000);
  const head = b64u(JSON.stringify({ alg: 'HS256', typ: 'JWT' }));
  const body = b64u(JSON.stringify({
    iss: KEY, sub: identity || 'server', name: name || undefined,
    nbf: now - 10, exp: now + (ttlSec || 600), video: grant,
  }));
  const sig = b64u(crypto.createHmac('sha256', SECRET).update(head + '.' + body).digest());
  return head + '.' + body + '.' + sig;
}

// LiveKit 서버 API 호출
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
async function setMeta(name, m) {
  await lk('UpdateRoomMetadata', { room: name, metadata: JSON.stringify(m) }, { roomAdmin: true, room: name });
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!URL_WSS || !KEY || !SECRET) return res.status(500).json({ error: '서버 설정(LIVEKIT 환경 변수)이 비어 있어요.' });
  const q = req.method === 'GET' ? req.query || {} : req.body || {};
  const action = clean(q.action, 20);
  const kind = q.kind === 'live' ? 'live' : 'room';
  const id = clean(q.id, 14).toLowerCase();

  try {
    // 방 만들기 (비밀방 또는 1인 방송)
    if (action === 'create' && req.method === 'POST') {
      const nid = newId();
      const name = roomName(kind, nid);
      const nick = clean(q.name, 10) || '방장';
      const pw = clean(q.password, 12);
      const m = kind === 'live'
        ? { title: clean(q.title, 30) || nick + '님의 방송', by: nick, started: Date.now(), chat: q.chat !== false }
        : { title: clean(q.title, 20) || '비밀방', max: Math.min(4, Math.max(2, Number(q.max) || 4)), pwh: pw ? hmac('pw:' + nid + ':' + pw) : '', locked: false };
      await lk('CreateRoom', {
        name, empty_timeout: kind === 'live' ? 60 : 300, departure_timeout: 20,
        max_participants: kind === 'live' ? 0 : m.max, metadata: JSON.stringify(m),
      }, { roomCreate: true });
      const hostKey = hmac('host:' + name);
      const out = { id: nid, hostKey, url: URL_WSS };
      if (kind === 'live') {
        out.token = token({ room: name, roomJoin: true, canPublish: true, canSubscribe: true, canPublishData: true }, 'host-' + crypto.randomBytes(4).toString('hex'), nick, 6 * 3600);
      }
      return res.status(200).json(out);
    }

    // 방 정보 (입장 전 화면)
    if (action === 'info') {
      if (!ID_RE.test(id)) return res.status(400).json({ error: '링크가 올바르지 않아요.' });
      const room = await getRoom(kind, id);
      if (!room) return res.status(404).json({ error: kind === 'live' ? '이미 끝난 방송이에요.' : '방이 없거나 이미 끝났어요.' });
      const m = meta(room);
      return res.status(200).json({ title: m.title, by: m.by, max: m.max, n: count(room), hasPassword: !!m.pwh, locked: !!m.locked });
    }

    // 입장권 발급
    if (action === 'join' && req.method === 'POST') {
      if (!ID_RE.test(id)) return res.status(400).json({ error: '링크가 올바르지 않아요.' });
      const nick = clean(q.name, 10);
      if (!nick) return res.status(400).json({ error: '닉네임을 적어 주세요.' });
      const room = await getRoom(kind, id);
      if (!room) return res.status(404).json({ error: kind === 'live' ? '이미 끝난 방송이에요.' : '방이 없거나 이미 끝났어요.' });
      const m = meta(room);
      const name = roomName(kind, id);
      const isHost = q.hostKey && q.hostKey === hmac('host:' + name);
      let grant;
      if (kind === 'live') {
        grant = { room: name, roomJoin: true, canPublish: false, canSubscribe: true, canPublishData: true };
      } else {
        if (m.locked && !isHost) return res.status(403).json({ error: '방장이 방을 잠갔어요.' });
        if (m.pwh && !isHost && hmac('pw:' + id + ':' + clean(q.password, 12)) !== m.pwh) return res.status(403).json({ error: '비밀번호가 맞지 않아요.' });
        if (count(room) >= (m.max || 4)) return res.status(403).json({ error: '자리가 다 찼어요.' });
        grant = { room: name, roomJoin: true, canPublish: true, canSubscribe: true, canPublishData: true };
      }
      const identity = (isHost ? 'host-' : 'u-') + crypto.randomBytes(4).toString('hex');
      return res.status(200).json({ token: token(grant, identity, nick, 6 * 3600), url: URL_WSS, title: m.title, max: m.max, isHost: !!isHost });
    }

    // 방송 목록
    if (action === 'lives') {
      const out = await lk('ListRooms', {}, { roomList: true });
      const lives = (out.rooms || []).filter((r) => String(r.name).startsWith('l-')).map((r) => {
        const m = meta(r);
        return { id: r.name.slice(2), title: m.title, by: m.by, viewers: Math.max(0, count(r) - 1), started: m.started, thumb: m.thumb || '', ts: m.ts || 0 };
      }).filter((l) => ID_RE.test(l.id));
      return res.status(200).json({ lives });
    }

    // 방장만: 썸네일 저장 / 방 잠그기 / 방송 끝내기
    if (['thumb', 'lock', 'end'].includes(action) && req.method === 'POST') {
      if (!ID_RE.test(id)) return res.status(400).json({ error: '잘못된 요청이에요.' });
      const name = roomName(kind, id);
      if (q.hostKey !== hmac('host:' + name)) return res.status(403).json({ error: '방장만 할 수 있어요.' });
      if (action === 'end') {
        await lk('DeleteRoom', { room: name }, { roomCreate: true });
        return res.status(200).json({ ok: true });
      }
      const room = await getRoom(kind, id);
      if (!room) return res.status(404).json({ error: '방이 없어요.' });
      const m = meta(room);
      if (action === 'thumb') {
        const t = String(q.thumb || '');
        if (!t.startsWith('data:image/jpeg;base64,') || t.length > 14000) return res.status(400).json({ error: '썸네일이 너무 커요.' });
        m.thumb = t; m.ts = Date.now();
      } else {
        m.locked = !!q.locked;
      }
      await setMeta(name, m);
      return res.status(200).json({ ok: true });
    }

    return res.status(400).json({ error: '알 수 없는 요청이에요.' });
  } catch (e) {
    console.error(e);
    return res.status(502).json({ error: 'LiveKit 서버와 연결하지 못했어요. 잠시 뒤 다시 해 주세요.' });
  }
};
