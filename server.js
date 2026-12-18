'use strict';
/* =====================================================================================
   Human Physics Sandbox - multiplayer server  (Stage 29: NPC + prop + vehicle synchronisation)
   npm i ws   |   node server.js   (PORT env var is honoured, default 8080)

   Players / rooms (unchanged protocol from Stage 26)
     C->S  {t:'join', mode:'quick'|'create'|'code', code, token, name}
     S->C  {t:'joined', id, token, code}      {t:'error', msg}
     S->C  {t:'list', players:[{id,name,on}]}  {t:'snap', s:[[id,x,y,z,yaw],...]}
     C->S  {t:'state', s:[x,y,z,yaw]}          {t:'leave'}

   NPCs (new).  The server owns the NPC REGISTRY of every room: stable ids, owner, identity
   (seed + spawn arguments + look), authoritative state (meta) and the latest pose of each NPC.
   The physics / AI of one NPC is simulated by its owner's client (the ragdoll engine lives in
   the browser); everybody else renders it as a puppet. The server validates who may change what,
   stores everything needed for late joiners, relays deltas only, and cleans up on leave/delete.
     C->S  {t:'npc_adds', list:[{key,seed,sp,look,meta}]}   register NPCs the client created
     S->C  {t:'npc_add',  list:[{id,key,owner,seed,sp,look,meta}]}   (to everyone in the room)
     C->S  {t:'npc_meta', id, m:{...changed keys}}          owner only -> relayed + stored
     C->S  {t:'npc_del',  ids:[..]}                          any player -> relayed + removed
     C->S  {t:'npc_hit'|'npc_act', id, ...}                 forwarded to the owner only
     C->S  {t:'npc_fx',   id, k, ...}                        owner only -> relayed (not stored)
     C->S  {t:'world', map}                                  room level; adopted by late joiners
     S->C  {t:'npc_sync', map, npcs:[...]}                   full state for a (re)joining client
     C->S  {t:'prop_adds', list:[{key,st,kind,args,seed,tp,pos}]}  props (crates, barrels, furniture, glass...) - st = map prop keyed by build order
     S->C  {t:'prop_add'|'prop_sync'|'prop_del'|'prop_owner'|'prop_clear'|'prop_fx'}   C->S {t:'prop_claim'|'prop_del'|'prop_hit'|'prop_fx'}
     binary type 2  prop poses [u8 2][u8 0][u16 count] + 24-byte records (id u32, pos f32x3, quat i16x4)
     binary type 1  poses [u8 1][u8 parts][u16 count] + fixed-size records (owner -> server -> others)

   Vehicles (new, Stage 29).  Same model: the client that spawned / is driving a car simulates it, the server keeps the registry.
     C->S  {t:'veh_adds', list:[{key,type,paint,pos,yaw,meta}]}   register cars this client spawned
     S->C  {t:'veh_add', list:[{id,key,owner,type,paint,pos,yaw,meta,fx}]}   (everyone, incl. the registrant -> binds by key)
     S->C  {t:'veh_sync', vehs:[...]}                              full state for a (re)joining client
     C->S  {t:'veh_meta', id, m:{hp,dd,lt,sr,gl,bk,pc,dr}}        owner only -> relayed + stored (damage state, lights, driver)
     C->S  {t:'veh_fx', id, k, a}                                   owner only -> relayed; dents ('d') and blood ('s') are stored for late joiners, 'rp' (repair) clears them
     C->S  {t:'veh_claim', id}  S->C {t:'veh_owner', ids, owner}    climbing into a car makes you its simulator (refused while someone else drives it)
     C->S  {t:'veh_hit', id, k, ...}                                shots / blasts / repair / flip aimed at a car -> forwarded to its owner
     C->S  {t:'veh_del', ids}   S->C {t:'veh_del'|'veh_clear'}
     binary type 3  vehicle poses [u8 3][u8 0][u16 count] + 36-byte records (id u32, pos f32x3, quat i16x4, vel i16x3 cm/s, steer i8, flags u8, rpm u8, gear u8, thr i8, brk u8)
     {t:'state', s:[x,y,z,yaw,curW,pitch,spd,hp,fl,cr,driving]}   (11th value: 1 while the player sits in a car)

   Smartphone (Stage 69).  Player-to-player text messages and text-only call sessions, relayed inside the room.
     C->S  {t:'ph_msg', to:id, text, cid, c}      S->to {t:'ph_msg', from, name, text, ts, c}     S->sender {t:'ph_ok', cid, ts} | {t:'ph_fail', cid, why}
           (c:1 = sent during a call; only accepted while both players are in the same ACTIVE call)
     C->S  {t:'ph_call', op:'dial', to:id} | {op:'accept'} | {op:'decline'} | {op:'end'}
     S->C  {t:'ph_call', op:'ring'|'active'|'end'|'fail', ...}   The server owns call state (one call per player) and ends it on disconnect / leave.
   ===================================================================================== */
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = +process.env.PORT || 8080;
const MAX_PLAYERS = 8;            // per room
const GRACE_MS = 30000;           // a dropped player may reconnect for this long
const NPC_ROOM_CAP = 150;         // NPCs per room
const NPC_PLAYER_CAP = 100;
const VEH_ROOM_CAP = 24;         // cars per room
const VEH_PLAYER_CAP = 8;         // cars per player
const VEH_FX_CAP = 120;           // stored dents / stains per car (late joiners replay them)
const VEH_TYPES = ['sedan', 'suv', 'van', 'police', 'sports'];
const PROP_ROOM_CAP = 700;        // props per room (map props + spawned props)       // NPCs per player
const SNAP_MS = 66;               // player snapshot broadcast
const MAX_PAYLOAD = 512 * 1024;
const PH_TEXT = 200;              // phone message length
const PH_RING_MS = 30000;         // an unanswered call stops ringing after this long
const PH_RATE = [8, 5000];        // max 8 phone messages per 5 s per player
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const rooms = new Map();          // code -> room
const tokens = new Map();         // token -> player
let nextPid = 1;

/* ---------------------------------- helpers ---------------------------------- */
const js = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };
const cleanName = n => (typeof n === 'string' ? n.replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 16) : '') || 'Player';
const num = v => (typeof v === 'number' && isFinite(v) ? v : 0);

function newCode() {
  for (let k = 0; k < 200; k++) {
    let c = '';
    for (let i = 0; i < 6; i++) c += CODE_CHARS[crypto.randomInt(CODE_CHARS.length)];
    if (!rooms.has(c)) return c;
  }
  throw new Error('no free room code');
}
function makeRoom(pub) {
  const r = { code: newCode(), pub: !!pub, players: new Map(), npcs: new Map(), nextNpc: 1, props: new Map(), nextProp: 1, vehs: new Map(), nextVeh: 1, gone: new Set(), map: null, dirty: false };
  rooms.set(r.code, r);
  return r;
}
function broadcast(room, o, except) {
  const s = JSON.stringify(o);
  for (const p of room.players.values()) if (p !== except && p.ws && p.ws.readyState === 1) p.ws.send(s);
}
function broadcastBin(room, buf, except) {
  for (const p of room.players.values()) {
    if (p === except || !p.ws || p.ws.readyState !== 1) continue;
    if (p.ws.bufferedAmount > 1 << 20) continue;           // slow client: drop this pose frame, the next one supersedes it
    p.ws.send(buf, { binary: true });
  }
}
function sendList(room) {
  broadcast(room, { t: 'list', players: [...room.players.values()].map(p => ({ id: p.id, name: p.name, on: p.on })) });
}
const npcDesc = n => ({ id: n.id, key: n.key, owner: n.owner, seed: n.seed, sp: n.sp, look: n.look, meta: n.meta, hl: n.holes });

/* ---------------------------------- NPC pose binary ---------------------------------- */
const REC_HEAD = 28;              // id u32 | aimW u8 | dir i8x3 | pelvis f32x3 | pelvis quat i16x4
const PART_BYTES = 14;            // 3 x i16 (mm, relative to the pelvis) + 4 x i16 quaternion
const recSize = parts => REC_HEAD + PART_BYTES * (parts - 1);

function handlePoses(p, buf) {
  const room = p.room;
  if (!room || buf.length < 4 || buf[0] !== 1) return;
  const parts = buf[1], count = buf.readUInt16LE(2), rs = recSize(parts);
  if (parts < 2 || parts > 40 || buf.length !== 4 + count * rs) return;
  const ok = [];
  for (let i = 0; i < count; i++) {
    const o = 4 + i * rs, n = room.npcs.get(buf.readUInt32LE(o));
    if (!n || n.owner !== p.id) continue;                    // only the owner may move an NPC
    n.pose = Buffer.from(buf.subarray(o, o + rs));
    n.parts = parts;
    ok.push(n.pose);
  }
  if (!ok.length) return;
  const out = ok.length === count ? buf : Buffer.concat([Buffer.from([1, parts, ok.length & 255, ok.length >> 8]), ...ok]);
  broadcastBin(room, out, p);
}

const PROP_REC = 24;
function handlePropPoses(p, buf) {
  const room = p.room;
  if (!room || buf.length < 4) return;
  const count = buf.readUInt16LE(2);
  if (buf.length !== 4 + count * PROP_REC) return;
  const ok = [];
  for (let i = 0; i < count; i++) {
    const o = 4 + i * PROP_REC, q = room.props.get(buf.readUInt32LE(o));
    if (!q || q.owner !== p.id) continue;                    // only the current owner may move a prop
    q.pose = Buffer.from(buf.subarray(o, o + PROP_REC));
    ok.push(q.pose);
  }
  if (!ok.length) return;
  broadcastBin(room, ok.length === count ? buf : Buffer.concat([Buffer.from([2, 0, ok.length & 255, ok.length >> 8]), ...ok]), p);
}

const VEH_REC = 36;
function handleVehPoses(p, buf) {
  const room = p.room;
  if (!room || buf.length < 4) return;
  const count = buf.readUInt16LE(2);
  if (buf.length !== 4 + count * VEH_REC) return;
  const ok = [];
  for (let i = 0; i < count; i++) {
    const o = 4 + i * VEH_REC, q = room.vehs.get(buf.readUInt32LE(o));
    if (!q || q.owner !== p.id) continue;                    // only the current simulator may move a car
    q.pose = Buffer.from(buf.subarray(o, o + VEH_REC));
    ok.push(q.pose);
  }
  if (!ok.length) return;
  broadcastBin(room, ok.length === count ? buf : Buffer.concat([Buffer.from([3, 0, ok.length & 255, ok.length >> 8]), ...ok]), p);
}

/* ---------------------------------- Stage 31: hit validation ---------------------------------- */
const WIDS = ['pistol', 'revolver', 'smg', 'rifle', 'shotgun', 'sniper', 'bat', 'knife', 'crowbar'];
const HIT_CAP = [24, 12, 40, 33, 40, 8, 6, 9, 6];   // max player hits per second, per weapon
const PARTS = /^(head|torso|pelvis|(uarm|farm|thigh|shin)[LR])$/;
const vec = v => Array.isArray(v) && v.length === 3 && v.every(Number.isFinite);
function vetHit(p, n, m) {
  const w = m.w != null ? m.w : WIDS.indexOf(m.wo && m.wo.id);   // client-supplied damage tables are never forwarded
  if (!Number.isInteger(w) || w < 0 || w >= WIDS.length || typeof m.pn !== 'string' || !PARTS.test(m.pn) || !vec(m.pt) || !vec(m.d)) return null;
  const now = Date.now();
  if (n.pose && Math.hypot(m.pt[0] - n.pose.readFloatLE(8), m.pt[1] - n.pose.readFloatLE(12), m.pt[2] - n.pose.readFloatLE(16)) > 4) return null;
  if (m.c && (w > 5 || !p.used || !(now - p.used[w] < 30000))) return null;      // a gun the shooter has not held
  if (!p.win || now - p.win.at >= 1000) p.win = { at: now, n: {}, seen: new Map() };
  const k = m.c ? w : 'npc';
  p.win.n[k] = (p.win.n[k] || 0) + 1;
  if (p.win.n[k] > (m.c ? HIT_CAP[w] : 90)) return null;
  if (w !== 4) {                                                    // duplicate damage events (pellets excepted)
    const key = n.id + m.pn + k;
    if (now - p.win.seen.get(key) < 40) return null;
    p.win.seen.set(key, now);
  }
  return { t: 'npc_hit', id: n.id, pn: m.pn, pt: m.pt, d: m.d, w, c: m.c ? 1 : 0, from: p.id,
    e: Math.min(1, Math.max(.25, num(m.e) || 1)), ds: Math.min(125, Math.max(0, num(m.ds))), x: vec(m.x) ? m.x : null };
}

/* ---------------------------------- late joiners ---------------------------------- */
const vehDesc = q => ({ id: q.id, key: q.key, owner: q.owner, type: q.type, paint: q.paint, pos: q.pos, yaw: q.yaw, meta: q.meta, fx: q.fx });
function sendVehs(p) {
  const room = p.room, ws = p.ws;
  js(ws, { t: 'veh_sync', vehs: [...room.vehs.values()].map(vehDesc) });
  const poses = [...room.vehs.values()].filter(q => q.pose).map(q => q.pose);
  for (let i = 0; i < poses.length; i += 200) {
    const ch = poses.slice(i, i + 200);
    ws.send(Buffer.concat([Buffer.from([3, 0, ch.length & 255, ch.length >> 8]), ...ch]), { binary: true });
  }
}
const propDesc = q => ({ id: q.id, key: q.key, owner: q.owner, st: q.st, kind: q.kind, args: q.args, seed: q.seed, tp: q.tp, pos: q.pos });
function sendProps(p) {
  const room = p.room, ws = p.ws;
  js(ws, { t: 'prop_sync', props: [...room.props.values()].map(propDesc) });
  const poses = [...room.props.values()].filter(q => q.pose).map(q => q.pose);
  for (let i = 0; i < poses.length; i += 300) {
    const ch = poses.slice(i, i + 300);
    ws.send(Buffer.concat([Buffer.from([2, 0, ch.length & 255, ch.length >> 8]), ...ch]), { binary: true });
  }
}
function sendNpcState(p) {
  const room = p.room, ws = p.ws;
  js(ws, { t: 'npc_sync', map: room.map, npcs: [...room.npcs.values()].map(npcDesc) });
  const byParts = new Map();
  for (const n of room.npcs.values()) if (n.pose) { (byParts.get(n.parts) || byParts.set(n.parts, []).get(n.parts)).push(n.pose); }
  for (const [parts, list] of byParts) {
    for (let i = 0; i < list.length; i += 150) {
      const ch = list.slice(i, i + 150);
      ws.send(Buffer.concat([Buffer.from([1, parts, ch.length & 255, ch.length >> 8]), ...ch]), { binary: true });
    }
  }
  sendProps(p);
  sendVehs(p);
}


/* ---------------------------------- Stage 69: smartphone (messages + text calls) ---------------------------------- */
const phText = t => (typeof t === 'string' ? t.replace(/[\u0000-\u001f<>]/g, ' ').trim().slice(0, PH_TEXT) : '');
function phClearCall(p) { if (p.call) { clearTimeout(p.call.timer); p.call = null; } }
function phEnd(p, why) {              // ends p's call (if any) and tells the other side
  const c = p.call;
  if (!c) return;
  const o = p.room && p.room.players.get(c.with);
  phClearCall(p);
  if (o && o.call && o.call.with === p.id) { phClearCall(o); if (o.on) js(o.ws, { t: 'ph_call', op: 'end', why, with: p.id }); }
}
function onPhone(p, m) {
  const room = p.room;
  if (!room) return;
  if (m.t === 'ph_msg') {
    const to = room.players.get(m.to), cid = typeof m.cid === 'number' ? m.cid : 0;
    const fail = why => js(p.ws, { t: 'ph_fail', cid, to: m.to, why });
    const text = phText(m.text);
    if (!text) return fail('empty');
    if (!to || to === p) return fail('gone');
    if (!to.on) return fail('offline');
    const now = Date.now();
    if (!p.phWin || now - p.phWin.at >= PH_RATE[1]) p.phWin = { at: now, n: 0 };
    if (++p.phWin.n > PH_RATE[0]) return fail('slow');
    if (m.c && !(p.call && p.call.st === 'active' && p.call.with === to.id)) return fail('nocall');
    js(to.ws, { t: 'ph_msg', from: p.id, name: p.name, text, ts: now, c: m.c ? 1 : 0 });
    js(p.ws, { t: 'ph_ok', cid, ts: now });
    return;
  }
  if (m.t !== 'ph_call') return;
  switch (m.op) {
    case 'dial': {
      const to = room.players.get(m.to);
      if (!to || to === p) return js(p.ws, { t: 'ph_call', op: 'fail', why: 'gone' });
      if (!to.on) return js(p.ws, { t: 'ph_call', op: 'fail', why: 'offline' });
      if (p.call || to.call) return js(p.ws, { t: 'ph_call', op: 'fail', why: 'busy' });
      p.call = { with: to.id, st: 'out', timer: null };
      to.call = { with: p.id, st: 'in', timer: null };
      p.call.timer = setTimeout(() => {          // nobody picked up
        if (!p.call || p.call.st !== 'out') return;
        const t2 = room.players.get(to.id);
        phClearCall(p); if (t2) phClearCall(t2);
        js(p.ws, { t: 'ph_call', op: 'end', why: 'noanswer', with: to.id });
        if (t2 && t2.on) js(t2.ws, { t: 'ph_call', op: 'end', why: 'missed', with: p.id });
      }, PH_RING_MS);
      js(to.ws, { t: 'ph_call', op: 'ring', from: p.id, name: p.name });
      break;
    }
    case 'accept': {
      if (!p.call || p.call.st !== 'in') return;
      const o = room.players.get(p.call.with);
      if (!o || !o.call || o.call.with !== p.id || !o.on) { phClearCall(p); return js(p.ws, { t: 'ph_call', op: 'end', why: 'dropped', with: p.call ? p.call.with : null }); }
      clearTimeout(o.call.timer);
      p.call.st = o.call.st = 'active';
      js(o.ws, { t: 'ph_call', op: 'active', with: p.id });
      js(p.ws, { t: 'ph_call', op: 'active', with: o.id });
      break;
    }
    case 'decline': if (p.call && p.call.st === 'in') phEnd(p, 'declined'); break;
    case 'end': phEnd(p, p.call && p.call.st === 'active' ? 'ended' : 'cancelled'); break;
  }
}

/* ---------------------------------- players ---------------------------------- */
function removeNpcs(room, ids) {
  const gone = [];
  for (const id of ids) if (room.npcs.delete(id)) gone.push(id);
  if (gone.length) broadcast(room, { t: 'npc_del', ids: gone });
}
function removeProps(room, ids) {
  const gone = [];
  for (const id of ids) { const q = room.props.get(id); if (q && room.props.delete(id)) { gone.push(id); if (q.st) room.gone.add(q.key); } }   // remember destroyed map props so a joiner's own build does not resurrect them
  if (gone.length) broadcast(room, { t: 'prop_del', ids: gone });
}
function removePlayer(p) {
  clearTimeout(p.grace);
  tokens.delete(p.token);
  const room = p.room;
  if (!room) return;
  phEnd(p, 'dropped');
  p.room = null;
  room.players.delete(p.id);
  if (p.ws) { p.ws.player = null; }
  if (!room.players.size) { rooms.delete(room.code); return; }
  removeNpcs(room, [...room.npcs.values()].filter(n => n.owner === p.id).map(n => n.id));   // a leaver's NPCs leave with them
  const mine = [...room.props.values()].filter(q => q.owner === p.id);
  removeProps(room, mine.filter(q => !q.st).map(q => q.id));            // props they spawned leave too
  const keep = mine.filter(q => q.st), next = [...room.players.values()].find(x => x.on) || [...room.players.values()][0];
  if (keep.length && next) { keep.forEach(q => { q.owner = next.id; }); broadcast(room, { t: 'prop_owner', ids: keep.map(q => q.id), owner: next.id }); }   // map props stay, someone else simulates them
  const cars = [...room.vehs.values()].filter(q => q.owner === p.id);        // their cars stay parked: someone else simulates them
  if (cars.length && next) {
    cars.forEach(q => { q.owner = next.id; q.meta.dr = null; });
    broadcast(room, { t: 'veh_owner', ids: cars.map(q => q.id), owner: next.id });
    cars.forEach(q => broadcast(room, { t: 'veh_meta', id: q.id, m: { dr: null } }));
  }
  sendList(room);
}
function attach(p, ws) {
  if (p.ws && p.ws !== ws) { p.ws.player = null; try { p.ws.close(); } catch (e) {} }
  clearTimeout(p.grace);
  p.ws = ws; ws.player = p; p.on = true;
}
function onJoin(ws, m) {
  if (ws.player) return;
  const name = cleanName(m.name);
  /* reconnect: same token inside the grace window -> same player id, same NPCs, no duplicates */
  const old = typeof m.token === 'string' ? tokens.get(m.token) : null;
  if (old && old.room) {
    attach(old, ws);
    if (m.name) old.name = name;
    js(ws, { t: 'joined', id: old.id, token: old.token, code: old.room.code, resumed: true });
    sendList(old.room);
    sendNpcState(old);
    return;
  }
  let room = null;
  if (m.mode === 'quick') {
    for (const r of rooms.values()) if (r.pub && r.players.size < MAX_PLAYERS) { room = r; break; }
    if (!room) room = makeRoom(true);
  } else if (m.mode === 'create') {
    room = makeRoom(false);
  } else {
    const code = String(m.code || '').trim().toUpperCase();
    room = rooms.get(code);
    if (!room) return js(ws, { t: 'error', msg: m.token ? 'Room expired' : 'Room not found' });
  }
  if (room.players.size >= MAX_PLAYERS) return js(ws, { t: 'error', msg: 'Room full' });
  const p = { id: 'p' + nextPid++, name, token: crypto.randomBytes(16).toString('hex'), ws: null, on: true, room, s: null, grace: null };
  room.players.set(p.id, p);
  tokens.set(p.token, p);
  attach(p, ws);
  js(ws, { t: 'joined', id: p.id, token: p.token, code: room.code });
  sendList(room);
  sendNpcState(p);
}
function onClose(ws) {
  const p = ws.player;
  if (!p || p.ws !== ws) return;
  p.ws = null; p.on = false;
  phEnd(p, 'dropped');                    // a call never survives a dropped connection
  if (p.room) {
    sendList(p.room);
    p.grace = setTimeout(() => removePlayer(p), GRACE_MS);
  }
}

/* ---------------------------------- NPC messages ---------------------------------- */
function onNpc(p, m) {
  const room = p.room;
  if (!room) return;
  switch (m.t) {
    case 'npc_adds': {
      if (!Array.isArray(m.list)) return;
      const out = [];
      let mine = 0;
      for (const n of room.npcs.values()) if (n.owner === p.id) mine++;
      for (const d of m.list.slice(0, 100)) {
        if (!d || typeof d.key !== 'string' || d.key.length > 40 || !Array.isArray(d.sp)) continue;
        const dup = [...room.npcs.values()].find(n => n.owner === p.id && n.key === d.key);
        if (dup) { out.push(npcDesc(dup)); continue; }        // idempotent: a repeated registration never creates a second NPC
        if (room.npcs.size >= NPC_ROOM_CAP || mine >= NPC_PLAYER_CAP) { js(p.ws, { t: 'npc_full', key: d.key }); continue; }
        const n = { id: room.nextNpc++, key: d.key, owner: p.id, seed: d.seed >>> 0, sp: d.sp.slice(0, 6).map((v, i) => i === 3 || i === 5 ? (v == null ? null : String(v)) : num(v)),
          look: d.look && typeof d.look === 'object' ? d.look : null, meta: d.meta && typeof d.meta === 'object' ? d.meta : {}, pose: null, parts: 0, holes: [] };
        room.npcs.set(n.id, n); mine++;
        out.push(npcDesc(n));
      }
      if (out.length) broadcast(room, { t: 'npc_add', list: out });
      break;
    }
    case 'npc_meta': {
      const n = room.npcs.get(m.id);
      if (!n || n.owner !== p.id || !m.m || typeof m.m !== 'object') return;
      Object.assign(n.meta, m.m);
      broadcast(room, { t: 'npc_meta', id: n.id, m: m.m }, p);
      break;
    }
    case 'npc_del': {
      if (!Array.isArray(m.ids)) return;
      removeNpcs(room, m.ids.slice(0, 200).filter(id => room.npcs.has(id)));
      break;
    }
    case 'npc_hit': case 'npc_act': {          // an interaction aimed at an NPC is resolved by the NPC's owner
      const n = room.npcs.get(m.id);
      if (!n || n.owner === p.id) return;
      const o = room.players.get(n.owner);
      const out = m.t === 'npc_hit' ? vetHit(p, n, m) : Object.assign({}, m, { from: p.id });
      if (out && o && o.on) js(o.ws, out);
      break;
    }
    case 'npc_fx': {
      const n = room.npcs.get(m.id);
      if (!n || n.owner !== p.id) return;
      if (m.k === 'hl' && typeof m.pn === 'string' && Array.isArray(m.lp) && m.lp.length === 3) {   // remember wound holes so late joiners see the same blood
        n.holes.push([m.pn, num(m.lp[0]), num(m.lp[1]), num(m.lp[2]), num(m.r)]);
        if (n.holes.length > 80) n.holes.shift();
      }
      broadcast(room, m, p);
      break;
    }
    case 'world': {
      if (typeof m.map !== 'string' || m.map.length > 40) return;
      const changed = room.map !== m.map || m.reset;
      room.map = m.map;
      if (changed) { room.props.clear(); room.gone.clear(); room.vehs.clear(); broadcast(room, { t: 'prop_clear' }, p); broadcast(room, { t: 'veh_clear' }, p); }   // a new / reset level: the old props are gone for everybody
      broadcast(room, { t: 'world', map: m.map, reset: !!m.reset }, p);
      break;
    }
  }
}

function onProp(p, m) {
  const room = p.room;
  if (!room) return;
  switch (m.t) {
    case 'prop_adds': {
      if (!Array.isArray(m.list)) return;
      const out = [], mine = [], dead = [];
      for (const d of m.list.slice(0, 200)) {
        if (!d || typeof d.key !== 'string' || d.key.length > 40) continue;
        if (d.st && room.gone.has(d.key)) { dead.push(d.key); continue; }
        const dup = [...room.props.values()].find(q => q.key === d.key && (d.st || q.owner === p.id));
        if (dup) { if (d.st) mine.push(propDesc(dup)); continue; }      // statics: the first registrant wins; everyone else binds to it
        if (room.props.size >= PROP_ROOM_CAP) continue;
        const q = { id: room.nextProp++, key: d.key, owner: p.id, st: d.st ? 1 : 0, kind: typeof d.kind === 'string' ? d.kind : null,
          args: Array.isArray(d.args) ? d.args.slice(0, 8).map(num) : null, seed: d.seed >>> 0, tp: String(d.tp || '').slice(0, 20),
          pos: Array.isArray(d.pos) ? d.pos.slice(0, 3).map(num) : [0, 0, 0], pose: null };
        room.props.set(q.id, q);
        out.push(propDesc(q));
      }
      if (out.length) broadcast(room, { t: 'prop_add', list: out });
      if (mine.length) js(p.ws, { t: 'prop_add', list: mine });
      if (dead.length) js(p.ws, { t: 'prop_gone', keys: dead });
      break;
    }
    case 'prop_del': if (Array.isArray(m.ids)) removeProps(room, m.ids.slice(0, 300).filter(id => room.props.has(id))); break;
    case 'prop_claim': {                       // whoever grabs / drives a prop becomes its simulator
      const q = room.props.get(m.id);
      if (!q || q.owner === p.id) return;
      q.owner = p.id;
      broadcast(room, { t: 'prop_owner', ids: [q.id], owner: p.id });
      break;
    }
    case 'prop_hit': {
      const q = room.props.get(m.id);
      if (!q || q.owner === p.id) return;
      const o = room.players.get(q.owner);
      if (o && o.on) js(o.ws, Object.assign({}, m, { from: p.id }));
      break;
    }
    case 'prop_fx': {
      const q = room.props.get(m.id);
      if (!q || q.owner !== p.id) return;
      broadcast(room, m, p);
      break;
    }
  }
}

const HEX = /^#[0-9a-fA-F]{6}$/;
function cleanVehMeta(m) {
  const o = {};
  if (!m || typeof m !== 'object') return o;
  for (const k of ['hp', 'dd', 'lt', 'sr', 'gl', 'bk']) if (typeof m[k] === 'number' && isFinite(m[k])) o[k] = m[k];
  if (typeof m.pc === 'string' && HEX.test(m.pc)) o.pc = m.pc;
  if ('dr' in m) o.dr = typeof m.dr === 'string' ? m.dr.slice(0, 12) : null;
  return o;
}
function onVeh(p, m) {
  const room = p.room;
  if (!room) return;
  switch (m.t) {
    case 'veh_adds': {
      if (!Array.isArray(m.list)) return;
      const out = [], mine = [];
      let n = 0;
      for (const q of room.vehs.values()) if (q.owner === p.id) n++;
      for (const d of m.list.slice(0, 12)) {
        if (!d || typeof d.key !== 'string' || d.key.length > 40 || !VEH_TYPES.includes(d.type)) continue;
        const dup = [...room.vehs.values()].find(q => q.owner === p.id && q.key === d.key);
        if (dup) { mine.push(vehDesc(dup)); continue; }              // idempotent: a repeated registration never creates a second car
        if (room.vehs.size >= VEH_ROOM_CAP || n >= VEH_PLAYER_CAP) { js(p.ws, { t: 'veh_full', key: d.key }); continue; }
        const q = { id: room.nextVeh++, key: d.key, owner: p.id, type: d.type, paint: typeof d.paint === 'string' && HEX.test(d.paint) ? d.paint : '#b3262d',
          pos: Array.isArray(d.pos) ? d.pos.slice(0, 3).map(num) : [0, 1, 0], yaw: num(d.yaw), meta: cleanVehMeta(d.meta), fx: [], pose: null };
        room.vehs.set(q.id, q); n++;
        out.push(vehDesc(q));
      }
      if (out.length) broadcast(room, { t: 'veh_add', list: out });      // everyone, the registrant too (it binds its local car by key)
      if (mine.length) js(p.ws, { t: 'veh_add', list: mine });
      break;
    }
    case 'veh_del': if (Array.isArray(m.ids)) {
      const gone = m.ids.slice(0, 50).filter(id => room.vehs.delete(id));
      if (gone.length) broadcast(room, { t: 'veh_del', ids: gone });
    } break;
    case 'veh_claim': {                         // climbing into a car makes you its simulator, unless somebody else is driving it
      const q = room.vehs.get(m.id);
      if (!q || q.owner === p.id) return;
      const o = room.players.get(q.owner);
      if (q.meta.dr && q.meta.dr === q.owner && o && o.on) { js(p.ws, { t: 'veh_owner', ids: [q.id], owner: q.owner }); return; }
      q.owner = p.id;
      broadcast(room, { t: 'veh_owner', ids: [q.id], owner: p.id });
      break;
    }
    case 'veh_meta': {
      const q = room.vehs.get(m.id);
      if (!q || q.owner !== p.id) return;
      const c = cleanVehMeta(m.m);
      Object.assign(q.meta, c);
      broadcast(room, { t: 'veh_meta', id: q.id, m: c }, p);
      break;
    }
    case 'veh_fx': {
      const q = room.vehs.get(m.id);
      if (!q || q.owner !== p.id || typeof m.k !== 'string' || m.k.length > 4) return;
      const a = Array.isArray(m.a) ? m.a.slice(0, 8).map(num) : null;
      if (m.k === 'd' || m.k === 's') { q.fx.push({ k: m.k, a }); if (q.fx.length > VEH_FX_CAP) q.fx.shift(); }
      else if (m.k === 'rp') q.fx = [];
      broadcast(room, { t: 'veh_fx', id: q.id, k: m.k, a }, p);
      break;
    }
    case 'veh_hit': {                           // a shot / blast / repair aimed at a car is applied by the car's simulator
      const q = room.vehs.get(m.id);
      if (!q || q.owner === p.id) return;
      const o = room.players.get(q.owner);
      if (o && o.on) js(o.ws, Object.assign({}, m, { from: p.id }));
      break;
    }
  }
}

/* ---------------------------------- server ---------------------------------- */
const server = http.createServer((req, res) => {
  if (req.url === '/stats') {
    res.writeHead(200, { 'content-type': 'application/json' });
    return res.end(JSON.stringify([...rooms.values()].map(r => ({ code: r.code, players: r.players.size, npcs: r.npcs.size, props: r.props.size, vehicles: r.vehs.size, map: r.map }))));
  }
  res.writeHead(200, { 'content-type': 'text/plain' });
  res.end('Human Physics Sandbox server OK');
});
const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD });

wss.on('connection', ws => {
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', (data, isBinary) => {
    try {
      const p = ws.player;
      if (isBinary) { if (p) { if (data[0] === 3) handleVehPoses(p, data); else if (data[0] === 2) handlePropPoses(p, data); else handlePoses(p, data); } return; }
      const m = JSON.parse(data.toString());
      if (!m || typeof m.t !== 'string') return;
      if (m.t === 'join') return onJoin(ws, m);
      if (!p) return;
      if (m.t === 'state') {
        if (Array.isArray(m.s) && m.s.length >= 4) { p.s = m.s.slice(0, 11).map(num); p.room.dirty = true; if (p.s[4] >= 0) (p.used || (p.used = []))[p.s[4]] = Date.now(); }
      } else if (m.t === 'leave') {
        removePlayer(p);
      } else if (m.t.startsWith('npc_') || m.t === 'world') {
        onNpc(p, m);
      } else if (m.t.startsWith('prop_')) {
        onProp(p, m);
      } else if (m.t.startsWith('ph_')) {
        onPhone(p, m);
      } else if (m.t.startsWith('veh_')) {
        onVeh(p, m);
      }
    } catch (e) { /* malformed message: ignore */ }
  });
  ws.on('close', () => onClose(ws));
  ws.on('error', () => {});
});

setInterval(() => {                       // player snapshots (only for rooms where somebody moved)
  for (const room of rooms.values()) {
    if (!room.dirty) continue;
    room.dirty = false;
    const s = [];
    for (const p of room.players.values()) if (p.s && p.on) s.push([p.id, ...p.s]);
    if (s.length) broadcast(room, { t: 'snap', s });
  }
}, SNAP_MS);

setInterval(() => {                       // drop half-open sockets, keep proxies awake
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    try { ws.ping(); } catch (e) {}
  }
}, 25000);

server.listen(PORT, () => console.log('Human Physics Sandbox server listening on :' + PORT));
