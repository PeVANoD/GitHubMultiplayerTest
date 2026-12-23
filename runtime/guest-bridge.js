// Local WebSocket adapter for a desktop Godot guest.
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const mqtt = require('mqtt');
const WebSocket = require('ws');
const { RTCPeerConnection } = require('werift');
const subtle = crypto.webcrypto.subtle;
const root = path.resolve(__dirname, '..');
const state = path.join(root, 'runtime-game-guest.json');
const stop = path.join(root, 'stop-game-guest.request');
const ownerPid = Number(process.argv[3]) || 0;
const alive = pid => { try { process.kill(pid, 0); return true; } catch { return false; } };
const remove = p => { try { fs.unlinkSync(p); } catch {} };
const b64 = b => Buffer.from(b).toString('base64url');
const un64 = s => Buffer.from(s, 'base64url');
const brokers = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt', 'wss://mqtt.iotbhai.io/mqtt'];
const write = value => fs.writeFileSync(state, JSON.stringify({ pid: process.pid, ownerPid, ...value }));

async function seal(key, value) {
  const iv = crypto.randomBytes(12);
  const ct = await subtle.encrypt({ name: 'AES-GCM', iv }, key, Buffer.from(JSON.stringify(value)));
  return { iv: b64(iv), ct: b64(ct) };
}
async function open(key, box) {
  if (!box || typeof box.iv !== 'string' || typeof box.ct !== 'string' || box.ct.length > 180000) throw Error('Invalid packet');
  const iv = un64(box.iv);
  if (iv.length !== 12) throw Error('Invalid IV');
  return JSON.parse(Buffer.from(await subtle.decrypt({ name: 'AES-GCM', iv }, key, un64(box.ct))).toString());
}

async function main() {
  if (!ownerPid || !alive(ownerPid)) throw Error('Game process unavailable');
  fs.writeFileSync(state, JSON.stringify({ pid: process.pid, ownerPid, ready: false }), { flag: 'wx' });
  remove(stop);
  let bus, pc, server, game, voice, timer, helloTimer, rtcTimer, keepalive, closing = false;
  let events, voiceChannel, mode, key, signalKey, room, peer, signalTopic;
  let incoming = Promise.resolve(), outgoing = Promise.resolve(), voicePending = false;
  let parts = [], size = 0, gameReady = false, voiceReady = false, voiceOpenSent = false;
  let voiceToken = null;
  const finish = () => {
    if (closing) return;
    closing = true;
    clearTimeout(timer); clearTimeout(rtcTimer); clearInterval(helloTimer); clearInterval(keepalive);
    if (bus?.connected && key) {
      (async () => {
        try { const box = await seal(key, { type: 'leave' }); await signal({ type: 'data', peer, box }); }
        catch {} finally { bus.end(true); }
      })();
    } else bus?.end(true);
    try { pc?.close(); } catch {}
    try { game?.terminate(); voice?.terminate(); server?.close(); } catch {}
    remove(state); remove(stop);
    setTimeout(() => process.exit(0), 300);
  };
  const fail = reason => {
    if (closing) return;
    console.error('Guest connection:', reason);
    write({ ready: false, error: String(reason).slice(0, 180) });
    clearTimeout(timer); clearTimeout(rtcTimer); clearInterval(helloTimer);
    try { bus?.end(true); pc?.close(); } catch {}
  };
  process.on('SIGINT', finish); process.on('SIGTERM', finish);
  process.on('uncaughtException', e => { console.error(e.message); finish(); });
  setInterval(() => { if (!alive(ownerPid) || fs.existsSync(stop)) finish(); }, 500);

  const url = new URL(process.argv[2]);
  if (url.protocol !== 'https:' || url.hostname !== 'pevanod.github.io' || !url.pathname.startsWith('/GitHubMultiplayerTest/game/')) throw Error('Invalid invitation');
  const params = new URLSearchParams(url.hash.slice(1));
  const secret = params.get('room'), publicKey = params.get('key');
  const broker = params.get('broker');
  if (!/^[A-Za-z0-9_-]{43}$/.test(secret || '') || !publicKey || !brokers.includes(broker)) throw Error('Invalid invitation');
  const verify = await subtle.importKey('raw', un64(publicKey), { name: 'ECDSA', namedCurve: 'P-256' }, false, ['verify']);
  const digest = crypto.createHash('sha256').update(secret).digest();
  room = digest.toString('hex').slice(0, 32);
  signalTopic = 'gmt/' + room + '/host';
  signalKey = await subtle.importKey('raw', digest, 'AES-GCM', false, ['encrypt', 'decrypt']);
  peer = crypto.randomBytes(16).toString('hex');
  const pair = await subtle.generateKey({ name: 'ECDH', namedCurve: 'P-256' }, true, ['deriveKey']);
  const pub = b64(await subtle.exportKey('raw', pair.publicKey));
  async function signal(message) {
    if (bus?.connected) bus.publish(signalTopic, JSON.stringify(await seal(signalKey, message)), { qos: 0 });
  }
  async function signature(sig, value) {
    try { return await subtle.verify({ name: 'ECDSA', hash: 'SHA-256' }, verify, un64(sig), Buffer.from(JSON.stringify(value))); }
    catch { return false; }
  }
  const hello = () => signal({ type: 'hello', peer, name: 'Desktop', pub }).catch(() => {});
  function queue(message) {
    outgoing = outgoing.then(async () => {
      if (closing) return;
      if (mode === 'rtc' && events?.readyState === 'open') { events.send(JSON.stringify(message)); return; }
      if (mode === 'rtc') throw Error('WebRTC disconnected');
      if (key) await signal({ type: 'data', peer, box: await seal(key, message) });
    }).catch(e => fail(e.message));
  }
  function voiceSend(data, reliable) {
    if (data.length > 8192) return;
    if (!voiceReady) { if (reliable) voiceToken = data; return; }
    const message = { type: 'godotVoiceFrame', data: b64(data) };
    if (reliable) { queue(message); return; }
    if (mode === 'rtc') {
      if (voiceChannel?.readyState === 'open' && voiceChannel.bufferedAmount < 16384) {
        try { voiceChannel.send(JSON.stringify(message)); } catch {}
      }
    } else if (!voicePending) {
      voicePending = true;
      (async () => {
        try { await signal({ type: 'data', peer, box: await seal(key, message) }); } catch {}
        finally { voicePending = false; }
      })();
    }
  }
  function openVoice() {
    if (voice && gameReady && !voiceOpenSent) { voiceOpenSent = true; queue({ type: 'godotVoiceOpen' }); }
  }
  function receive(message) {
    if (!message || closing) return;
    if (process.env.GUEST_DEBUG && !String(message.type).includes('Frame')) console.log('Guest received', message.type);
    if (message.type === 'godotReady') { gameReady = true; openVoice(); }
    else if (message.type === 'godotFrame' && game?.readyState === WebSocket.OPEN) {
      const chunk = un64(message.data || '');
      size += chunk.length;
      if (size > 8 * 1024 * 1024) return finish();
      parts.push(chunk);
      if (message.last) { game.send(Buffer.concat(parts), { binary: true }); parts = []; size = 0; }
    } else if (message.type === 'godotVoiceReady') {
      voiceReady = true;
      if (voiceToken) { voiceSend(voiceToken, true); voiceToken = null; }
    }
    else if (message.type === 'godotVoiceFrame' && voice?.readyState === WebSocket.OPEN) {
      const data = un64(message.data || '');
      if (data.length <= 8192 && voice.bufferedAmount < 16384) voice.send(data, { binary: true });
    } else if (message.type === 'godotVoiceClosed') { voiceReady = false; voiceOpenSent = false; voice?.close(); }
    else if (message.type === 'godotClosed') finish();
  }
  function choose(transport) {
    if (mode || closing) return;
    mode = transport;
    clearTimeout(timer); clearTimeout(rtcTimer);
    if (mode === 'relay') { try { pc?.close(); } catch {} }
    const port = server.address().port;
    write({ ready: true, port, voicePort: port });
    keepalive = setInterval(() => queue({ type: 'godotKeepalive' }), 10000);
  }
  async function rtc(iceServers) {
    pc = new RTCPeerConnection({ iceServers: Array.isArray(iceServers) ? iceServers : [] });
    events = pc.createDataChannel('events', { ordered: true });
    voiceChannel = pc.createDataChannel('voice', { ordered: false, maxRetransmits: 0 });
    for (const channel of [events, voiceChannel]) {
      channel.onMessage.subscribe(raw => { try { receive(JSON.parse(raw.toString())); } catch {} });
    }
    events.stateChange.subscribe(s => { if (s === 'open') choose('rtc'); else if (s === 'closed' && mode === 'rtc' && !closing) fail('WebRTC disconnected'); });
    rtcTimer = setTimeout(() => choose('relay'), 12000);
    await pc.setLocalDescription(await pc.createOffer());
    if (mode || closing) return;
    const local = pc.localDescription;
    const sdp = { type: local.type, sdp: local.sdp };
    await signal({ type: 'offer', peer, box: await seal(key, { sdp }) });
  }
  async function receiveSignal(raw) {
    const msg = await open(signalKey, JSON.parse(raw.toString()));
    if (msg.type === 'welcome' && !key) {
      if (!await signature(msg.sig, { peer, pub: msg.pub, forceRelay: msg.forceRelay, iceServers: msg.iceServers })) return;
      const remote = await subtle.importKey('raw', un64(msg.pub), { name: 'ECDH', namedCurve: 'P-256' }, false, []);
      key = await subtle.deriveKey({ name: 'ECDH', public: remote }, pair.privateKey, { name: 'AES-GCM', length: 256 }, false, ['encrypt', 'decrypt']);
      clearInterval(helloTimer);
      if (msg.forceRelay) choose('relay'); else rtc(msg.iceServers).catch(() => choose('relay'));
    } else if (msg.type === 'answer' && pc && !mode) {
      if (await signature(msg.sig, { peer, sdp: msg.sdp })) await pc.setRemoteDescription(msg.sdp);
    } else if (msg.type === 'data' && key) receive(await open(key, msg.box));
  }
  server = new WebSocket.Server({ host: '127.0.0.1', port: 0, maxPayload: 8 * 1024 * 1024, perMessageDeflate: false });
  await new Promise((resolve, reject) => { server.once('listening', resolve); server.once('error', reject); });
  server.on('connection', (socket, req) => {
    if (process.env.GUEST_DEBUG) console.log('Local connection', req.url, mode);
    socket.on('error', () => {});
    if (!mode || (req.url !== '/game' && req.url !== '/voice')) return socket.close(1008);
    if (req.url === '/game') {
      if (game) return socket.close(1008);
      game = socket;
      queue({ type: 'godotOpen', transport: mode });
      socket.on('message', raw => {
        if (!gameReady) return;
        const data = Buffer.from(raw);
        for (let pos = 0; pos < data.length; pos += 24000)
          queue({ type: 'godotFrame', data: b64(data.subarray(pos, pos + 24000)), last: pos + 24000 >= data.length });
      });
      socket.on('close', finish);
    } else {
      if (voice) return socket.close(1008);
      voice = socket; let first = true; openVoice();
      socket.on('message', raw => { voiceSend(Buffer.from(raw), first); first = false; });
      socket.on('close', () => { voice = null; voiceToken = null; voiceReady = false; voiceOpenSent = false; if (!closing) queue({ type: 'godotVoiceClose' }); });
    }
  });
  bus = mqtt.connect(broker, { clientId: 'game_' + peer, clean: true, connectTimeout: 8000, reconnectPeriod: 1500 });
  bus.on('connect', () => bus.subscribe('gmt/' + room + '/p/' + peer, { qos: 0 }, e => {
    if (e) return fail(e.message);
    hello(); helloTimer = setInterval(() => { if (!key) hello(); }, 4000);
  }));
  bus.on('message', (_, raw) => { incoming = incoming.then(() => receiveSignal(raw)).catch(e => { if (process.env.GUEST_DEBUG) console.error('Signal:', e.message); }); });
  bus.on('error', () => {});
  timer = setTimeout(() => fail('Connection timed out'), 40000);
}
main().catch(e => {
  console.error('Guest startup:', e.message);
  try { const current = JSON.parse(fs.readFileSync(state, 'utf8')); if (current.pid === process.pid) write({ ready: false, error: e.message }); } catch {}
  setTimeout(() => process.exit(1), 300);
});
