const fs = require('node:fs');
const path = require('node:path');
const cp = require('node:child_process');
const crypto = require('node:crypto');
const mqtt = require('mqtt');
const root = path.resolve(__dirname, '..');
const file = name => path.join(root, name);
const state = file('runtime-game-relay.json');
const hostState = file('runtime-game-host.json');
const stopFile = file('stop-game-relay.request');
const guestState = file('runtime-game-guest.json');
const guestStop = file('stop-game-guest.request');
const page = 'https://pevanod.github.io/GitHubMultiplayerTest/game/';
const brokers = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt', 'wss://mqtt.iotbhai.io/mqtt'];
const read = p => { try { return JSON.parse(fs.readFileSync(p, 'utf8')); } catch { return null; } };
const remove = p => { try { fs.unlinkSync(p); } catch {} };
const alive = pid => { try { process.kill(pid, 0); return true; } catch { return false; } };
const sleep = n => new Promise(resolve => setTimeout(resolve, n));

function probe(url) {
  return new Promise((resolve, reject) => {
    const client = mqtt.connect(url, { reconnectPeriod: 0, connectTimeout: 8000, clientId: 'probe_' + crypto.randomBytes(8).toString('hex') });
    const topic = 'gmt/' + crypto.randomBytes(16).toString('hex') + '/host';
    const value = crypto.randomBytes(8).toString('hex');
    let done = false;
    const finish = ok => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      client.end(true);
      if (ok) resolve(url); else reject(Error('Broker unavailable'));
    };
    const timer = setTimeout(() => finish(false), 9000);
    client.on('error', () => finish(false));
    client.on('message', (_, data) => { if (data.toString() === value) finish(true); });
    client.on('connect', () => client.subscribe(topic, { qos: 0 }, e => {
      if (e) finish(false); else client.publish(topic, value, { qos: 0 });
    }));
  });
}

async function main() {
  const action = process.argv[2];
  if (action === 'join' || action === 'leave') {
    let guest = read(guestState);
    if (guest && !alive(guest.pid)) { remove(guestState); guest = null; }
    const owner = Number(process.argv[action === 'join' ? 4 : 3]) || 0;
    if (!owner) throw Error('A game process ID is required.');
    if (guest && guest.ownerPid !== owner) throw Error('Guest relay belongs to another game process.');
    if (action === 'leave') {
      if (guest) fs.writeFileSync(guestStop, 'stop');
      return;
    }
    if (!guest) {
      const invite = process.argv[3] || '';
      const log = fs.openSync(file('game-guest.log'), 'a');
      const child = cp.spawn(process.execPath, [path.join(__dirname, 'guest-bridge.js'), invite, String(owner)], {
        cwd: root, detached: true, windowsHide: true, stdio: ['ignore', log, log]
      });
      child.unref();
    }
    return;
  }
  let current = read(state);
  if (current && !alive(current.pid)) { remove(state); remove(hostState); current = null; }
  if (action === 'status') { console.log(current?.ready ? current.invite : current ? 'Connecting' : 'Stopped'); return; }
  if (action === 'stop') {
    if (!current) return;
    const owner = Number(process.argv[3]) || 0;
    if (owner && current.ownerPid !== owner) throw Error('Relay belongs to another game process.');
    fs.writeFileSync(stopFile, 'stop');
    for (let i = 0; i < 100 && read(state)?.pid === current.pid; i++) await sleep(200);
    return;
  }
  if (action === 'start') {
    const owner = Number(process.argv[3]) || 0;
    if (current && current.ownerPid !== owner) throw Error('Relay belongs to another game process.');
    if (!current) {
      const log = fs.openSync(file('game-relay.log'), 'a');
      const child = cp.spawn(process.execPath, [__filename, 'run', String(owner)], { cwd: root, detached: true, windowsHide: true, stdio: ['ignore', log, log] });
      child.unref();
    }
    return;
  }
  if (action !== 'run') throw Error('Expected start, status or stop');
  const parent = Number(process.argv[3]) || 0;
  fs.writeFileSync(state, JSON.stringify({ pid: process.pid, ownerPid: parent, ready: false }), { flag: 'wx' });
  remove(stopFile); remove(hostState);
  let child, ending = false;
  const finish = () => {
    if (ending) return;
    ending = true;
    if (child) child.kill();
    remove(state); remove(hostState); remove(stopFile);
    setTimeout(() => process.exit(0), 300);
  };
  process.on('SIGINT', finish); process.on('SIGTERM', finish);
  process.on('uncaughtException', e => { console.error(e.message); finish(); });
  setInterval(() => { if (fs.existsSync(stopFile) || (parent > 0 && !alive(parent))) finish(); }, 500);
  let broker;
  try { broker = await Promise.any(brokers.map(probe)); }
  catch { console.error('No reachable MQTT broker.'); finish(); return; }
  if (ending) return;
  child = cp.spawn(process.execPath, [file('server.js')], {
    cwd: root, windowsHide: true,
    env: { ...process.env, MQTT_URL: broker, RUNTIME_FILE: hostState },
    stdio: ['ignore', 'inherit', 'inherit', 'ipc']
  });
  child.on('error', e => { console.error(e.message); finish(); });
  child.on('exit', finish);
  child.on('message', m => {
    if (m?.type !== 'broker-state') return;
    const host = read(hostState);
    const invite = host && page + '#room=' + encodeURIComponent(host.secret) + '&key=' + encodeURIComponent(host.hostKey) + '&broker=' + encodeURIComponent(broker);
    fs.writeFileSync(state, JSON.stringify({ pid: process.pid, ownerPid: parent, ready: !!(m.connected && invite), invite: invite || '', broker }));
  });
}
main().catch(e => { console.error(e.message); process.exitCode = 1; });
