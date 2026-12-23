// Authoritative host. The public broker carries encrypted signaling and fallback packets.
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const mqtt = require('mqtt');
const WebSocket = require('ws');
const { RTCPeerConnection } = require('werift');
const subtle = crypto.webcrypto.subtle;
const b64 = b => Buffer.from(b).toString('base64url');
const un64 = s => Buffer.from(s, 'base64url');
const secret = process.env.ROOM_SECRET || b64(crypto.randomBytes(32));
const digest = crypto.createHash('sha256').update(secret).digest();
const room = digest.toString('hex').slice(0, 32);
const signalKey = subtle.importKey('raw', digest, 'AES-GCM', false, ['encrypt','decrypt']);
const signing = subtle.generateKey({name:'ECDSA',namedCurve:'P-256'},true,['sign','verify']);
async function hostPublicKey() {return b64(await subtle.exportKey('raw',(await signing).publicKey));}
async function sign(value) {
  const sig=await subtle.sign({name:'ECDSA',hash:'SHA-256'},(await signing).privateKey,Buffer.from(JSON.stringify(value)));
  return b64(sig);
}
async function welcome(p) {
  const signed={peer:p.id,pub:p.pub,forceRelay:process.env.FORCE_RELAY==='1',iceServers};
  await signal(p.id,{type:'welcome',...signed,sig:await sign(signed)});
}
const broker = process.env.MQTT_URL || 'wss://broker.emqx.io:8084/mqtt';
const topic = 'gmt/' + room;
const peers = new Map(), doors = {0:false, 1:false};
const MAX_PLAYERS = 20;
async function seal(key, value) {
  const iv = crypto.randomBytes(12);
  const ct = await subtle.encrypt({name:'AES-GCM',iv}, await key, Buffer.from(JSON.stringify(value)));
  return {iv:b64(iv),ct:b64(ct)};
}
async function open(key, box) {
  if (!box || typeof box.iv !== 'string' || typeof box.ct !== 'string' || box.ct.length > 180000) throw Error('Invalid box');
  const iv=un64(box.iv);
  if(iv.length!==12) throw Error('Invalid IV');
  const plain=await subtle.decrypt({name:'AES-GCM',iv}, await key, un64(box.ct));
  return JSON.parse(Buffer.from(plain).toString('utf8'));
}
async function exchange(pub) {
  const pair=await subtle.generateKey({name:'ECDH',namedCurve:'P-256'},true,['deriveKey']);
  const remote=await subtle.importKey('raw',un64(pub),{name:'ECDH',namedCurve:'P-256'},false,[]);
  const key=await subtle.deriveKey({name:'ECDH',public:remote},pair.privateKey,{name:'AES-GCM',length:256},false,['encrypt','decrypt']);
  return {key,pub:b64(await subtle.exportKey('raw',pair.publicKey))};
}
const client=mqtt.connect(broker,{clientId:'gmt-host-'+b64(crypto.randomBytes(9)),reconnectPeriod:3000,connectTimeout:15000});
const publish=(dest,box)=>new Promise((resolve,reject)=>client.publish(dest,JSON.stringify(box),{qos:0,retain:false},e=>e?reject(e):resolve()));
async function signal(id,msg) { await publish(topic+'/p/'+id,await seal(signalKey,msg)); }
async function relay(p,msg) {
  const box=await seal(p.key,msg);
  await signal(p.id,{type:'data',peer:p.id,box});
}
function deliver(p,msg,fast=false) {
  if(!p) return;
  if(p.socket) {
    if(p.socket.readyState===1 && (!fast || p.socket.bufferedAmount<64000)) {
      try {p.socket.send(JSON.stringify(msg));} catch {}
    }
    return;
  }
  const ch=fast?p.motion:p.events;
  if(ch && ch.readyState==='open') {
    try { if(ch.bufferedAmount < 64000 || !fast) ch.send(JSON.stringify(msg)); return; } catch {}
  }
  // Keep the reliable and motion fallbacks separate at the application level.
  relay(p,msg).catch(()=>{});
}
const players=()=>Array.from(peers.values(),p=>p.player);
function broadcast(msg,fast=false,except=null) { for(const p of peers.values()) if(p.id!==except) deliver(p,msg,fast); }
function validId(id) { return typeof id==='string' && /^[a-f0-9]{32}$/.test(id); }
function remove(id) {
  const p=peers.get(id); if(!p)return;
  peers.delete(id); if(p.pc) p.pc.close().catch(()=>{});
  if(p.socket) p.socket.close(1000,'Room session ended');
  if(p.godot) p.godot.close();
  if(p.godotVoice) p.godotVoice.close();
  broadcast({type:'delta',removed:[id],players:[]});
}
function distance(a,b) { return Math.hypot(a.x-b.x,a.y-b.y); }
function receive(p,m) {
  if(peers.get(p.id)!==p)return;
  if(!m || typeof m.type!=='string') return;
  const now=Date.now();
  p.lastSeen=now;
  if(now-p.rateAt>1000) {p.rateAt=now;p.count=0;}
  if(++p.count>(m.type.startsWith('godot') ? 2000 : 120)) {if(p.godot)remove(p.id);return;}
  if(m.type==='godotOpen') {
    if(process.env.DEBUG)console.log('Godot tunnel opening',m.transport);
    if(p.godot || typeof m.transport!=='string') return;
    p.godotTransport=m.transport==='rtc' && p.events?.readyState==='open' ? 'rtc' : 'relay';
    p.godotParts=[];p.godotSize=0;p.godotOut=Promise.resolve();
    const ws=new WebSocket('ws://127.0.0.1:38421',{maxPayload:8*1024*1024,perMessageDeflate:false});
    p.godot=ws;
    const out=msg=>{
      if(peers.get(p.id)!==p)return;
      if(p.godotTransport==='rtc' && p.events?.readyState==='open') {
        try{p.events.send(JSON.stringify(msg));return;}catch{}
      }
      p.godotOut=p.godotOut.then(()=>relay(p,msg)).catch(()=>{});
    };
    ws.on('open',()=>{if(process.env.DEBUG)console.log('Godot tunnel ready');out({type:'godotReady'});});
    ws.on('message',raw=>{
      if(process.env.DEBUG)console.log('Godot to browser',raw.length);
      const buf=Buffer.from(raw);
      for(let pos=0;pos<buf.length;pos+=24000)
        out({type:'godotFrame',data:buf.subarray(pos,pos+24000).toString('base64'),last:pos+24000>=buf.length});
    });
    ws.on('error',e=>{if(process.env.DEBUG)console.error('Godot socket error',e.message);});
    ws.on('close',()=>{out({type:'godotClosed'});if(peers.get(p.id)===p)remove(p.id);});
    return;
  }
  if(m.type==='godotFrame') {
    if(process.env.DEBUG)console.log('Browser to Godot');
    if(!p.godot || p.godot.readyState!==WebSocket.OPEN || typeof m.data!=='string' || m.data.length>32000) return;
    const chunk=Buffer.from(m.data,'base64');p.godotSize+=chunk.length;
    if(p.godotSize>8*1024*1024){remove(p.id);return;}
    p.godotParts.push(chunk);
    if(m.last===true){if(p.godot.bufferedAmount>16*1024*1024){remove(p.id);return;}p.godot.send(Buffer.concat(p.godotParts),{binary:true});p.godotParts=[];p.godotSize=0;}
    return;
  }
  if(m.type==='godotVoiceOpen') {
    if(!p.godot || p.godotVoice)return;
    const ws=new WebSocket('ws://127.0.0.1:38424',{maxPayload:8192,perMessageDeflate:false});
    p.godotVoice=ws;
    p.godotVoiceAuthenticated=false;
    const notify=msg=>{
      if(peers.get(p.id)!==p)return;
      if(msg.type==='godotVoiceFrame') {
        if(p.godotTransport==='rtc') {
          if(p.voiceCh?.readyState==='open' && p.voiceCh.bufferedAmount<16384)
            try{p.voiceCh.send(JSON.stringify(msg));}catch{}
        } else if(!p.voicePending) {
          p.voicePending=true;relay(p,msg).catch(()=>{}).finally(()=>{p.voicePending=false;});
        }
      } else deliver(p,msg);
    };
    ws.on('open',()=>notify({type:'godotVoiceReady'}));
    ws.on('message',raw=>notify({type:'godotVoiceFrame',data:Buffer.from(raw).toString('base64url')}));
    ws.on('error',()=>{});
    ws.on('close',()=>{if(p.godotVoice===ws)p.godotVoice=null;notify({type:'godotVoiceClosed'});});
    return;
  }
  if(m.type==='godotVoiceFrame') {
    if(p.godotVoice?.readyState===WebSocket.OPEN && p.godotVoice.bufferedAmount<16384 && typeof m.data==='string' && m.data.length<=11000) {
      const data=Buffer.from(m.data,'base64url');
      if(!p.godotVoiceAuthenticated) {
        if(!/^[a-f0-9]{48}$/.test(data.toString('ascii')))return;
        p.godotVoiceAuthenticated=true;
      }
      p.godotVoice.send(data,{binary:true});
    }
    return;
  }
  if(m.type==='godotVoiceClose') {p.godotVoice?.close();return;}
  const a=p.player;
  if(m.type==='leave') {remove(p.id);return;}
  if(m.type==='ping' && Number.isFinite(m.t)) { deliver(p,{type:'pong',t:m.t,serverTime:now}); return; }
  if(m.type==='move') {
    if(!Number.isFinite(m.x)||!Number.isFinite(m.y)||!Number.isSafeInteger(m.seq)||m.seq<=p.seq) return;
    p.seq=m.seq;
    const dt=Math.max(0,Math.min(0.2,(now-p.moveAt)/1000));
    p.credit=Math.min(40,p.credit+200*dt); p.moveAt=now;
    let x=Math.max(12,Math.min(788,m.x)), y=Math.max(12,Math.min(488,m.y));
    const d=Math.hypot(x-a.x,y-a.y);
    if(d>p.credit && d>0) {x=a.x+(x-a.x)*p.credit/d;y=a.y+(y-a.y)*p.credit/d;}
    if(doors[a.room]===false && ((a.x<400&&x>=400)||(a.x>400&&x<=400)) && y>=175&&y<=325) x=a.x;
    p.credit=Math.max(0,p.credit-Math.hypot(x-a.x,y-a.y));
    a.x=Math.round(x*10)/10;a.y=Math.round(y*10)/10;
    if(Number.isFinite(m.dir)) a.dir=m.dir;
    p.dirty=true; return;
  }
  if(m.type==='interact') {
    const points={door:{x:400,y:250},portal:{x:700,y:250},bell:{x:200,y:150}};
    if(!points[m.object] || distance(a,points[m.object])>90 || now-p.interactAt<300) return;
    p.interactAt=now;
    if(m.object==='door') {doors[a.room]=!doors[a.room];broadcast({type:'delta',players:[],doors});}
    if(m.object==='portal') {a.room=1-a.room;a.x=100;a.y=250;p.dirty=true;}
    broadcast({type:'event',from:p.id,object:m.object,serverTime:now,...(Number.isFinite(m.actionTime)?{actionTime:m.actionTime}:{})}); return;
  }
  if(m.type==='chat' && typeof m.text==='string') {
    if(now-p.chatAt<300) return; p.chatAt=now;
    const text=m.text.trim().slice(0,300); if(!text)return;
    if(m.to!==undefined) {
      const target=peers.get(m.to); if(!target)return;
      const msg={type:'chat',from:p.id,name:a.name,text,private:true,serverTime:now};
      deliver(target,msg); if(target!==p)deliver(p,msg);
    } else broadcast({type:'chat',from:p.id,name:a.name,text,private:false,serverTime:now});
    return;
  }
  if(m.type==='voiceSignal' && typeof m.to==='string' && m.signal && JSON.stringify(m.signal).length<30000) {
    const target=peers.get(m.to);
    if(target && target!==p && target.player.room===a.room && distance(a,target.player)<=250)
      deliver(target,{type:'voiceSignal',from:p.id,signal:m.signal});
  }
}
const iceServers=process.env.ICE_SERVERS_JSON
  ? JSON.parse(process.env.ICE_SERVERS_JSON)
  : [{urls:'stun:stun.l.google.com:19302'},{urls:'stun:stun.cloudflare.com:3478'}];
if(!Array.isArray(iceServers))throw Error('ICE_SERVERS_JSON must contain an array');
if(process.env.TURN_URL && process.env.TURN_USERNAME && process.env.TURN_PASSWORD)
  iceServers.push({urls:process.env.TURN_URL,username:process.env.TURN_USERNAME,credential:process.env.TURN_PASSWORD});
async function offer(p,sdp) {
  if(process.env.FORCE_RELAY==='1') {
    await signal(p.id,{type:'rtcUnavailable',reason:'relay test'});return;
  }
  if(!sdp || sdp.type!=='offer' || typeof sdp.sdp!=='string' || sdp.sdp.length>100000)return;
  if(p.pc) await p.pc.close().catch(()=>{});
  const pc=new RTCPeerConnection({iceServers}); p.pc=pc; p.events=null;p.motion=null;p.voiceCh=null;
  pc.onDataChannel.subscribe(ch=>{
    if(ch.label==='events')p.events=ch;
    else if(ch.label==='motion')p.motion=ch;
    else if(ch.label==='voice')p.voiceCh=ch;
    else {ch.close();return;}
    ch.onMessage.subscribe(raw=>{try{receive(p,JSON.parse(typeof raw==='string'?raw:Buffer.from(raw).toString()));}catch{}});
  });
  await pc.setRemoteDescription(sdp);
  const answer=await pc.createAnswer();
  await pc.setLocalDescription(answer);
  // werift gathers ICE candidates while setting the local description.
  const signed={peer:p.id,sdp:pc.localDescription};
  await signal(p.id,{type:'answer',sdp:signed.sdp,sig:await sign(signed)});
}
async function handle(m) {
  if(!m || !validId(m.peer))return;
  const id=m.peer;
  if(m.type==='hello') {
    if(typeof m.pub!=='string'||typeof m.name!=='string')return;
    let p=peers.get(id);
    if(p && p.remotePub===m.pub) {
      p.lastSeen=Date.now();
      await welcome(p);
      await relay(p,{type:'welcomeGame',id,players:players(),doors});return;
    }
    if(p)return; // A live peer ID cannot be rebound to a different key.
    if(!p && peers.size>=MAX_PLAYERS)return;
    const ex=await exchange(m.pub);
    const now=Date.now();
    const player={id,name:m.name.replace(/[\x00-\x1f\x7f]/g,'').trim().slice(0,24)||'Player',x:100+Math.floor(parseInt(id.slice(0,2),16)/4),y:250,room:0,dir:0};
    p={id,player,key:ex.key,pub:ex.pub,remotePub:m.pub,lastSeen:now,moveAt:now,credit:12,seq:-1,rateAt:now,count:0,chatAt:0,interactAt:0,nonces:new Set()};
    peers.set(id,p);
    await welcome(p);
    await relay(p,{type:'welcomeGame',id,players:players(),doors});
    broadcast({type:'delta',players:[player]},false,id);
    return;
  }
  const p=peers.get(id); if(!p)return;
  if(p.socket)return;
  if(m.type==='offer' && m.box) {
    if(p.nonces.has(m.box.iv))return;
    const authenticated=await open(p.key,m.box);
    p.nonces.add(m.box.iv);if(p.nonces.size>2048)p.nonces.delete(p.nonces.values().next().value);
    if(p.negotiating || Date.now()-(p.offerAt||0)<1000)return;
    p.negotiating=true;p.offerAt=Date.now();
    offer(p,authenticated.sdp).catch(e=>{if(process.env.DEBUG)console.error('RTC:',e.message);}).finally(()=>{p.negotiating=false;});return;
  }
  if(m.type==='data' && m.box) {
    if(p.nonces.has(m.box.iv))return;
    const data=await open(p.key,m.box);
    p.nonces.add(m.box.iv); if(p.nonces.size>2048)p.nonces.delete(p.nonces.values().next().value);
    receive(p,data);
  }
}
let queue=Promise.resolve();
client.on('message',(name,payload)=>{
  if(name!==topic+'/host'||payload.length>200000)return;
  queue=queue.then(async()=>{try{await handle(await open(signalKey,JSON.parse(payload)));}catch(e){if(process.env.DEBUG)console.error('Rejected packet:',e.message);}});
});
client.on('connect',()=>{
  client.subscribe(topic+'/host',{qos:0},async e=>{
    if(e){console.error('Subscribe failed:',e.message);return;}
    fs.writeFileSync(process.env.RUNTIME_FILE || path.join(__dirname,'..','runtime.json'),JSON.stringify({secret,room,hostKey:await hostPublicKey()},null,2));
    if(process.send)process.send({type:'broker-state',connected:true});
    console.log('Host connected. Room:',room,'Invite secret stored in runtime.json');
  });
});
client.on('close',()=>{if(process.send)process.send({type:'broker-state',connected:false});});
client.on('error',e=>console.error('Broker:',e.message));
// Optional direct WSS endpoint. TLS files are read locally and never served.
let directServer, directWss;
if(process.env.TLS_CERT_FILE || process.env.TLS_KEY_FILE) {
  if(!process.env.TLS_CERT_FILE || !process.env.TLS_KEY_FILE)throw Error('Both TLS_CERT_FILE and TLS_KEY_FILE are required');
  const https=require('node:https'), {WebSocketServer}=require('ws');
  directServer=https.createServer({
    cert:fs.readFileSync(process.env.TLS_CERT_FILE),
    key:fs.readFileSync(process.env.TLS_KEY_FILE)
  },(_req,res)=>{res.writeHead(404);res.end();});
  directWss=new WebSocketServer({server:directServer,path:'/game',maxPayload:65536,perMessageDeflate:false});
  const expected=crypto.createHash('sha256').update(secret).digest();
  directWss.on('connection',socket=>{
    let player;
    const timer=setTimeout(()=>socket.close(1008,'Authentication timeout'),10000);
    socket.on('error',()=>{});
    socket.on('message',raw=>{
      let m;try{m=JSON.parse(raw.toString());}catch{return socket.close(1003,'Invalid JSON');}
      if(!m || typeof m!=='object' || Array.isArray(m))return socket.close(1003,'Invalid message');
      if(!player) {
        const got=crypto.createHash('sha256').update(typeof m.secret==='string'?m.secret:'').digest();
        if(m.type!=='hello'||!crypto.timingSafeEqual(got,expected)||typeof m.name!=='string'||peers.size>=MAX_PLAYERS)
          return socket.close(1008,'Authentication failed');
        clearTimeout(timer);
        const id=crypto.randomBytes(16).toString('hex'),now=Date.now();
        const a={id,name:m.name.replace(/[\x00-\x1f\x7f]/g,'').trim().slice(0,24)||'Player',x:100+Math.floor(parseInt(id.slice(0,2),16)/4),y:250,room:0,dir:0};
        player={id,player:a,socket,lastSeen:now,moveAt:now,credit:12,seq:-1,rateAt:now,count:0,chatAt:0,interactAt:0};
        peers.set(id,player);
        deliver(player,{type:'welcomeGame',id,players:players(),doors});
        broadcast({type:'delta',players:[a]},false,id);
      } else receive(player,m);
    });
    socket.on('close',()=>{clearTimeout(timer);if(player&&peers.get(player.id)===player)remove(player.id);});
  });
  directServer.listen(Number(process.env.WSS_PORT||19443),process.env.WSS_HOST||'127.0.0.1',
    ()=>console.log('Direct WSS listening:',directServer.address()));
}
setInterval(()=>{
  const now=Date.now(),changed=[];
  for(const p of peers.values()) {
    if(now-p.lastSeen>45000) {remove(p.id);continue;}
    if(p.dirty){changed.push({...p.player});p.dirty=false;}
  }
  if(changed.length) broadcast({type:'delta',players:changed},true);
},50);
async function shutdown(){
  for(const p of peers.values())if(p.pc)await p.pc.close().catch(()=>{});
  if(directWss)for(const socket of directWss.clients)socket.terminate();
  if(directServer)directServer.close();
  client.end(true,()=>process.exit(0));
  setTimeout(()=>process.exit(0),1000).unref();
}
process.on('SIGINT',shutdown);process.on('SIGTERM',shutdown);
