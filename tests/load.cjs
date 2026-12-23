// Real broker and optional real WebRTC peers. Run with Node 22.
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const mqtt = require('mqtt');
const { RTCPeerConnection } = require('werift');
const { Metrics } = require('./metrics.cjs');
const { performance }=require('node:perf_hooks');
const subtle=crypto.webcrypto.subtle;
const b64=x=>Buffer.from(x).toString('base64url');
const un64=x=>Buffer.from(x,'base64url');
const delay=n=>new Promise(r=>setTimeout(r,n));
const runtime=JSON.parse(fs.readFileSync(process.env.TEST_RUNTIME_FILE||path.join(__dirname,'..','runtime.json'),'utf8'));
const mode=process.env.TEST_TRANSPORT || 'relay';
const duration=Number(process.env.TEST_SECONDS || 10);
const digest=crypto.createHash('sha256').update(runtime.secret).digest();
const signalKey=subtle.importKey('raw',digest,'AES-GCM',false,['encrypt','decrypt']);
const topic='gmt/'+runtime.room;
const seal=async(key,value)=>{
 const iv=crypto.randomBytes(12);
 const ct=await subtle.encrypt({name:'AES-GCM',iv},await key,Buffer.from(JSON.stringify(value)));
 return {iv:b64(iv),ct:b64(ct)};
};
const open=async(key,box)=>JSON.parse(Buffer.from(await subtle.decrypt(
 {name:'AES-GCM',iv:un64(box.iv)},await key,un64(box.ct))).toString());
function timeout(p,ms,label) {
 let timer;
 return Promise.race([p,new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error(label+' timeout')),ms)})])
 .finally(()=>clearTimeout(timer));
}
class Peer {
 constructor(n) {
  this.n=n; this.id=crypto.randomBytes(16).toString('hex');this.rtcPongs=0;this.relayPongs=0;
  this.metrics=new Metrics(); this.seq=0; this.messages=[]; this.ready=false;
  this.queue=Promise.resolve(); this.reconnects=0;
 }
 async start() {
  this.pair=await subtle.generateKey({name:'ECDH',namedCurve:'P-256'},true,['deriveKey']);
  const pub=b64(await subtle.exportKey('raw',this.pair.publicKey));
  this.client=mqtt.connect(process.env.MQTT_URL||'wss://broker.emqx.io:8084/mqtt',{
   clientId:'gmt-test-'+this.id.slice(0,16),reconnectPeriod:3000,connectTimeout:12000});
  this.client.on('reconnect',()=>this.reconnects++);
  this.client.on('error',()=>{});
  const ready=new Promise((resolve,reject)=>{
   this.resolveReady=resolve; this.rejectReady=reject;
  });
  this.client.on('message',(_,payload)=>{
   this.queue=this.queue.then(async()=>{
    const msg=await open(signalKey,JSON.parse(payload.toString()));
    if(msg.type==='welcome') {
     const remote=await subtle.importKey('raw',un64(msg.pub),{name:'ECDH',namedCurve:'P-256'},false,[]);
     this.key=await subtle.deriveKey({name:'ECDH',public:remote},this.pair.privateKey,
      {name:'AES-GCM',length:256},false,['encrypt','decrypt']);
    } else if(msg.type==='data' && this.key) {
     this.receive(await open(this.key,msg.box),payload.length,'relay');
    } else if(msg.type==='answer' && this.pc) {
     await this.pc.setRemoteDescription(msg.sdp);
    }
   }).catch(e=>{this.error=e.message});
  });
  this.client.on('connect',()=>{
   this.client.subscribe(topic+'/p/'+this.id,{qos:0},async err=>{
    if(err){this.rejectReady(err);return;}
    await this.signal({type:'hello',peer:this.id,name:'Load '+this.n,pub}).catch(this.rejectReady);
   });
  });
  await timeout(ready,30000,'join '+this.n);
  // Keep earlier clients alive while sequential RTC negotiations take place.
  this.heartbeat=setInterval(()=>this.send({type:'ping',t:0}).catch(()=>{}),5000);
  if(mode==='rtc') await this.connectRtc();
 }
 async signal(msg) {
  const data=JSON.stringify(await seal(signalKey,msg));
  await new Promise((resolve,reject)=>this.client.publish(topic+'/host',data,{qos:0},e=>e?reject(e):resolve()));
 }
 receive(msg,bytes,source) {
  if(msg.type==='welcomeGame') {this.ready=true;this.resolveReady();}
  if(msg.type==='pong'){
   if(msg.t!==0){if(source==='rtc')this.rtcPongs++;else this.relayPongs++;}
   this.metrics.receive(msg.t,bytes);
  }
  else this.metrics.rx+=bytes;
  if(msg.type==='chat')this.messages.push({...msg,receivedAt:performance.now()});
  if(msg.type==='delta')this.lastDelta=Date.now();
 }
 async connectRtc() {
  // Loopback benchmark uses host candidates; this does not measure internet NAT traversal.
  this.pc=new RTCPeerConnection({iceServers:process.env.TEST_STUN?[{urls:process.env.TEST_STUN}]:[]});
  this.events=this.pc.createDataChannel('events');
  this.motion=this.pc.createDataChannel('motion',{ordered:false,maxRetransmits:0});
  for(const ch of [this.events,this.motion])ch.onMessage.subscribe(raw=>{
   try {const b=typeof raw==='string'?raw:Buffer.from(raw).toString();this.receive(JSON.parse(b),Buffer.byteLength(b),'rtc');}catch{}
  });
  await this.pc.setLocalDescription(await this.pc.createOffer());
  await this.signal({type:'offer',peer:this.id,box:await seal(this.key,{sdp:this.pc.localDescription})});
  await timeout((async()=>{while(this.events.readyState!=='open'||this.motion.readyState!=='open')await delay(100)})(),45000,'RTC '+this.n);
 }
 async send(msg,fast=false) {
  const ch=fast?this.motion:this.events;
  const body=JSON.stringify(msg);
  if(mode==='rtc'&&ch?.readyState==='open') {ch.send(body);this.metrics.tx+=Buffer.byteLength(body);return;}
  await this.signal({type:'data',peer:this.id,box:await seal(this.key,msg)});
  this.metrics.tx+=Buffer.byteLength(body);
 }
 async ping() {
  const id=Date.now()*1000+this.n;
  this.metrics.send(id,0);
  await this.send({type:'ping',t:id});
 }
 async close() {
  clearInterval(this.heartbeat);
  try {if(this.key&&this.client?.connected)await this.signal({type:'data',peer:this.id,box:await seal(this.key,{type:'leave'})});}catch{}
  await this.pc?.close().catch(()=>{});
  if(this.client)await new Promise(resolve=>this.client.end(false,{},resolve));
 }
}
async function run(count) {
 const peers=Array.from({length:count},(_,i)=>new Peer(i));
 let failure=null,privateLeak=false,privateReceived=false,actionPropagationMs=[];
 try {
  // Sequential join avoids broker bursts and serial host ICE negotiation overload.
  for(const p of peers)await p.start();
  const marker='private-test-'+crypto.randomBytes(8).toString('hex');
  await peers[0].send({type:'chat',to:peers[1].id,text:marker});
  await delay(1500);
  privateReceived=peers[1].messages.some(x=>x.text===marker&&x.private);
  privateLeak=peers.slice(2).some(p=>p.messages.some(x=>x.text===marker));
  const publicMarker='event-test-'+crypto.randomBytes(8).toString('hex');
  const actionStart=performance.now();
  await peers[0].send({type:'chat',text:publicMarker});
  const actionDeadline=Date.now()+5000;
  while(Date.now()<actionDeadline && peers.slice(1).some(p=>!p.messages.some(m=>m.text===publicMarker)))await delay(20);
  actionPropagationMs=peers.slice(1).map(p=>{
   const m=p.messages.find(x=>x.text===publicMarker);
   return m?Math.round((m.receivedAt-actionStart)*100)/100:null;
  });
  const end=Date.now()+duration*1000;
  let tick=0;
  while(Date.now()<end) {
   const begin=Date.now();
   await Promise.all(peers.map(async p=>{
    const angle=tick/18+p.n;
    await p.send({type:'move',seq:++p.seq,x:150+Math.cos(angle)*30,
     y:250+Math.sin(angle)*30,dir:angle},true);
    if(tick%18===0)await p.ping();
    p.metrics.expire();
   }));
   tick++;
   await delay(Math.max(0,Math.round(1000/18)-(Date.now()-begin)));
  }
  await delay(5500);
  peers.forEach(p=>p.metrics.expire());
 } catch(e) {failure=e.message;}
 finally {await Promise.all(peers.map(p=>p.close()));}
 const aggregate=new Metrics();
 aggregate.start=Math.min(...peers.map(p=>p.metrics.start));
 aggregate.samples=peers.flatMap(p=>p.metrics.samples);
 aggregate.sent=peers.reduce((n,p)=>n+p.metrics.sent,0);
 aggregate.lost=peers.reduce((n,p)=>n+p.metrics.lost,0);
 aggregate.tx=peers.reduce((n,p)=>n+p.metrics.tx,0);
 aggregate.rx=peers.reduce((n,p)=>n+p.metrics.rx,0);
 return {count,mode,durationSeconds:duration,failure,privateReceived,privateLeak,actionPropagationMs,
  rtcPongs:peers.reduce((n,p)=>n+p.rtcPongs,0),relayPongs:peers.reduce((n,p)=>n+p.relayPongs,0),
  reconnects:peers.reduce((n,p)=>n+p.reconnects,0),
  errors:peers.map(p=>p.error).filter(Boolean),metrics:aggregate.summary()};
}
(async()=>{
 const counts=(process.env.TEST_COUNTS||'2,5,10,15').split(',').map(Number);
 const results=[];
 for(const count of counts){
  if(!Number.isInteger(count)||count<2||count>15)throw Error('Count must be 2 to 15');
  const result=await run(count);results.push(result);console.log(JSON.stringify(result));
  await delay(1000);
 }
 fs.writeFileSync(process.env.TEST_RESULT_FILE||path.join(__dirname,'results-'+mode+'.json'),JSON.stringify({
  time:new Date().toISOString(),note:'Same-machine clients; not independent internet latency.',results
 },null,2));
 if(results.some(r=>r.failure||!r.privateReceived||r.privateLeak||r.metrics.received===0||
   (mode==='rtc'&&r.relayPongs>0)))process.exitCode=1;
})().catch(e=>{console.error(e.message);process.exitCode=1});
