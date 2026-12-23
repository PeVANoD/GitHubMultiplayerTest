// End-to-end smoke test against the configured public broker and a local host.
const crypto=require('node:crypto'),fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const cp=require('node:child_process'),mqtt=require('mqtt'),{RTCPeerConnection}=require('werift');
const subtle=crypto.webcrypto.subtle, secret=crypto.randomBytes(32).toString('base64url');
const hash=crypto.createHash('sha256').update(secret).digest(),room=hash.toString('hex').slice(0,32);
const peer=crypto.randomBytes(16).toString('hex'),runtime=path.join(os.tmpdir(),'gmt-rtc-'+peer+'.json');
const b64=x=>Buffer.from(x).toString('base64url'),un64=x=>Buffer.from(x,'base64url');
let host,broker,pc,local,done=false,queue=Promise.resolve(),timer;
async function main(){
 if(!process.env.USE_PUBLIC_BROKER)local=await require('./local-broker').start();
 const brokerUrl=local?.url||process.env.MQTT_URL||'wss://broker.emqx.io:8084/mqtt';
 const sigKey=await subtle.importKey('raw',hash,'AES-GCM',false,['encrypt','decrypt']);
 const pair=await subtle.generateKey({name:'ECDH',namedCurve:'P-256'},true,['deriveKey']);
 const pub=b64(await subtle.exportKey('raw',pair.publicKey));
 async function seal(key,obj){const iv=crypto.randomBytes(12);return {iv:b64(iv),ct:b64(await subtle.encrypt({name:'AES-GCM',iv},key,Buffer.from(JSON.stringify(obj))))};}
 async function open(key,box){return JSON.parse(Buffer.from(await subtle.decrypt({name:'AES-GCM',iv:un64(box.iv)},key,un64(box.ct))).toString());}
 let key,hostKey;
 const send=async obj=>broker.publish('gmt/'+room+'/host',JSON.stringify(await seal(sigKey,obj)));
 host=cp.spawn(process.execPath,[path.join(__dirname,'..','server.js')],{env:{...process.env,MQTT_URL:brokerUrl,ROOM_SECRET:secret,RUNTIME_FILE:runtime,ICE_SERVERS_JSON:'[]',DEBUG:'1'},stdio:['ignore','pipe','pipe']});
 host.stderr.on('data',d=>process.stderr.write(d));
 await new Promise((resolve,reject)=>{let buf='';host.stdout.on('data',d=>{buf+=d;if(buf.includes('Host connected.'))resolve();});host.on('exit',c=>reject(Error('Host exited '+c)));});
 hostKey=await subtle.importKey('raw',un64(JSON.parse(fs.readFileSync(runtime,'utf8')).hostKey),{name:'ECDSA',namedCurve:'P-256'},false,['verify']);
 async function verify(value,sig){if(!await subtle.verify({name:'ECDSA',hash:'SHA-256'},hostKey,un64(sig),Buffer.from(JSON.stringify(value))))throw Error('Host signature invalid');}
 broker=mqtt.connect(brokerUrl);
 await new Promise((resolve,reject)=>{broker.on('connect',resolve);broker.on('error',reject);});
 broker.on('message',(_,data)=>{
  queue=queue.then(async()=>{
   const m=await open(sigKey,JSON.parse(data));
   if(m.type==='welcome'){
    await verify({peer:m.peer,pub:m.pub,forceRelay:m.forceRelay,iceServers:m.iceServers},m.sig);
    const remote=await subtle.importKey('raw',un64(m.pub),{name:'ECDH',namedCurve:'P-256'},false,[]);
    key=await subtle.deriveKey({name:'ECDH',public:remote},pair.privateKey,{name:'AES-GCM',length:256},false,['encrypt','decrypt']);
    pc=new RTCPeerConnection({iceServers:[]});
    const events=pc.createDataChannel('events');pc.createDataChannel('motion',{ordered:false,maxRetransmits:0});
    events.stateChange.subscribe(s=>{if(s==='open')events.send(JSON.stringify({type:'ping',t:12345}));});
    events.onMessage.subscribe(raw=>{const v=JSON.parse(raw.toString());if(v.type==='pong'&&v.t===12345){console.log('WebRTC data channel ping/pong OK');finish(0);}});
    await pc.setLocalDescription(await pc.createOffer());
    await send({type:'offer',peer,box:await seal(key,{sdp:pc.localDescription})});
   }else if(m.type==='answer'){await verify({peer,sdp:m.sdp},m.sig);await pc.setRemoteDescription(m.sdp);}
   else if(m.type==='data'&&key){const v=await open(key,m.box);if(v.type==='welcomeGame')console.log('Encrypted fallback welcome OK');}
  }).catch(e=>{console.error(e);finish(1);});
 });
 await new Promise((resolve,reject)=>broker.subscribe('gmt/'+room+'/p/'+peer,e=>e?reject(e):resolve()));
 await send({type:'hello',peer,name:'RTC smoke',pub});
}
function finish(code){if(done)return;done=true;clearTimeout(timer);if(pc)pc.close().catch(()=>{});if(broker)broker.end(true);if(host)host.kill();if(local)local.close();try{fs.unlinkSync(runtime)}catch{}setTimeout(()=>process.exit(code),500);}
timer=setTimeout(()=>{console.error('RTC smoke timeout');finish(1);},90000);
main().catch(e=>{console.error(e);finish(1);});
