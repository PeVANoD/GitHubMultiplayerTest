import mqtt from 'mqtt';

const enc=new TextEncoder(),dec=new TextDecoder();
const b64=b=>{const a=new Uint8Array(b);let s='';for(let i=0;i<a.length;i+=8192)s+=String.fromCharCode(...a.subarray(i,i+8192));return btoa(s).replaceAll('+','-').replaceAll('/','_').replace(/=+$/,'');};
const un64=s=>Uint8Array.from(atob(s.replaceAll('-','+').replaceAll('_','/')),c=>c.charCodeAt(0));
const hex=b=>Array.from(new Uint8Array(b),v=>v.toString(16).padStart(2,'0')).join('');
const random=()=>hex(crypto.getRandomValues(new Uint8Array(16)));
const seal=async(key,obj)=>{const iv=crypto.getRandomValues(new Uint8Array(12));return {iv:b64(iv),ct:b64(await crypto.subtle.encrypt({name:'AES-GCM',iv},key,enc.encode(JSON.stringify(obj))))};};
const open=async(key,box)=>JSON.parse(dec.decode(await crypto.subtle.decrypt({name:'AES-GCM',iv:un64(box.iv)},key,un64(box.ct))));
const allowed=['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://mqtt.iotbhai.io/mqtt'];
let params=new URLSearchParams(location.hash.slice(1));
window.clocktowerHasInvite=room=>params.get('room')===room&&!!params.get('key')&&allowed.includes(params.get('broker'));
window.clocktowerSetInvite=link=>{
 try{
  const url=new URL(link);
  if(url.origin!=='https://pevanod.github.io'||url.pathname!=='/GitHubMultiplayerTest/game/')return false;
  const next=new URLSearchParams(url.hash.slice(1));
  if(!/^[A-Za-z0-9_-]{43}$/.test(next.get('room')||'')||!/^[A-Za-z0-9_-]{87}$/.test(next.get('key')||'')||!allowed.includes(next.get('broker')))return false;
  params=next;
  history.replaceState(null,'',location.pathname+url.hash);
  return true;
 }catch{return false;}
};
function brokerUrl(){const b=params.get('broker');return allowed.includes(b)?b:allowed[0];}
function iceList(list){return Array.isArray(list)?list.slice(0,12).flatMap(s=>{
 if(!s||typeof s!=='object')return [];
 const urls=(Array.isArray(s.urls)?s.urls:[s.urls]).filter(u=>typeof u==='string'&&u.length<512&&/^(stun|stuns|turn|turns):[^\s]+$/i.test(u));
 return urls.length?[{urls,...(typeof s.username==='string'?{username:s.username}:{}),...(typeof s.credential==='string'?{credential:s.credential}:{})}]:[];
}):[];}
function iceDone(pc){if(pc.iceGatheringState==='complete')return Promise.resolve();return new Promise(resolve=>{
 const done=()=>{clearTimeout(timer);pc.removeEventListener('icegatheringstatechange',check);resolve();};
 const check=()=>{if(pc.iceGatheringState==='complete')done();};const timer=setTimeout(done,8000);pc.addEventListener('icegatheringstatechange',check);
});}

let activeGameTunnel=null;

class GameTunnel extends EventTarget {
 constructor(url){
  super();this.url=url;this.protocol='';this.extensions='';this.binaryType='arraybuffer';this.bufferedAmount=0;this.readyState=0;
  window.clocktowerConnectionProgress=10;
  this.CONNECTING=0;this.OPEN=1;this.CLOSING=2;this.CLOSED=3;
  this.onopen=null;this.onmessage=null;this.onerror=null;this.onclose=null;
  this.parts=[];this.size=0;this.out=Promise.resolve();this.incoming=Promise.resolve();this.transport=null;
  this.timeout=setTimeout(()=>this.fail('Connection timed out'),35000);
  this.start().catch(e=>this.fail(e.message));
 }
 emit(type,event){this.dispatchEvent(event);if(typeof this['on'+type]==='function')this['on'+type](event);}
 async start(){
  const secret=params.get('room'),key=params.get('key');
  if(!/^[A-Za-z0-9_-]{43}$/.test(secret||'')||!key||!crypto.subtle)throw Error('Missing secure invitation');
  this.verify=await crypto.subtle.importKey('raw',un64(key),{name:'ECDSA',namedCurve:'P-256'},false,['verify']);
  const digest=await crypto.subtle.digest('SHA-256',enc.encode(secret));this.room=hex(digest).slice(0,32);
  this.signalKey=await crypto.subtle.importKey('raw',digest,'AES-GCM',false,['encrypt','decrypt']);
  this.peer=random();this.pair=await crypto.subtle.generateKey({name:'ECDH',namedCurve:'P-256'},true,['deriveKey','deriveBits']);
  this.pub=b64(await crypto.subtle.exportKey('raw',this.pair.publicKey));
  window.clocktowerConnectionProgress=22;
  if(this.readyState!==0)return;
  this.bus=mqtt.connect(brokerUrl(),{clientId:'game_'+this.peer,clean:true,connectTimeout:8000,reconnectPeriod:1500});
  this.bus.on('connect',()=>{this.bus.subscribe('gmt/'+this.room+'/p/'+this.peer,{qos:0},e=>{
   if(e)return this.fail(e.message);
   window.clocktowerConnectionProgress=40;
   this.hello();this.helloTimer=setInterval(()=>{if(!this.key)this.hello();},4000);
  });});
  this.bus.on('message',(_,buf)=>{this.incoming=this.incoming.then(()=>this.signalIn(buf)).catch(()=>{});});
  this.bus.on('error',()=>{});
  this.bus.on('close',()=>{if(this.readyState===1&&this.transport==='relay')this.reconnectTimer=setTimeout(()=>{if(!this.bus?.connected)this.fail('Broker disconnected');},10000);});
  this.bus.on('connect',()=>clearTimeout(this.reconnectTimer));
 }
 async signal(obj){if(!this.bus?.connected)return;const box=await seal(this.signalKey,obj);if(this.bus?.connected)this.bus.publish('gmt/'+this.room+'/host',JSON.stringify(box),{qos:0});}
 hello(){this.signal({type:'hello',peer:this.peer,name:'Player',pub:this.pub}).catch(()=>{});}
 async verifySig(sig,body){try{return await crypto.subtle.verify({name:'ECDSA',hash:'SHA-256'},this.verify,un64(sig),enc.encode(JSON.stringify(body)));}catch{return false;}}
 async signalIn(buf){
  const msg=await open(this.signalKey,JSON.parse(buf.toString()));
  if(msg.type==='welcome'&&!this.key){
   if(!await this.verifySig(msg.sig,{peer:this.peer,pub:msg.pub,forceRelay:msg.forceRelay,iceServers:msg.iceServers}))return;
   const pub=await crypto.subtle.importKey('raw',un64(msg.pub),{name:'ECDH',namedCurve:'P-256'},false,[]);
   this.key=await crypto.subtle.deriveKey({name:'ECDH',public:pub},this.pair.privateKey,{name:'AES-GCM',length:256},false,['encrypt','decrypt']);
   window.clocktowerConnectionProgress=60;
   clearInterval(this.helloTimer);
   if(msg.forceRelay||typeof RTCPeerConnection==='undefined')this.choose('relay');
   else this.rtc(iceList(msg.iceServers)).catch(()=>this.choose('relay'));
  }else if(msg.type==='answer'&&this.pc){
   if(await this.verifySig(msg.sig,{peer:this.peer,sdp:msg.sdp}))await this.pc.setRemoteDescription(msg.sdp);
  }else if(msg.type==='data'&&this.key)this.receive(await open(this.key,msg.box));
 }
 async rtc(iceServers){
  this.pc=new RTCPeerConnection({iceServers});
  this.ch=this.pc.createDataChannel('events',{ordered:true});
  this.voiceCh=this.pc.createDataChannel('voice',{ordered:false,maxRetransmits:0});
  this.voiceCh.onmessage=e=>{try{this.receive(JSON.parse(e.data));}catch{}};
  this.ch.onopen=()=>this.choose('rtc');
  this.ch.onmessage=e=>{try{this.receive(JSON.parse(e.data));}catch{}};
  this.ch.onclose=()=>{if(this.transport==='rtc')this.fail('WebRTC disconnected');};
  this.pc.onconnectionstatechange=()=>{if(this.pc?.connectionState==='failed'&&!this.transport)this.choose('relay');};
  this.rtcTimer=setTimeout(()=>this.choose('relay'),12000);
  await this.pc.setLocalDescription(await this.pc.createOffer());await iceDone(this.pc);
  if(this.transport||this.readyState>=2)return;
  const sdp={type:this.pc.localDescription.type,sdp:this.pc.localDescription.sdp};
  await this.signal({type:'offer',peer:this.peer,box:await seal(this.key,{sdp})});
 }
 choose(mode){
  if(this.transport||this.readyState!==0)return;
  window.clocktowerConnectionProgress=80;
  this.transport=mode;clearTimeout(this.rtcTimer);
  if(mode==='relay'&&this.pc){this.ch.onclose=null;this.pc.close();this.pc=null;}
  this.enqueue({type:'godotOpen',transport:mode});
 }
 enqueue(obj){
  this.out=this.out.then(async()=>{
   if(this.readyState>=2)return;
   if(this.transport==='rtc'&&this.ch?.readyState==='open'){this.ch.send(JSON.stringify(obj));return;}
   if(this.transport==='rtc')throw Error('WebRTC disconnected');
   await this.signal({type:'data',peer:this.peer,box:await seal(this.key,obj)});
  }).catch(e=>this.fail(e.message));
 }
 receive(msg){
  if(this.readyState>=2)return;
  if(msg.type==='godotReady'&&this.readyState===0){
   window.clocktowerConnectionProgress=90;
   clearTimeout(this.timeout);this.readyState=1;
   activeGameTunnel=this;
   this.keepalive=setInterval(()=>this.enqueue({type:'godotKeepalive'}),10000);
   this.emit('open',new Event('open'));
  }else if(msg.type==='godotFrame'&&this.readyState===1){
   const b=un64(msg.data);this.parts.push(b);this.size+=b.length;
   if(this.size>8*1024*1024)return this.fail('Frame too large');
   if(msg.last){const all=new Uint8Array(this.size);let n=0;for(const p of this.parts){all.set(p,n);n+=p.length;}
    this.parts=[];this.size=0;const data=this.binaryType==='blob'?new Blob([all]):all.buffer;
    this.emit('message',new MessageEvent('message',{data,origin:location.origin}));
   }
  }else if(msg.type==='godotVoiceReady'||msg.type==='godotVoiceFrame'||msg.type==='godotVoiceClosed'){
   this.voice?.receive(msg);
  }else if(msg.type==='godotClosed')this.fail('Game server disconnected');
 }
 sendVoice(data){
  const msg={type:'godotVoiceFrame',data:b64(data)};
  if(this.transport==='rtc'){
   if(this.voiceCh?.readyState==='open'&&this.voiceCh.bufferedAmount<16384)
    try{this.voiceCh.send(JSON.stringify(msg));}catch{}
  }else if(!this.voicePending&&this.key){
   this.voicePending=true;
   (async()=>{try{await this.signal({type:'data',peer:this.peer,box:await seal(this.key,msg)});}catch{}finally{this.voicePending=false;}})();
  }
 }
 send(data){
  if(this.readyState!==1)throw new DOMException('Socket is not open','InvalidStateError');
  if(data instanceof Blob){data.arrayBuffer().then(b=>this.send(b)).catch(e=>this.fail(e.message));return;}
  const a=typeof data==='string'?enc.encode(data):data instanceof ArrayBuffer?new Uint8Array(data):ArrayBuffer.isView(data)?new Uint8Array(data.buffer,data.byteOffset,data.byteLength):null;
  if(!a)throw new TypeError('Expected binary data');
  if(a.byteLength>8*1024*1024)throw new RangeError('Frame too large');
  for(let n=0;n<a.length;n+=24000)this.enqueue({type:'godotFrame',data:b64(a.subarray(n,n+24000)),last:n+24000>=a.length});
 }
 fail(reason){if(this.readyState>=2)return;console.warn('Game connection:',reason);this.emit('error',new Event('error'));this.close(1006,reason);}
 close(code=1000,reason=''){
  if(this.readyState>=2)return;this.readyState=3;
  window.clocktowerConnectionProgress=0;
  clearTimeout(this.timeout);clearTimeout(this.rtcTimer);clearTimeout(this.reconnectTimer);clearInterval(this.helloTimer);clearInterval(this.keepalive);
  if(activeGameTunnel===this)activeGameTunnel=null;
  this.voice?.close(1006,'Game disconnected');
  if(this.bus?.connected&&this.key){
   const bus=this.bus,key=this.key,peer=this.peer,signalKey=this.signalKey,room=this.room;
   (async()=>{try{const box=await seal(key,{type:'leave'}),body=await seal(signalKey,{type:'data',peer,box});if(bus.connected)bus.publish('gmt/'+room+'/host',JSON.stringify(body));}catch{}finally{bus.end(true);}})();
  }else this.bus?.end(true);
  if(this.ch)this.ch.onclose=null;this.pc?.close();
  this.emit('close',new CloseEvent('close',{code,reason:String(reason).slice(0,100),wasClean:code===1000}));
 }
}

class VoiceTunnel extends EventTarget {
 constructor(url){
  super();this.url=url;this.protocol='';this.extensions='';this.binaryType='arraybuffer';this.bufferedAmount=0;
  this.CONNECTING=0;this.OPEN=1;this.CLOSING=2;this.CLOSED=3;this.readyState=0;
  this.onopen=this.onmessage=this.onerror=this.onclose=null;this.first=true;
  this.game=activeGameTunnel;
  if(!this.game||this.game.voice){queueMicrotask(()=>this.close(1006,'Game unavailable'));return;}
  this.game.voice=this;
  this.timer=setTimeout(()=>this.close(1006,'Voice connection timed out'),8000);
  this.game.enqueue({type:'godotVoiceOpen'});
 }
 emit(type,event){this.dispatchEvent(event);if(typeof this['on'+type]==='function')this['on'+type](event);}
 receive(msg){
  if(msg.type==='godotVoiceReady'&&this.readyState===0){clearTimeout(this.timer);this.readyState=1;this.emit('open',new Event('open'));}
  else if(msg.type==='godotVoiceFrame'&&this.readyState===1){const bytes=un64(msg.data);this.emit('message',new MessageEvent('message',{data:this.binaryType==='blob'?new Blob([bytes]):bytes.buffer,origin:location.origin}));}
  else if(msg.type==='godotVoiceClosed')this.close(1006,'Voice server disconnected');
 }
 send(data){
  if(this.readyState!==1)throw new DOMException('Socket is not open','InvalidStateError');
  const bytes=typeof data==='string'?enc.encode(data):data instanceof ArrayBuffer?new Uint8Array(data):ArrayBuffer.isView(data)?new Uint8Array(data.buffer,data.byteOffset,data.byteLength):null;
  if(!bytes||bytes.byteLength>8192)return;
  if(this.first){this.first=false;this.game.enqueue({type:'godotVoiceFrame',data:b64(bytes)});}
  else this.game.sendVoice(bytes);
 }
 close(code=1000,reason=''){
  if(this.readyState>=2)return;this.readyState=3;clearTimeout(this.timer);
  if(this.game?.voice===this){this.game.voice=null;if(this.game.readyState===1)this.game.enqueue({type:'godotVoiceClose'});}
  this.emit('close',new CloseEvent('close',{code,reason:String(reason).slice(0,100),wasClean:code===1000}));
 }
}
const NativeWebSocket=window.WebSocket;
window.WebSocket=new Proxy(NativeWebSocket,{construct(Target,args,newTarget){
 if(String(args[0])==='wss://clocktower.invalid/game')return new GameTunnel(String(args[0]));
 if(String(args[0])==='wss://clocktower.invalid/voice')return new VoiceTunnel(String(args[0]));
 return Reflect.construct(Target,args,newTarget);
}});
