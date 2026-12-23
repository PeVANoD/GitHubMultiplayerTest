import mqtt from 'mqtt';
import {Voice} from './voice.js';

const $=id=>document.getElementById(id);
const enc=new TextEncoder(),dec=new TextDecoder();
const b64=b=>btoa(String.fromCharCode(...new Uint8Array(b))).replaceAll('+','-').replaceAll('/','_').replace(/=+$/,'');
const un64=s=>Uint8Array.from(atob(s.replaceAll('-','+').replaceAll('_','/')),c=>c.charCodeAt(0));
const hex=b=>Array.from(new Uint8Array(b),x=>x.toString(16).padStart(2,'0')).join('');
const random=()=>hex(crypto.getRandomValues(new Uint8Array(16)));
const seal=async(key,obj)=>{
 const iv=crypto.getRandomValues(new Uint8Array(12));
 return {iv:b64(iv),ct:b64(await crypto.subtle.encrypt({name:'AES-GCM',iv},key,enc.encode(JSON.stringify(obj))))};
};
const open=async(key,box)=>JSON.parse(dec.decode(await crypto.subtle.decrypt({name:'AES-GCM',iv:un64(box.iv)},key,un64(box.ct))));
const inviteParams=new URLSearchParams(location.hash.slice(1));
const brokerDefault='wss://broker.emqx.io:8084/mqtt';
function brokerFromInvite(value){
 try{
  const u=new URL(value);
  if(['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://mqtt.iotbhai.io/mqtt'].includes(u.href))return u.href;
  if(location.hostname==='127.0.0.1'&&u.protocol==='ws:'&&u.hostname==='127.0.0.1'&&
   /^\d{1,5}$/.test(u.port)&&!u.username&&!u.password&&!u.search&&!u.hash&&u.pathname==='/mqtt')return u.href;
 }catch{}
 return brokerDefault;
}
const broker=brokerFromInvite(inviteParams.get('broker'));
let bus,signalKey,peerKey,pair,peer,room,secret,me='',name='',pc,events,motion,voice,direct,directTimer,manualClose=false;
let players=new Map(), rendered=new Map(),doors={},local=null,seq=0,mode='offline',joined=false,ready=false;
let retryTimer,rtcTimer,moveTimer,pingTimer,lastReceive=0,reconnects=0,trafficIn=0,trafficOut=0;
let samples=[],lastPing=0,lastAction=0,keys=new Set(),pendingPings=new Map(),lastActionMs=0;
let clockOffset=0,prevIn=0,prevOut=0,prevMetricTime=performance.now(),inRate=0,outRate=0;
let signalQueue=Promise.resolve(),hostVerifyKey=null;
async function verifyHost(msg){
 if(!hostVerifyKey)return false;
 if(typeof msg.sig!=='string')return false;
 const body=msg.type==='welcome'
  ?{peer,pub:msg.pub,forceRelay:msg.forceRelay,iceServers:msg.iceServers}
  :{peer,sdp:msg.sdp};
 try{return await crypto.subtle.verify({name:'ECDSA',hash:'SHA-256'},hostVerifyKey,un64(msg.sig),enc.encode(JSON.stringify(body)))}
 catch{return false}
}
let iceServers=[{urls:'stun:stun.l.google.com:19302'},{urls:'stun:stun.cloudflare.com:3478'}];
function validatedIce(list){
 if(!Array.isArray(list))return iceServers;
 return list.slice(0,12).flatMap(s=>{
  if(!s||typeof s!=='object')return [];
  const urls=(Array.isArray(s.urls)?s.urls:[s.urls]).filter(u=>typeof u==='string'&&u.length<512&&/^(stun|stuns|turn|turns):[^\s]+$/i.test(u));
  if(!urls.length)return [];
  const entry={urls};
  if(typeof s.username==='string')entry.username=s.username;
  if(typeof s.credential==='string')entry.credential=s.credential;
  return [entry];
 });
}
const status=(text,on=false)=>{$('status').textContent=text;$('status').classList.toggle('on',on)};
const error=text=>{$('error').textContent=text};
function line(text,kind=''){
 const p=document.createElement('p');p.textContent=text;if(kind)p.style.color=kind;
 $('chatLog').append(p);while($('chatLog').children.length>100)$('chatLog').firstChild.remove();
 $('chatLog').scrollTop=$('chatLog').scrollHeight;
}
async function signal(obj){
 if(!bus?.connected||!signalKey)return;
 const body=JSON.stringify(await seal(signalKey,obj));trafficOut+=body.length;
 bus.publish('gmt/'+room+'/host',body,{qos:0,retain:false});
}
function iceDone(p){
 if(p.iceGatheringState==='complete')return Promise.resolve();
 return new Promise(resolve=>{const done=()=>{clearTimeout(timer);p.removeEventListener('icegatheringstatechange',check);resolve()};
 const check=()=>{if(p.iceGatheringState==='complete')done()};const timer=setTimeout(done,8000);p.addEventListener('icegatheringstatechange',check)});
}
function rtcClose(){
 clearTimeout(rtcTimer);if(pc){pc.onconnectionstatechange=null;pc.close()}pc=null;events=null;motion=null;
}
function bindChannel(ch){
 ch.onopen=()=>{if(events?.readyState==='open'){mode='WebRTC';status('WebRTC подключен',true)}};
 ch.onclose=()=>{if(joined){mode='WSS relay';status('Ретранслятор',true)}};
 ch.onmessage=e=>{trafficIn+=String(e.data).length;try{receive(JSON.parse(e.data))}catch{}};
}
async function startRTC(){
 rtcClose();
 try{
  pc=new RTCPeerConnection({iceServers});
  const current=pc;
  events=pc.createDataChannel('events',{ordered:true});
  motion=pc.createDataChannel('motion',{ordered:false,maxRetransmits:0});
  bindChannel(events);bindChannel(motion);
  pc.onconnectionstatechange=()=>{if(current!==pc)return;if(['failed','disconnected','closed'].includes(pc.connectionState)){mode='WSS relay';status('Ретранслятор',true)}};
  await pc.setLocalDescription(await pc.createOffer());await iceDone(pc);
  if(current!==pc)return;
  const sdp={type:pc.localDescription.type,sdp:pc.localDescription.sdp};
  await signal({type:'offer',peer,box:await seal(peerKey,{sdp})});
  rtcTimer=setTimeout(()=>{if(events?.readyState!=='open'){mode='WSS relay';status('Ретранслятор',true)}},12000);
 }catch(e){line('WebRTC недоступен, используется ретранслятор');mode='WSS relay'}
}
async function send(obj,fast=false){
 if(direct?.readyState===WebSocket.OPEN){
  if(direct.bufferedAmount>64000&&fast)return;
  const data=JSON.stringify(obj);direct.send(data);trafficOut+=data.length;return;
 }
 const channel=fast?motion:events;
 if(channel?.readyState==='open'&&channel.bufferedAmount<64000){
  const data=JSON.stringify(obj);channel.send(data);trafficOut+=data.length;return;
 }
 if(peerKey&&bus?.connected){
  const box=await seal(peerKey,obj);await signal({type:'data',peer,box});
 }
}
async function onSignal(buf){
 try{
  trafficIn+=buf.length;const msg=await open(signalKey,JSON.parse(buf.toString()));
  if(msg.type==='welcome'){
   if(hostVerifyKey&&!await verifyHost(msg))return;
   const pub=await crypto.subtle.importKey('raw',un64(msg.pub),{name:'ECDH',namedCurve:'P-256'},false,[]);
   peerKey=await crypto.subtle.deriveKey({name:'ECDH',public:pub},pair.privateKey,{name:'AES-GCM',length:256},false,['encrypt','decrypt']);
   mode='WSS relay';status('Ретранслятор',true);ready=true;
   clearInterval(retryTimer);iceServers=validatedIce(msg.iceServers);
   if(!msg.forceRelay)await startRTC();
   else mode='WSS relay';
  }else if(msg.type==='rtcUnavailable'&&!hostVerifyKey){rtcClose();mode='WSS relay';status('Ретранслятор',true)}
  else if(msg.type==='answer'&&pc){if(hostVerifyKey&&!await verifyHost(msg))return;await pc.setRemoteDescription(msg.sdp)}
  else if(msg.type==='data'&&peerKey){receive(await open(peerKey,msg.box))}
 }catch(e){console.debug('Ignored signaling',e.message)}
}
async function hello(){
 if(!bus?.connected)return;
 if(!pair)pair=await crypto.subtle.generateKey({name:'ECDH',namedCurve:'P-256'},true,['deriveKey','deriveBits']);
 const pub=b64(await crypto.subtle.exportKey('raw',pair.publicKey));
 await signal({type:'hello',peer,name,pub});
 clearInterval(retryTimer);
 retryTimer=setInterval(()=>{if(!ready&&bus?.connected)signal({type:'hello',peer,name,pub})},4000);
}
async function connect(e){
 e?.preventDefault();error('');
 name=$('name').value.trim().slice(0,24);
 const parts=$('room').value.trim().split('~');secret=parts[0];
 const keyText=parts[1]||inviteParams.get('key');hostVerifyKey=null;
 if(!name||!/^[A-Za-z0-9_-]{43}$/.test(secret)){error('Введите имя и полный код приглашения из 43 символов.');return}
 if(!keyText){error('Нужен полный код приглашения с ключом сервера или ссылка от организатора.');return}
 if(!crypto.subtle){error('Нужен HTTPS или localhost.');return}
 $('connect').disabled=true;
 try{
  if(keyText){
   try{hostVerifyKey=await crypto.subtle.importKey('raw',un64(keyText),{name:'ECDSA',namedCurve:'P-256'},false,['verify'])}
   catch{throw Error('Неверный ключ сервера в приглашении.')}
  }
  const hash=await crypto.subtle.digest('SHA-256',enc.encode(secret));
  room=hex(hash).slice(0,32);signalKey=await crypto.subtle.importKey('raw',hash,'AES-GCM',false,['encrypt','decrypt']);
  peer=random();pair=null;ready=false;joined=false;peerKey=null;me='';players.clear();rendered.clear();local=null;manualClose=false;
  status('Подключение');
  if(await tryDirect())return;
  connectBroker();
 }catch(e){error(e.message);$('connect').disabled=false}
}
async function tryDirect(){
 let u;
 try{u=new URL(inviteParams.get('direct'));if(u.protocol!=='wss:'||u.username||u.password||u.search||u.hash)return false}
 catch{return false}
 return new Promise(resolve=>{
  let settled=false,ws;
  const finish=ok=>{if(settled)return;settled=true;clearTimeout(directTimer);if(!ok){direct=null;try{ws?.close()}catch{}}resolve(ok)};
  try{ws=new WebSocket(u.href);direct=ws}catch{finish(false);return}
  directTimer=setTimeout(()=>finish(false),8000);
  ws.onopen=()=>ws.send(JSON.stringify({type:'hello',secret,name}));
  ws.onmessage=e=>{
   try{const msg=JSON.parse(e.data);trafficIn+=String(e.data).length;
    if(msg.type==='welcomeGame'){mode='WSS direct';finish(true)}
    if(settled&&direct===ws)receive(msg);
   }catch{}
  };
  ws.onerror=()=>finish(false);
  ws.onclose=()=>{
   if(!settled){finish(false);return}
   if(direct===ws){direct=null;if(!manualClose){status('Переподключение');ready=false;connectBroker()}}
  };
 });
}
function connectBroker(){
  if(bus||manualClose)return;
  bus=mqtt.connect(broker,{clientId:'gmt_'+peer,clean:true,connectTimeout:12000,reconnectPeriod:3000});
  bus.on('connect',()=>{
   bus.subscribe('gmt/'+room+'/p/'+peer,{qos:0},err=>{if(err){error(err.message);return}hello().catch(x=>error(x.message))});
  });
  bus.on('message',(_,buf)=>{signalQueue=signalQueue.then(()=>onSignal(buf)).catch(()=>{})});
  bus.on('close',()=>{if(bus){ready=false;reconnects++;status('Переподключение');rtcClose()}});
  bus.on('error',e=>{error('Ошибка соединения: '+e.message);status('Ошибка сети')});
  setTimeout(()=>{if(!joined&&bus)error('Нет ответа сервера. Проверьте код и доступность сети.')},20000);
}
function setPlayer(p,initial=false){
 if(!p||!p.id)return;
 const old=players.get(p.id)||{};const merged={...old,...p};players.set(p.id,merged);
 if(p.id===me){
  if(!local||initial||local.room!==merged.room||Math.hypot(local.x-merged.x,local.y-merged.y)>55){
   local={...merged};
  }
 }
 if(!rendered.has(p.id))rendered.set(p.id,{...merged});
}
function receive(m){
 lastReceive=Date.now();if(!m||typeof m.type!=='string')return;
 if(m.type==='welcomeGame'){
  me=m.id;players.clear();rendered.clear();local=null;
  const arr=Array.isArray(m.players)?m.players:Object.values(m.players||{});
  arr.forEach(p=>setPlayer(p,true));doors=m.doors||{};joined=true;ready=true;
  $('join').hidden=true;$('game').hidden=false;error('');status(mode+' подключен',true);
  if(!voice)voice=new Voice({id:()=>me,players:()=>players,local:()=>local,send:o=>send(o),notice:line,iceServers});
  startLoops();updateRecipients();line('Вы подключились к комнате.');
 }else if(m.type==='delta'){
  const arr=Array.isArray(m.players)?m.players:Object.values(m.players||{});
  arr.forEach(p=>setPlayer(p));if(m.doors)doors=m.doors;
  if(m.removed)for(const id of m.removed){players.delete(id);rendered.delete(id)}
  if(m.left)for(const id of (Array.isArray(m.left)?m.left:[m.left])){players.delete(id);rendered.delete(id)}
  updateRecipients();
 }else if(m.type==='chat'){
  line((m.private?'Лично · ':'')+(m.name||m.from)+': '+m.text,m.private?'#e5b775':'');
 }else if(m.type==='event'){
  if(Number.isFinite(m.actionTime))lastActionMs=Math.max(0,Date.now()+clockOffset-m.actionTime);
  line('Событие: '+({door:'дверь',portal:'переход',bell:'звонок'}[m.object]||m.object));
 }else if(m.type==='pong'){
  if(pendingPings.has(m.t)){const elapsed=performance.now()-pendingPings.get(m.t);pendingPings.delete(m.t);
   if(Number.isFinite(m.serverTime))clockOffset=m.serverTime-(Date.now()-elapsed/2);
   samples.push(elapsed);if(samples.length>120)samples.shift()}
 }else if(m.type==='voiceSignal')voice?.signal(m.from,m.signal);
 else if(m.type==='error')line('Сервер: '+(m.message||'ошибка'),'#ff9c91');
}
let lastTick=performance.now();
function startLoops(){
 clearInterval(moveTimer);clearInterval(pingTimer);lastTick=performance.now();
 moveTimer=setInterval(()=>{
  const now=performance.now(),dt=Math.min(.09,(now-lastTick)/1000);lastTick=now;
  if(!joined||!local)return;
  if(document.activeElement?.matches('input,select,textarea'))return;
  let dx=(keys.has('d')?1:0)-(keys.has('a')?1:0),dy=(keys.has('s')?1:0)-(keys.has('w')?1:0);
  const n=Math.hypot(dx,dy);if(!n)return;
  dx/=n;dy/=n;local.x=Math.max(15,Math.min(785,local.x+dx*160*dt));local.y=Math.max(15,Math.min(485,local.y+dy*160*dt));
  local.dir=Math.atan2(dy,dx);send({type:'move',seq:++seq,x:local.x,y:local.y,room:local.room,dir:local.dir},true);
 },50);
 pingTimer=setInterval(()=>{
  if(!joined)return;const t=++lastPing;pendingPings.set(t,performance.now());send({type:'ping',t});
  for(const [k,v] of pendingPings)if(performance.now()-v>15000)pendingPings.delete(k);
 },1000);
}
function interact(){
 if(!local)return;
 const objects=[['bell',200,150],['door',400,250],['portal',700,250]];
 const nearest=objects.map(([object,x,y])=>({object,d:Math.hypot(local.x-x,local.y-y)})).sort((a,b)=>a.d-b.d)[0];
 if(nearest.d>90){line('Подойдите ближе к объекту.');return}
 send({type:'interact',object:nearest.object,actionTime:Date.now()+clockOffset});
}
function updateRecipients(){
 const select=$('recipient'),current=select.value;
 const opts=[new Option('Всем','')];
 for(const p of players.values())if(p.id!==me)opts.push(new Option(p.name||p.id,p.id));
 const signature=JSON.stringify(opts.map(o=>[o.value,o.text]));
 if(select.dataset.signature!==signature){select.replaceChildren(...opts);select.value=opts.some(o=>o.value===current)?current:'';select.dataset.signature=signature}
}
const canvas=$('world'),ctx=canvas.getContext('2d');
function draw(){
 requestAnimationFrame(draw);if(!joined||!local)return;
 const roomNo=local.room||0;
 $('roomTitle').textContent='Помещение '+(roomNo+1);$('playersCount').textContent=players.size+' игроков';
 ctx.clearRect(0,0,800,500);ctx.fillStyle=roomNo?'#292438':'#253036';ctx.fillRect(0,0,800,500);
 ctx.strokeStyle='#ffffff0b';ctx.lineWidth=1;
 for(let x=0;x<800;x+=25){ctx.beginPath();ctx.moveTo(x,0);ctx.lineTo(x,500);ctx.stroke()}
 for(let y=0;y<500;y+=25){ctx.beginPath();ctx.moveTo(0,y);ctx.lineTo(800,y);ctx.stroke()}
 ctx.fillStyle='#414c54';ctx.fillRect(394,0,12,200);ctx.fillRect(394,300,12,200);
 ctx.fillStyle=doors[roomNo]?'#80d2b0':'#b9794c';ctx.fillRect(394,200,12,100);
 for(const [label,x,y,color] of [['Звонок',200,150,'#e5b775'],['Дверь',400,250,'#e5b775'],['Переход',700,250,'#9b95e5']]){
  ctx.fillStyle=color;ctx.beginPath();ctx.arc(x,y,13,0,Math.PI*2);ctx.fill();
  ctx.fillStyle='#e9e9e5';ctx.font='14px system-ui';ctx.textAlign='center';ctx.fillText(label,x,y-21);
 }
 for(const [id,p] of players){
  if(p.room!==roomNo)continue;
  let r=rendered.get(id)||{...p};rendered.set(id,r);
  const target=id===me?local:p;r.x+=(target.x-r.x)*(id===me?.55:.18);r.y+=(target.y-r.y)*(id===me?.55:.18);
  ctx.fillStyle=id===me?'#80d2b0':'#e5b775';ctx.beginPath();ctx.arc(r.x,r.y,13,0,Math.PI*2);ctx.fill();
  ctx.strokeStyle='#13171e';ctx.lineWidth=3;ctx.beginPath();ctx.moveTo(r.x,r.y);ctx.lineTo(r.x+Math.cos(target.dir||0)*16,r.y+Math.sin(target.dir||0)*16);ctx.stroke();
  ctx.fillStyle='#fff';ctx.font='15px system-ui';ctx.textAlign='center';ctx.fillText(p.name||'',r.x,r.y-21);
 }
 voice?.update();
}
function metrics(){
 const now=performance.now(),dt=Math.max(.001,(now-prevMetricTime)/1000);
 inRate=(trafficIn-prevIn)/dt;outRate=(trafficOut-prevOut)/dt;
 prevIn=trafficIn;prevOut=trafficOut;prevMetricTime=now;
 const sorted=[...samples].sort((a,b)=>a-b),n=sorted.length;
 const fmt=x=>Number.isFinite(x)?Math.round(x)+' мс':'нет данных';
 const avg=n?samples.reduce((a,b)=>a+b,0)/n:NaN;
 const med=n?(sorted[Math.floor((n-1)/2)]+sorted[Math.floor(n/2)])/2:NaN;
 const jitter=n>1?samples.slice(1).reduce((a,b,i)=>a+Math.abs(b-samples[i]),0)/(n-1):NaN;
 const data=[['Текущая RTT',fmt(samples.at(-1))],['Средняя RTT',fmt(avg)],['Медиана',fmt(med)],['95-й процентиль',fmt(sorted[Math.ceil(n*.95)-1])],['Максимум',fmt(sorted.at(-1))],['Колебания',fmt(jitter)],['Транспорт',mode],['Игроков',players.size],['Частота движения','20 Гц'],['Входящий',Math.round(inRate/1024*10)/10+' КБ/с'],['Исходящий',Math.round(outRate/1024*10)/10+' КБ/с'],['Переподключения',reconnects],['Доставка события ≈',fmt(lastActionMs||NaN)],['Потери данных','недоступно']];
 if(pc?.connectionState==='connected')pc.getStats().then(stats=>{
  let pairId;stats.forEach(s=>{if(s.type==='transport'&&s.selectedCandidatePairId)pairId=s.selectedCandidatePairId});
  const pair=stats.get(pairId);if(pair){const c=stats.get(pair.localCandidateId),r=stats.get(pair.remoteCandidateId);const kind=[c?.candidateType,r?.candidateType].includes('relay')?'TURN': 'прямое';const d=[...$('metrics').querySelectorAll('dd')];if(d[6])d[6].textContent='WebRTC · '+kind;}
 }).catch(()=>{});
 const dl=$('metrics');dl.replaceChildren(...data.flatMap(([k,v])=>{const dt=document.createElement('dt'),dd=document.createElement('dd');dt.textContent=k;dd.textContent=v;return [dt,dd]}));
}
function disconnect(){
 manualClose=true;clearTimeout(directTimer);const oldDirect=direct;direct=null;oldDirect?.close();
 const old=bus;bus=null;old?.end(true);rtcClose();voice?.close();voice=null;
 clearInterval(retryTimer);clearInterval(moveTimer);clearInterval(pingTimer);
 joined=false;ready=false;peerKey=null;pair=null;players.clear();rendered.clear();local=null;mode='offline';keys.clear();
 $('join').hidden=false;$('game').hidden=true;$('connect').disabled=false;status('Не подключено');error('');
}
$('joinForm').addEventListener('submit',connect);
$('disconnect').onclick=disconnect;$('interact').onclick=interact;
$('chatForm').onsubmit=e=>{e.preventDefault();const text=$('chatInput').value.trim(),to=$('recipient').value;
 if(text){send({type:'chat',text,...(to?{to}:{})});$('chatInput').value='';}};
$('mic').onclick=()=>voice?.toggleMic();
$('ptt').onpointerdown=e=>{e.currentTarget.setPointerCapture(e.pointerId);voice?.talk(true)};
for(const event of ['pointerup','pointercancel','lostpointercapture'])$('ptt').addEventListener(event,()=>voice?.talk(false));
window.addEventListener('keydown',e=>{if(e.target.matches('input,select,textarea'))return;
 const k=e.key.toLowerCase();if(['w','a','s','d','e','v'].includes(k)){e.preventDefault();keys.add(k);if(k==='e'&&!e.repeat)interact();if(k==='v')voice?.talk(true)}});
window.addEventListener('keyup',e=>{const k=e.key.toLowerCase();keys.delete(k);if(k==='v')voice?.talk(false)});
window.addEventListener('blur',()=>{keys.clear();voice?.talk(false)});
const invite=inviteParams.get('room'),inviteKey=inviteParams.get('key');
if(invite)$('room').value=invite+(inviteKey?'~'+inviteKey:'');
requestAnimationFrame(draw);setInterval(metrics,1000);
