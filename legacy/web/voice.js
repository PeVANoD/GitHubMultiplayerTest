// Separate proximity voice connections, authorized by the host.
const $=id=>document.getElementById(id);
function iceDone(pc){
 if(pc.iceGatheringState==='complete')return Promise.resolve();
 return new Promise(resolve=>{
  const finish=()=>{clearTimeout(timer);pc.removeEventListener('icegatheringstatechange',check);resolve()};
  const check=()=>{if(pc.iceGatheringState==='complete')finish()};
  const timer=setTimeout(finish,8000);pc.addEventListener('icegatheringstatechange',check);
 });
}
export class Voice {
 constructor({id,players,local,send,notice,iceServers}){
  Object.assign(this,{id,players,local,send,notice,iceServers});
  this.links=new Map();this.stream=null;this.talking=false;this.closed=false;
  this.serial=Promise.resolve();this.lastUpdate=0;this.generation=0;
  const label=document.createElement('label');label.textContent='Голосовой канал';
  this.target=document.createElement('select');this.target.setAttribute('aria-label','Получатель голоса');
  this.target.add(new Option('Рядом со мной',''));label.append(this.target);$('voiceInfo').before(label);
  this.label=label;this.target.onchange=()=>this.talk(false);
 }
 allowed(id){
  const a=this.local(),b=this.players().get(id);
  return !!(a&&b&&id!==this.id()&&a.room===b.room&&Math.hypot(a.x-b.x,a.y-b.y)<=250);
 }
 async toggleMic(){
  if(this.stream){
   this.talk(false);this.stream.getTracks().forEach(t=>t.stop());this.stream=null;
   $('mic').textContent='Включить микрофон';$('ptt').disabled=true;
   $('voiceInfo').textContent='Микрофон выключен.';return;
  }
  try{
   const stream=await navigator.mediaDevices.getUserMedia({audio:{echoCancellation:true,noiseSuppression:true}});
   if(this.closed){stream.getTracks().forEach(t=>t.stop());return}
   this.stream=stream;stream.getAudioTracks()[0].enabled=false;
   $('mic').textContent='Выключить микрофон';$('ptt').disabled=false;
   $('voiceInfo').textContent='Удерживайте V или кнопку для речи.';
  }catch(e){$('voiceInfo').textContent='Микрофон недоступен: '+e.message}
 }
 talk(on){
  this.talking=!!on&&!!this.stream;
  const generation=++this.generation;
  if(this.stream)this.stream.getAudioTracks()[0].enabled=false;
  this.serial=this.serial.catch(()=>{}).then(async()=>{
   const track=this.stream?.getAudioTracks()[0]||null,target=this.target.value;
   for(const [id,l] of this.links){
    const want=this.talking&&this.allowed(id)&&(!target||target===id)?track:null;
    await l.sender?.replaceTrack(want).catch(()=>{});
   }
   if(track&&this.talking&&generation===this.generation)track.enabled=true;
   $('voiceInfo').textContent=this.talking?'Передача голоса':'Удерживайте V или кнопку для речи.';
  });
 }
 create(id){
  if(this.links.has(id))return this.links.get(id);
  const pc=new RTCPeerConnection({iceServers:this.iceServers});
  const audio=new Audio();audio.autoplay=true;
  const l={pc,audio,sender:null,requested:Date.now()};this.links.set(id,l);
  pc.ontrack=e=>{audio.srcObject=e.streams[0]||new MediaStream([e.track]);audio.play().catch(()=>this.notice('Нажмите на страницу для воспроизведения голоса.'))};
  pc.onconnectionstatechange=()=>{if(['failed','closed'].includes(pc.connectionState))this.drop(id)};
  return l;
 }
 async offer(id){
  if(!this.allowed(id)||this.links.has(id))return;
  const l=this.create(id);l.sender=l.pc.addTransceiver('audio',{direction:'sendrecv'}).sender;
  try{
   await l.pc.setLocalDescription(await l.pc.createOffer());await iceDone(l.pc);
   if(this.allowed(id)&&this.links.get(id)===l)this.send({type:'voiceSignal',to:id,signal:{kind:'offer',sdp:l.pc.localDescription.toJSON()}});
  }catch(e){this.drop(id)}
 }
 async signal(id,s){
  if(!this.allowed(id)||!s)return;
  try{
   if(s.kind==='request'){if(this.id()<id)await this.offer(id);return}
   if(s.kind==='offer'&&this.id()>id){
    const l=this.create(id);await l.pc.setRemoteDescription(s.sdp);
    l.sender=l.pc.getTransceivers()[0].sender;
    await l.pc.setLocalDescription(await l.pc.createAnswer());await iceDone(l.pc);
    if(this.allowed(id))this.send({type:'voiceSignal',to:id,signal:{kind:'answer',sdp:l.pc.localDescription.toJSON()}});
    this.talk(this.talking);
   }else if(s.kind==='answer'&&this.links.has(id)){
    await this.links.get(id).pc.setRemoteDescription(s.sdp);this.talk(this.talking);
   }
  }catch(e){this.drop(id)}
 }
 drop(id){
  const l=this.links.get(id);if(!l)return;
  this.links.delete(id);l.pc.onconnectionstatechange=null;l.pc.close();l.audio.pause();l.audio.srcObject=null;
 }
 update(){
  if(this.closed||Date.now()-this.lastUpdate<500)return;this.lastUpdate=Date.now();
  for(const [id,l] of this.links){
   if(!this.allowed(id)||(!['connected','connecting'].includes(l.pc.connectionState)&&Date.now()-l.requested>20000)){this.drop(id);continue}
   const a=this.local(),b=this.players().get(id);
   l.audio.volume=Math.max(0,1-Math.hypot(a.x-b.x,a.y-b.y)/250);
  }
  const current=this.target.value,options=[new Option('Рядом со мной','')];
  for(const p of this.players().values())if(this.allowed(p.id))options.push(new Option(p.name,p.id));
  const sig=JSON.stringify(options.map(o=>[o.value,o.text]));
  if(sig!==this.target.dataset.sig){
   this.talk(false);this.target.replaceChildren(...options);
   if(current&&!options.some(o=>o.value===current))this.target.add(new Option('Получатель недоступен',current));
   this.target.value=current;
   this.target.dataset.sig=sig;
  }
  if(!this.stream)return;
  for(const p of this.players().values()){
   if(!this.allowed(p.id)||this.links.has(p.id))continue;
   if(this.id()<p.id)this.offer(p.id);
   else this.send({type:'voiceSignal',to:p.id,signal:{kind:'request'}});
  }
 }
 close(){
  this.closed=true;this.talk(false);
  for(const id of [...this.links.keys()])this.drop(id);
  this.stream?.getTracks().forEach(t=>t.stop());this.label.remove();
 }
}
