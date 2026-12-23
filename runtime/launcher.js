const fs=require('node:fs'),path=require('node:path'),cp=require('node:child_process'),crypto=require('node:crypto'),mqtt=require('mqtt');
const {startGodot}=require('./godot-process');
const root=path.resolve(__dirname,'..');
const file=n=>path.join(root,n);
const lock=file('runtime-launch.json'),stop=file('stop.request'),runtime=file('runtime.json');
const read=p=>{try{return JSON.parse(fs.readFileSync(p,'utf8'))}catch{return null}};
const alive=pid=>{try{process.kill(pid,0);return true}catch{return false}};
const sleep=n=>new Promise(r=>setTimeout(r,n));
const unlink=p=>{try{fs.unlinkSync(p)}catch{}};
const page='https://pevanod.github.io/GitHubMultiplayerTest/game/';
const brokers=['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://mqtt.iotbhai.io/mqtt'];
const invite=(r,broker)=>page+'#room='+encodeURIComponent(r.secret)+'&key='+encodeURIComponent(r.hostKey)+'&broker='+encodeURIComponent(broker);
function probe(url){return new Promise(resolve=>{
 const c=mqtt.connect(url,{connectTimeout:10000,reconnectPeriod:0,clientId:'probe_'+crypto.randomBytes(8).toString('hex')});
 const timer=setTimeout(()=>done(false),14000);let ended=false;
 function done(ok){if(ended)return;ended=true;clearTimeout(timer);c.end(true);resolve(ok);}
 c.on('connect',()=>{
  const topic='gmt/'+crypto.randomBytes(16).toString('hex')+'/host',value=crypto.randomBytes(8).toString('hex');
  c.subscribe(topic,{qos:0},e=>{if(e)return done(false);c.publish(topic,value,{qos:0});});
  c.on('message',(_,b)=>{if(b.toString()===value)done(true);});
 });
 c.on('error',()=>done(false));
});}
function announce(r,broker,open){
 const url=invite(r,broker);console.log('Invite: '+url);
 const clip=cp.spawnSync('clip.exe',{input:url});if(clip.status===0)console.log('Invite copied to clipboard.');
 if(open){const p=cp.spawn('explorer.exe',[url],{detached:true,windowsHide:true,stdio:'ignore'});p.on('error',()=>{});p.unref();}
}
async function main(){
 const action=process.argv[2],open=process.argv.includes('--open');
 if(action==='run'){
  const token=process.env.LAUNCH_TOKEN;
  fs.writeFileSync(lock,JSON.stringify({pid:process.pid,token,ready:false}),{flag:'wx'});
  unlink(runtime);unlink(stop);
  const out=fs.openSync(file('server.log'),'a');
  let host,game,ending=false,hostConnected=false;
  const finish=()=>{if(ending)return;ending=true;if(host)host.kill();if(game)game.kill();unlink(lock);unlink(stop);unlink(runtime);setTimeout(()=>process.exit(0),1000);};
  process.on('SIGINT',finish);process.on('SIGTERM',finish);process.on('uncaughtException',e=>{console.error(e.message);finish()});
  const timer=setInterval(()=>{if(fs.existsSync(stop))finish();},500);
  const checks=await Promise.all(brokers.map(probe));
  if(ending)return;
  const broker=brokers.find((_,i)=>checks[i]);
  if(!broker){console.error('No public broker passed the WSS round-trip test.');clearInterval(timer);finish();return;}
  try {
   const log={write:chunk=>fs.writeSync(out,chunk)};
   const started=startGodot(log);game=started.child;
   await started.ready;
   game.on('exit',finish);
  } catch(e) {console.error(e.message);clearInterval(timer);finish();return;}
  if(ending)return;
  host=cp.spawn(process.execPath,[file('server.js')],{cwd:root,windowsHide:true,env:{...process.env,MQTT_URL:broker},stdio:['ignore',out,out,'ipc']});
  host.on('message',m=>{if(m?.type==='broker-state'){
   hostConnected=m.connected;
   fs.writeFileSync(lock,JSON.stringify({pid:process.pid,token,ready:hostConnected,broker}));
  }});
  host.on('error',e=>{console.error(e.message);finish()});host.on('exit',finish);
  for(let i=0;i<60&&(!read(runtime)?.hostKey||!hostConnected)&&!ending;i++)await sleep(500);
  if(!read(runtime)?.hostKey||!hostConnected){console.error('Host connection failed.');finish();return;}
  fs.writeFileSync(lock,JSON.stringify({pid:process.pid,token,ready:true,broker}));
  setInterval(async()=>{if(!await probe(broker))console.error('Broker health check failed.');},60000);
  return;
 }
 let s=read(lock);if(s&&!alive(s.pid)){unlink(lock);s=null;}
 if(action==='status'){
  console.log(s?(s.ready?'Server running':'Connecting'):'Server stopped');
  const r=read(runtime);if(s?.ready&&r?.hostKey)console.log('Invite: '+invite(r,s.broker));return;
 }
 if(action==='stop'){
  if(!s){console.log('Server stopped');return;}
  fs.writeFileSync(stop,'stop');for(let i=0;i<90&&fs.existsSync(lock);i++)await sleep(500);
  if(fs.existsSync(lock))throw Error('Stop timed out. Check launcher.log.');
  console.log('Server stopped');return;
 }
 if(action!=='start')throw Error('Unknown action');
 if(!s){
  const token=crypto.randomUUID(),out=fs.openSync(file('launcher.log'),'a');
  const child=cp.spawn(process.execPath,[__filename,'run'],{cwd:root,env:{...process.env,LAUNCH_TOKEN:token},detached:true,windowsHide:true,stdio:['ignore',out,out]});child.unref();
  for(let i=0;i<100;i++){await sleep(500);s=read(lock);if(s?.token===token&&s.ready)break;if(!alive(child.pid))throw Error('No reachable broker. See launcher.log.');}
  if(s?.token!==token||!s.ready)throw Error('Connection timed out. See launcher.log.');
 }
 for(let i=0;i<70&&!s.ready;i++){await sleep(500);s=read(lock);if(!s)throw Error('Server stopped.');}
 const r=read(runtime);
 if(!s?.ready||!r?.hostKey||!alive(s.pid))throw Error('Public broker unavailable. See launcher.log.');
 announce(r,s.broker,open);
}
main().catch(e=>{console.error(e.message);process.exitCode=1;});
