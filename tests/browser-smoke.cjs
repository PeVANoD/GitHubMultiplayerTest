// Isolated Edge and Chrome profiles. Requires Windows and installed browsers.
const fs=require('node:fs'),path=require('node:path'),os=require('node:os');
const cp=require('node:child_process'),http=require('node:http'),WebSocket=require('ws');
const root=path.resolve(__dirname,'..'),temp=fs.mkdtempSync(path.join(os.tmpdir(),'gmt-smoke-'));
const children=[],sockets=[];
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
async function until(fn,ms=90000){
 const end=Date.now()+ms;let err;
 while(Date.now()<end){try{const v=await fn();if(v)return v}catch(e){err=e}await sleep(700)}
 throw Error('Timed out'+(err?': '+err.message:''));
}
function launch(exe,args,opts={}){
 const p=cp.spawn(exe,args,{cwd:root,windowsHide:true,stdio:'ignore',...opts});children.push(p);return p;
}
async function json(url,method='GET'){const r=await fetch(url,{method});if(!r.ok)throw Error(r.status);return r.json()}
async function browser(exe,label,url){
 const profile=path.join(temp,label);fs.mkdirSync(profile);
 launch(exe,['--headless=new','--disable-gpu','--no-first-run','--no-default-browser-check',
  '--use-fake-ui-for-media-stream','--use-fake-device-for-media-stream','--autoplay-policy=no-user-gesture-required',
  '--remote-debugging-port=0','--user-data-dir='+profile,'about:blank']);
 const port=await until(()=>{const f=path.join(profile,'DevToolsActivePort');return fs.existsSync(f)&&Number(fs.readFileSync(f,'utf8').split('\n')[0])},20000);
 const page=await json('http://127.0.0.1:'+port+'/json/new?'+encodeURIComponent(url),'PUT');
 const ws=new WebSocket(page.webSocketDebuggerUrl);sockets.push(ws);
 await new Promise((r,j)=>{ws.once('open',r);ws.once('error',j)});
 let seq=0;const pending=new Map();
 ws.on('message',raw=>{const m=JSON.parse(raw);if(m.id&&pending.has(m.id)){const [r,j]=pending.get(m.id);pending.delete(m.id);m.error?j(Error(m.error.message)):r(m.result)}});
 function call(method,params={}){return new Promise((r,j)=>{const id=++seq;pending.set(id,[r,j]);ws.send(JSON.stringify({id,method,params}))})}
 async function evaluate(expression){const v=await call('Runtime.evaluate',{expression,returnByValue:true,awaitPromise:true});if(v.exceptionDetails)throw Error(v.exceptionDetails.text);return v.result.value}
 await until(()=>evaluate("!!document.getElementById('joinForm') && document.readyState==='complete'"),20000);
 await evaluate("window.testPCs=[];window.RTCPeerConnection=class extends RTCPeerConnection{constructor(...a){super(...a);window.testPCs.push(this)}}");
 return {call,evaluate};
}
async function main(){
 const runtime=path.join(temp,'runtime.json');
 const reserve=http.createServer();await new Promise(r=>reserve.listen(0,'127.0.0.1',r));
 const brokerPort=reserve.address().port;await new Promise(r=>reserve.close(r));
 launch(process.execPath,['broker.js'],{env:{...process.env,BROKER_PORT:String(brokerPort)}});
 const broker='ws://127.0.0.1:'+brokerPort+'/mqtt';
 launch(process.execPath,['server.js'],{env:{...process.env,RUNTIME_FILE:runtime,MQTT_URL:broker}});
 await until(()=>fs.existsSync(runtime));
 const {secret,hostKey}=JSON.parse(fs.readFileSync(runtime,'utf8'));
 const server=http.createServer((req,res)=>{
  const name=new URL(req.url,'http://localhost').pathname.slice(1)||'index.html';
  if(!['index.html','style.css','client.bundle.js'].includes(name)){res.writeHead(404).end();return}
  res.setHeader('Content-Type',name.endsWith('.js')?'text/javascript':name.endsWith('.css')?'text/css':'text/html');
  fs.createReadStream(path.join(root,'docs',name)).pipe(res);
 });
 await new Promise(r=>server.listen(0,'127.0.0.1',r));
 const url='http://127.0.0.1:'+server.address().port+'/#room='+secret+'&key='+hostKey+'&broker='+encodeURIComponent(broker);
 const paths=['C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe','C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe'];
 const clients=[];
 for(let i=0;i<paths.length;i++){
  const c=await browser(paths[i],'browser'+i,url);clients.push(c);
  await c.evaluate("document.getElementById('name').value="+JSON.stringify('Browser '+i)+";document.getElementById('joinForm').requestSubmit()");
  await until(()=>c.evaluate("!document.getElementById('game').hidden"),90000);
  console.log('Joined browser',i);
 }
 await until(()=>clients[0].evaluate("document.getElementById('playersCount').textContent.startsWith('2')"));
 await clients[0].evaluate("document.getElementById('chatInput').value='smoke-public';document.getElementById('chatForm').requestSubmit()");
 await until(()=>clients[1].evaluate("document.getElementById('chatLog').textContent.includes('smoke-public')"));
 await clients[0].call('Input.dispatchKeyEvent',{type:'keyDown',key:'d',code:'KeyD'});
 await sleep(1200);
 await clients[0].call('Input.dispatchKeyEvent',{type:'keyUp',key:'d',code:'KeyD'});
 await sleep(2500);
 for(let i=0;i<2;i++){
  console.log('Browser',i,'metrics',await clients[i].evaluate("document.getElementById('metrics').innerText"));
  await clients[i].evaluate("document.getElementById('mic').click()");
 }
 await sleep(1200);
 for(let i=0;i<2;i++)console.log('Voice permission',i,await clients[i].evaluate("document.getElementById('voiceInfo').textContent"));
 await until(()=>clients[0].evaluate("window.testPCs.some(p=>p.getTransceivers().length&&p.connectionState==='connected')"),30000);
 await clients[0].evaluate("document.body.dispatchEvent(new KeyboardEvent('keydown',{key:'v',bubbles:true}))");
 await sleep(3500);
 const audio=await clients[1].evaluate("(async()=>{let bytes=0;for(const p of window.testPCs){const stats=await p.getStats();stats.forEach(s=>{if(s.type==='inbound-rtp'&&(s.kind==='audio'||s.mediaType==='audio'))bytes+=s.bytesReceived||0})}return bytes})()");
 await clients[0].evaluate("document.body.dispatchEvent(new KeyboardEvent('keyup',{key:'v',bubbles:true}))");
 console.log('Synthetic inbound audio bytes',audio);
 if(!audio)throw Error('No inbound audio received');
 server.close();
}
main().catch(e=>{console.error(e.message);process.exitCode=1}).finally(()=>{
 for(const s of sockets)s.close();
 for(const c of children)c.kill();
 setTimeout(()=>{
  try{fs.rmSync(temp,{recursive:true,force:true,maxRetries:5,retryDelay:200})}catch{}
  process.exit(process.exitCode||0);
 },1000);
});
