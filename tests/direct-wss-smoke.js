// Loopback TLS test. OPENSSL may point to an openssl executable.
const fs=require('node:fs'),os=require('node:os'),path=require('node:path'),cp=require('node:child_process'),crypto=require('node:crypto');
const {WebSocket}=require('ws');
let dir,broker,host,sockets=[];
const timeout=setTimeout(()=>{console.error('Direct WSS test timed out');cleanup(1);},35000);
function cleanup(code){
 clearTimeout(timeout);
 for(const s of sockets)s.terminate();
 if(host)host.kill();
 if(broker)broker.close();
 if(dir)try{fs.rmSync(dir,{recursive:true,force:true});}catch{}
 setTimeout(()=>process.exit(code),300);
}
async function main(){
 dir=fs.mkdtempSync(path.join(os.tmpdir(),'gmt-tls-'));
 const cert=path.join(dir,'cert.pem'),key=path.join(dir,'key.pem'),secret=crypto.randomBytes(32).toString('base64url');
 const openssl=process.env.OPENSSL || (fs.existsSync('C:/Program Files/Git/usr/bin/openssl.exe')?'C:/Program Files/Git/usr/bin/openssl.exe':'openssl');
 const config=path.join(dir,'openssl.cnf');fs.writeFileSync(config,'[req]\ndistinguished_name=dn\n[dn]\n');
 const args=['req','-config',config,'-x509','-newkey','rsa:2048','-nodes','-keyout',key,'-out',cert,'-days','1','-subj','/CN=localhost','-addext','subjectAltName=DNS:localhost,IP:127.0.0.1'];
 const res=cp.spawnSync(openssl,args,{encoding:'utf8'});if(res.status!==0)throw Error('OpenSSL failed: '+res.stderr);
 broker=await require('./local-broker').start();
 host=cp.spawn(process.execPath,[path.join(__dirname,'..','server.js')],{env:{...process.env,MQTT_URL:broker.url,ROOM_SECRET:secret,RUNTIME_FILE:path.join(dir,'runtime.json'),TLS_CERT_FILE:cert,TLS_KEY_FILE:key,WSS_HOST:'127.0.0.1',WSS_PORT:'0'},stdio:['ignore','pipe','pipe']});
 host.stderr.on('data',d=>process.stderr.write(d));
 const port=await new Promise((resolve,reject)=>{let buf='';host.stdout.on('data',d=>{buf+=d;const m=buf.match(/port: (\d+)/);if(m)resolve(Number(m[1]));});host.on('exit',c=>reject(Error('Host exited '+c)));});
 const connect=async name=>{
  const ws=new WebSocket('wss://127.0.0.1:'+port+'/game',{ca:fs.readFileSync(cert)});
  sockets.push(ws);const messages=[];ws.on('message',d=>messages.push(JSON.parse(d.toString())));
  await new Promise((resolve,reject)=>{ws.once('open',resolve);ws.once('error',reject);});
  ws.send(JSON.stringify({type:'hello',secret,name}));
  for(let i=0;i<100;i++){const w=messages.find(x=>x.type==='welcomeGame');if(w)return {ws,messages,id:w.id};await new Promise(r=>setTimeout(r,50));}
  throw Error('No welcome');
 };
 const a=await connect('Alice'),b=await connect('Bob'),c=await connect('Carol');
 a.ws.send(JSON.stringify({type:'ping',t:42}));
 a.ws.send(JSON.stringify({type:'chat',to:b.id,text:'private test'}));
 await new Promise(r=>setTimeout(r,500));
 if(!a.messages.some(x=>x.type==='pong'&&x.t===42))throw Error('Missing pong');
 if(!b.messages.some(x=>x.type==='chat'&&x.private&&x.text==='private test'))throw Error('Missing private message');
 if(c.messages.some(x=>x.type==='chat'))throw Error('Private message leaked');
 console.log('Direct TLS WSS, ping/pong and private chat isolation OK');cleanup(0);
}
main().catch(e=>{console.error(e);cleanup(1);});
