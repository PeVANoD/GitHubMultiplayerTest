// Isolated loopback benchmark. Does not touch the live room, broker or secrets.
const fs=require('node:fs'),path=require('node:path'),os=require('node:os');
const cp=require('node:child_process');
const {start}=require('./local-broker.js');
const root=path.resolve(__dirname,'..'),temp=fs.mkdtempSync(path.join(os.tmpdir(),'gmt-load-'));
const runtime=path.join(temp,'runtime.json'),children=[];
const sleep=n=>new Promise(r=>setTimeout(r,n));
function spawn(args,env,inherit=false){
 const child=cp.spawn(process.execPath,args,{cwd:root,env:{...process.env,...env},
  windowsHide:true,stdio:inherit?'inherit':'ignore'});
 children.push(child);return child;
}
async function waitFor(fn,child,ms=20000){
 const end=Date.now()+ms;
 while(Date.now()<end){
  if(child.exitCode!==null)throw Error('Fixture exited '+child.exitCode);
  try{if(await fn())return;}catch{}
  await sleep(100);
 }
 throw Error('Fixture startup timed out');
}
async function main(){
 const broker=await start();
 closeBroker=()=>broker.close();
 const env={MQTT_URL:broker.url,RUNTIME_FILE:runtime,
  TEST_RUNTIME_FILE:runtime,ICE_SERVERS_JSON:'[]'};
 const host=spawn(['server.js'],env);
 await waitFor(()=>fs.existsSync(runtime),host);
 const modes=(process.env.TEST_MODES||'relay,rtc').split(',');
 for(const mode of modes){
  const test=spawn(['tests/load.cjs'],{...env,TEST_TRANSPORT:mode},true);
  const code=await new Promise((resolve,reject)=>{test.on('exit',resolve);test.on('error',reject);});
  if(code!==0)process.exitCode=1;
 }
}
let closeBroker=()=>{};
main().catch(e=>{console.error(e.message);process.exitCode=1;}).finally(async()=>{
 for(const p of children.reverse())if(p.exitCode===null)p.kill();
 closeBroker();
 await sleep(300);
 fs.rmSync(temp,{recursive:true,force:true});
});
