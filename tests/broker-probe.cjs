const mqtt=require('mqtt'),crypto=require('node:crypto');
const urls=['wss://mqtt.iotbhai.io/mqtt','wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt'];
Promise.all(urls.map(url=>new Promise(resolve=>{
 const topic='gmt-probe/'+crypto.randomBytes(16).toString('hex');
 const opts={connectTimeout:10000,reconnectPeriod:0};
 const a=mqtt.connect(url,opts),b=mqtt.connect(url,opts);
 let ca=false,cb=false,sent=0;
 const done=result=>{clearTimeout(timer);a.end(true);b.end(true);console.log(url,result);resolve()};
 const timer=setTimeout(()=>done('TIMEOUT'),15000);
 const send=()=>{if(ca&&cb){sent=Date.now();b.publish(topic,'ping')}};
 a.on('connect',()=>a.subscribe(topic,e=>{if(e)return done(e.message);ca=true;send()}));
 b.on('connect',()=>{cb=true;send()});
 a.on('message',(_,v)=>{if(v.toString()==='ping')done('OK '+(Date.now()-sent)+'ms')});
 a.on('error',e=>done(e.message));b.on('error',e=>done(e.message));
}))).then(()=>process.exit());
