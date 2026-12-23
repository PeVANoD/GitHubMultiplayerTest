const WebSocket=require('ws');
const urls=[
 'wss://broker.emqx.io:8084/mqtt',
 'wss://broker.emqx.io/mqtt',
 'wss://broker.hivemq.com:8884/mqtt',
 'wss://broker.hivemq.com/mqtt',
 'wss://test.mosquitto.org:8081/mqtt',
 'wss://mqtt.eclipseprojects.io/mqtt',
 'wss://mqtt.eclipseprojects.io:443/mqtt',
 'wss://broker.hivemq.com:8000/mqtt'
];
Promise.all(urls.map(url=>new Promise(resolve=>{
 let done=false;
 const start=Date.now();
 const ws=new WebSocket(url,'mqtt',{handshakeTimeout:8000});
 const finish=result=>{if(done)return;done=true;console.log(JSON.stringify({url,result,ms:Date.now()-start}));resolve();};
 ws.on('open',()=>{finish('open');ws.close()});
 ws.on('error',e=>finish(e.message));
 setTimeout(()=>{if(!done){finish('timeout');ws.terminate()}},9000).unref();
}))).then(()=>{});
