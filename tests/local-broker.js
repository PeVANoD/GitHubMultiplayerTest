// Minimal MQTT 3.1.1 test broker, bound to loopback. Never use as a public service.
const {WebSocketServer,WebSocket}=require('ws');
const packet=require('mqtt-packet');
async function start(){
 const wss=new WebSocketServer({host:'127.0.0.1',port:0});
 await new Promise((resolve,reject)=>{wss.once('listening',resolve);wss.once('error',reject);});
 const subscriptions=new Map();
 wss.on('connection',ws=>{
  const parser=packet.parser({protocolVersion:4}),topics=new Set();
  subscriptions.set(ws,topics);
  const send=p=>{if(ws.readyState===WebSocket.OPEN)ws.send(packet.generate(p,{protocolVersion:4}));};
  ws.on('message',d=>parser.parse(d));ws.on('close',()=>subscriptions.delete(ws));
  parser.on('error',()=>ws.close());
  parser.on('packet',p=>{
   if(p.cmd==='connect')send({cmd:'connack',returnCode:0,sessionPresent:false});
   else if(p.cmd==='subscribe'){p.subscriptions.forEach(s=>topics.add(s.topic));send({cmd:'suback',messageId:p.messageId,granted:p.subscriptions.map(()=>0)});}
   else if(p.cmd==='publish'){
    for(const [other,ts] of subscriptions)if(ts.has(p.topic)&&other.readyState===WebSocket.OPEN)
      other.send(packet.generate({cmd:'publish',topic:p.topic,payload:p.payload,qos:0,retain:false,dup:false},{protocolVersion:4}));
   }else if(p.cmd==='pingreq')send({cmd:'pingresp'});
   else if(p.cmd==='disconnect')ws.close();
  });
 });
 return {url:'ws://127.0.0.1:'+wss.address().port+'/mqtt',close(){for(const ws of wss.clients)ws.terminate();wss.close();}};
}
module.exports={start};
