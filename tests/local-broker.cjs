// Loopback-only MQTT 3.1.1 test fixture. QoS 0, exact subscriptions only.
const net=require('node:net');
const clients=new Set();
function packet(type,body) {
 let n=body.length, enc=[];
 do {let d=n%128;n=Math.floor(n/128);if(n)d|=128;enc.push(d)} while(n);
 return Buffer.concat([Buffer.from([type,...enc]),body]);
}
const str=s=>{const b=Buffer.from(s),h=Buffer.alloc(2);h.writeUInt16BE(b.length);return Buffer.concat([h,b])};
net.createServer(socket=>{
 const c={socket,topics:new Set(),buf:Buffer.alloc(0)};clients.add(c);
 socket.on('error',()=>{});socket.on('close',()=>clients.delete(c));
 socket.on('data',chunk=>{
  c.buf=Buffer.concat([c.buf,chunk]);
  if(c.buf.length>1048576){socket.destroy();return;}
  while(c.buf.length>=2) {
   let len=0,mul=1,i=1,d;
   do {if(i>=c.buf.length)return;d=c.buf[i++];len+=(d&127)*mul;mul*=128;
     if(mul>268435456){socket.destroy();return;}
   } while(d&128);
   if(c.buf.length<i+len)return;
   const type=c.buf[0]>>4,body=c.buf.subarray(i,i+len);
   c.buf=c.buf.subarray(i+len);
   try {
    if(type===1)socket.write(Buffer.from([0x20,2,0,0]));
    else if(type===8) {
     let at=2;const granted=[];
     while(at<body.length){const size=body.readUInt16BE(at);at+=2;
      const topic=body.subarray(at,at+size).toString();at+=size;
      at++;c.topics.add(topic);granted.push(0);}
     socket.write(packet(0x90,Buffer.concat([body.subarray(0,2),Buffer.from(granted)])));
    } else if(type===3) {
     const size=body.readUInt16BE(0),topic=body.subarray(2,2+size).toString();
     const wire=packet(0x30,Buffer.concat([str(topic),body.subarray(2+size)]));
     for(const dest of clients)if(dest.topics.has(topic)&&!dest.socket.destroyed)dest.socket.write(wire);
    } else if(type===12)socket.write(Buffer.from([0xd0,0]));
    else if(type===14)socket.end();
   } catch {socket.destroy();return;}
  }
 });
}).listen(18883,'127.0.0.1',()=>console.log('Loopback test broker ready on 18883'));
