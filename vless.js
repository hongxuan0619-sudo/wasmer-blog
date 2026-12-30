const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto'),net=require('net');
const PORT=process.env.PORT||3000,UUID=(process.env.UUID||'').replace(/-/g,'').toLowerCase(),WS_PATH=process.env.WS_PATH||'/vless-ws';
const index=path.join(__dirname,'index.html');
const server=http.createServer((req,res)=>{const u=new URL(req.url,'http://x');if(u.pathname==='/'||u.pathname==='/index.html'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});fs.createReadStream(index).pipe(res);}else{res.writeHead(404,{'Content-Type':'text/plain'});res.end('Not found');}});
function frame(op,data){let h;if(data.length<126){h=Buffer.alloc(2);h[1]=data.length;}else if(data.length<65536){h=Buffer.alloc(4);h[1]=126;h.writeUInt16BE(data.length,2);}else{h=Buffer.alloc(10);h[1]=127;h.writeBigUInt64BE(BigInt(data.length),2);}h[0]=0x80|op;return Buffer.concat([h,data]);}
server.on('upgrade',(req,socket)=>{const u=new URL(req.url,'http://x');const key=req.headers['sec-websocket-key'];if(u.pathname!==WS_PATH||!key||!/^[0-9a-f]{32}$/.test(UUID)){socket.destroy();return;}
const accept=crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+accept+'\r\n\r\n');
let buf=Buffer.alloc(0),frag=[],fragOp=0,remote=null,ready=false,closed=false;const queue=[];
const close=()=>{if(closed)return;closed=true;try{socket.destroy();}catch(e){}if(remote)remote.destroy();};
function handle(msg){if(ready){if(remote&&!remote.destroyed)remote.write(msg);else queue.push(msg);return;}
try{if(msg.length<22||msg[0]!==0)throw 0;if(msg.subarray(1,17).toString('hex')!==UUID)throw 0;let o=17;const addon=msg[o++];o+=addon;const cmd=msg[o++];if(cmd!==1)throw 0;const port=msg.readUInt16BE(o);o+=2;const type=msg[o++];let host='';
if(type===1){host=[...msg.subarray(o,o+4)].join('.');o+=4;}else if(type===2){const l=msg[o++];host=msg.subarray(o,o+l).toString();o+=l;}else if(type===3){const p=[];for(let i=0;i<16;i+=2)p.push(msg.readUInt16BE(o+i).toString(16));host=p.join(':');o+=16;}else throw 0;
const payload=msg.subarray(o);ready=true;remote=net.connect(port,host,()=>{if(closed)return;sockSend(Buffer.from([0,0]));if(payload.length)remote.write(payload);while(queue.length)remote.write(queue.shift());});
remote.on('data',d=>sockSend(d));remote.on('error',close);remote.on('close',close);}catch(e){close();}}
function sockSend(d){if(!closed&&socket.writable)socket.write(frame(2,d));}
socket.on('data',chunk=>{buf=Buffer.concat([buf,chunk]);while(true){if(buf.length<2)return;const fin=!!(buf[0]&0x80),op=buf[0]&15;let len=buf[1]&127;const masked=!!(buf[1]&128);let o=2;if(len===126){if(buf.length<4)return;len=buf.readUInt16BE(2);o=4;}else if(len===127){if(buf.length<10)return;len=Number(buf.readBigUInt64BE(2));o=10;}let mask=null;if(masked){if(buf.length<o+4)return;mask=buf.subarray(o,o+4);o+=4;}if(buf.length<o+len)return;let data=Buffer.from(buf.subarray(o,o+len));buf=buf.subarray(o+len);if(mask)for(let i=0;i<data.length;i++)data[i]^=mask[i%4];
if(op===8){close();return;}if(op===9){if(socket.writable)socket.write(frame(10,data));continue;}if(op===10)continue;
if(op!==0){fragOp=op;frag=[data];}else frag.push(data);if(fin){const msg=Buffer.concat(frag);frag=[];if(fragOp===1||fragOp===2)handle(msg);}}});
socket.on('error',close);socket.on('close',close);});
server.listen(PORT,()=>console.log('blog root + vless ws listening on '+PORT));
