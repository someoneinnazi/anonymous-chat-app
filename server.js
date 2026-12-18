const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');
const app = express();
app.disable('x-powered-by');
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' }, perMessageDeflate: false, maxHttpBufferSize: 4e6 });
const PORT = process.env.PORT || 3000;
app.use(express.static(path.join(__dirname, 'public'), { maxAge: '1h', etag: true, setHeaders: (res, filePath) => { if (filePath.endsWith('.html')) res.setHeader('Cache-Control', 'no-cache'); } }));
app.get('/health', (req, res) => res.json({ ok: true, online: io.engine.clientsCount }));
const MAX_LEN = 500;
const RATE = { max: 8, windowMs: 5000 };
function clean(text){return String(text||'').slice(0,MAX_LEN).trim();}
function audioOf(d){return d&&typeof d.audio==='string'&&d.audio.length>100&&d.audio.length<3000000?d.audio:null;}function nick(){return 'Alien-'+Math.floor(1000+Math.random()*9000);}
const users=new Map();let waitingQueue=[];
function onlineCount(){io.emit('online',io.engine.clientsCount);}
function removeFromQueue(id){waitingQueue=waitingQueue.filter(x=>x!==id);}
function tryMatch(socket){const me=users.get(socket.id);if(!me||me.partner)return;const idx=waitingQueue.findIndex(id=>{if(id===socket.id)return false;const o=users.get(id);return o&&!o.partner&&!me.blocked.has(id)&&!o.blocked.has(socket.id);});if(idx===-1){if(!waitingQueue.includes(socket.id))waitingQueue.push(socket.id);socket.emit('waiting');return;}const pid=waitingQueue.splice(idx,1)[0];removeFromQueue(socket.id);const p=users.get(pid);me.partner=pid;p.partner=socket.id;socket.emit('matched',{partnerNick:p.nick});io.to(pid).emit('matched',{partnerNick:me.nick});}
function endPair(socket,reason){const me=users.get(socket.id);if(!me)return;removeFromQueue(socket.id);if(me.partner){const p=users.get(me.partner);if(p){p.partner=null;io.to(me.partner).emit('partner-left',{reason:reason||'left'});}me.partner=null;}}
io.on('connection',(socket)=>{const me={nick:nick(),partner:null,blocked:new Set(),times:[]};users.set(socket.id,me);socket.emit('welcome',{nick:me.nick});onlineCount();socket.broadcast.emit('system',{text:me.nick+' joined'});
function rateOk(){const now=Date.now();me.times=me.times.filter(t=>now-t<RATE.windowMs);if(me.times.length>=RATE.max)return false;me.times.push(now);return true;}
socket.on('public-msg',(d)=>{const text=clean(d&&d.text)||(audioOf(d)?'🎙 Voice message':'');if(!text||!rateOk())return socket.emit('rate-limited');io.emit('public-msg',{nick:me.nick,text,time:Date.now(),id:d&&d.id,replyTo:d&&d.replyTo?{nick:String(d.replyTo.nick||'Alien').slice(0,30),text:clean(d.replyTo.text)}:null,audio:audioOf(d),dur:Math.min(65,Number(d&&d.dur)||0)});});
socket.on('public-typing',()=>socket.broadcast.emit('public-typing',{nick:me.nick}));
socket.on('find-stranger',()=>{endPair(socket,'next');tryMatch(socket);});
socket.on('cancel-find',()=>{removeFromQueue(socket.id);socket.emit('search-cancelled');});socket.on('next',()=>{endPair(socket,'next');tryMatch(socket);});
socket.on('reaction',(d)=>{const allowed=['❤️','😂','😮','😢','😡','👍',''];if(!d||!d.id||!allowed.includes(d.emoji))return;const payload={id:String(d.id).slice(0,60),emoji:d.emoji,scope:d.scope==='private'?'private':'public',nick:me.nick};if(payload.scope==='private'){if(me.partner)io.to(me.partner).emit('reaction',payload);socket.emit('reaction',payload);}else io.emit('reaction',payload);});socket.on('stop',()=>endPair(socket,'left'));
socket.on('private-msg',(d)=>{const text=clean(d&&d.text)||(audioOf(d)?'🎙 Voice message':'');if(!text||!me.partner)return;if(!rateOk())return socket.emit('rate-limited');io.to(me.partner).emit('private-msg',{nick:me.nick,text,time:Date.now(),id:d&&d.id,replyTo:d&&d.replyTo?{nick:String(d.replyTo.nick||'Alien').slice(0,30),text:clean(d.replyTo.text)}:null,audio:audioOf(d),dur:Math.min(65,Number(d&&d.dur)||0)});socket.emit('private-msg',{nick:me.nick,text,time:Date.now(),self:true,id:d&&d.id,replyTo:d&&d.replyTo?{nick:String(d.replyTo.nick||'Alien').slice(0,30),text:clean(d.replyTo.text)}:null,audio:audioOf(d),dur:Math.min(65,Number(d&&d.dur)||0)});});
socket.on('private-typing',()=>{if(me.partner)io.to(me.partner).emit('private-typing',{nick:me.nick});});socket.on('seen',(d)=>{if(me.partner)io.to(me.partner).emit('seen',{id:d&&d.id});});
socket.on('report-block',()=>{if(me.partner)me.blocked.add(me.partner);endPair(socket,'blocked');tryMatch(socket);});
socket.on('disconnect',()=>{endPair(socket,'left');users.delete(socket.id);onlineCount();});});
server.listen(PORT,()=>console.log('Koi Tmi anonymous chat running on '+PORT));
