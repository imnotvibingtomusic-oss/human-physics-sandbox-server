const {WebSocketServer}=require('ws'),crypto=require('crypto');
const wss=new WebSocketServer({port:process.env.PORT||8080,maxPayload:1024});
const rooms=new Map(),MAX=8,GRACE=+process.env.GRACE||30000;
const send=(w,m)=>w&&w.readyState===1&&w.send(JSON.stringify(m));
const cast=(r,m)=>r.p.forEach(p=>send(p.ws,m));
const list=r=>cast(r,{t:'list',players:[...r.p.values()].map(p=>({id:p.id,name:p.name,on:!!p.ws}))});
function make(pub){let c;do c=crypto.randomBytes(3).toString('hex').toUpperCase();while(rooms.has(c));const r={code:c,pub,p:new Map()};rooms.set(c,r);return r;}
function drop(r,p){clearTimeout(p.timer);r.p.delete(p.token);r.p.size?list(r):rooms.delete(r.code);}
wss.on('connection',ws=>{let r,p,n=0;ws.alive=true;
 const rate=setInterval(()=>n=0,1000);
 ws.on('pong',()=>ws.alive=true);
 ws.on('error',()=>{});
 ws.on('message',d=>{if(++n>40)return;let m;try{m=JSON.parse(d)}catch{return}if(!m)return;
  if(m.t==='join'&&!p){
   if(m.mode==='create')r=make(false);
   else if(m.mode==='quick')r=[...rooms.values()].find(x=>x.pub&&x.p.size<MAX)||make(true);
   else r=rooms.get(String(m.code).toUpperCase());
   if(!r)return send(ws,{t:'error',msg:'Room not found'});
   p=r.p.get(m.token);
   if(p){clearTimeout(p.timer);const old=p.ws;p.ws=ws;if(old)old.close(4000);}
   else{if(r.p.size>=MAX)return send(ws,{t:'error',msg:'Room is full'});
    p={id:crypto.randomUUID(),token:crypto.randomUUID(),name:String(m.name||'Player').slice(0,16),ws,s:null};r.p.set(p.token,p);}
   send(ws,{t:'joined',code:r.code,id:p.id,token:p.token});list(r);
  }else if(p&&p.ws===ws&&m.t==='state'){
   if(Array.isArray(m.s)&&m.s.length===4&&m.s.every(v=>Number.isFinite(v)&&Math.abs(v)<1000))p.s=m.s;
  }else if(p&&p.ws===ws&&m.t==='leave'){drop(r,p);p=null;}
 });
 ws.on('close',()=>{clearInterval(rate);if(p&&p.ws===ws){p.ws=null;const R=r,P=p;P.timer=setTimeout(()=>drop(R,P),GRACE);list(R);}});
});
setInterval(()=>rooms.forEach(r=>cast(r,{t:'snap',s:[...r.p.values()].filter(p=>p.ws&&p.s).map(p=>[p.id,...p.s])})),66);
setInterval(()=>wss.clients.forEach(w=>{if(!w.alive)return w.terminate();w.alive=false;w.ping();}),15000);
