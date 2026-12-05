const http=require('http'),fs=require('fs'),path=require('path');
const {WebSocketServer}=require('ws');
const PUB=__dirname;const OK=new Set(['/index.html','/tuner.html','/salah.html','/obd.html','/manifest.json','/icon.svg']);
const types={'.html':'text/html; charset=utf-8','.js':'text/javascript','.json':'application/json','.png':'image/png','.svg':'image/svg+xml','.css':'text/css'};
const server=http.createServer((req,res)=>{
  let u=req.url.split('?')[0]; if(u==='/'||u.startsWith('/r/'))u='/index.html';
  if(u==='/health'){res.end('ok');return;}
  if(!OK.has(u)){res.writeHead(404);res.end('not found');return;}
  const f=path.join(PUB,path.normalize(u).replace(/^(\.\.[\/\\])+/,''));
  if(!f.startsWith(PUB)){res.writeHead(403);res.end();return;}
  fs.readFile(f,(e,d)=>{if(e){res.writeHead(404);res.end('not found');return;}
    res.writeHead(200,{'Content-Type':types[path.extname(f)]||'application/octet-stream','Cache-Control':'no-cache'});res.end(d);});
});
const wss=new WebSocketServer({server,maxPayload:8*1024*1024});
const rooms=new Map(); // code -> Set<ws>
const AD='٠١٢٣٤٥٦٧٨٩',PD='۰۱۲۳۴۵۶۷۸۹';
function normRoom(r){let x=String(r||'').normalize('NFKC');x=x.replace(/[٠-٩]/g,c=>AD.indexOf(c)).replace(/[۰-۹]/g,c=>PD.indexOf(c));x=x.toUpperCase().replace(/[^\p{L}\p{N}\-]/gu,'');return x.slice(0,32);}
function members(code){const s=rooms.get(code);return s?[...s].map(w=>({id:w.id,name:w.name})):[];}
function leave(ws){if(ws.room&&rooms.has(ws.room)){const c=ws.room,s=rooms.get(c);s.delete(ws);if(!s.size)rooms.delete(c);else{bcast(c,{t:'talking',id:ws.id,name:ws.name,on:false});bcast(c,{t:'members',list:members(c)});}}ws.room=null;}
function bcast(code,obj,except){const s=rooms.get(code);if(!s)return;const m=JSON.stringify(obj);for(const w of s)if(w!==except&&w.readyState===1)w.send(m);}
let nextId=1;
wss.on('connection',ws=>{
  ws.isAlive=true;ws.on('pong',()=>ws.isAlive=true);ws.id=nextId++%65000+1;
  ws.on('message',(data,isBinary)=>{
    if(!isBinary){let m;try{m=JSON.parse(data.toString());}catch(e){return;}
      if(m.t==='join'){const code=normRoom(m.room);if(!code)return;
        leave(ws);ws.talking=false;
        ws.room=code;ws.name=String(m.name||'Guest').slice(0,20);
        if(!rooms.has(code))rooms.set(code,new Set());rooms.get(code).add(ws);
        console.log('join',code,'size',rooms.get(code).size);ws.send(JSON.stringify({t:'joined',room:code,id:ws.id,count:rooms.get(code).size}));
        bcast(code,{t:'members',list:members(code)});}
      else if(m.t==='talking'&&ws.room){ws.talking=!!m.on;bcast(ws.room,{t:'talking',id:ws.id,name:ws.name,on:!!m.on},ws);}
    }else if(ws.room&&ws.talking&&data.length>0&&data.length<65536){
      const s=rooms.get(ws.room);const out=Buffer.allocUnsafe(2+data.length);out.writeUInt16BE(ws.id,0);data.copy(out,2);
      for(const w of s)if(w!==ws&&w.readyState===1)w.send(out,{binary:true});
    }
  });
  ws.on('close',()=>leave(ws));
});
setInterval(()=>{for(const w of wss.clients){if(!w.isAlive){w.terminate();continue;}w.isAlive=false;w.ping();}},25000);
server.listen(process.env.PORT||3000,()=>console.log('up'));
