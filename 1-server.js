const http=require('http'),fs=require('fs'),path=require('path');
const {WebSocketServer}=require('ws');
const PUB=__dirname;const OK=new Set(['/index.html','/manifest.json','/icon.svg']);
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
function members(code){const s=rooms.get(code);return s?[...s].map(w=>w.name):[];}
function bcast(code,obj,except){const s=rooms.get(code);if(!s)return;const m=JSON.stringify(obj);for(const w of s)if(w!==except&&w.readyState===1)w.send(m);}
wss.on('connection',ws=>{
  ws.isAlive=true;ws.on('pong',()=>ws.isAlive=true);
  ws.on('message',(data,isBinary)=>{
    if(!isBinary){let m;try{m=JSON.parse(data.toString());}catch(e){return;}
      if(m.t==='join'){const code=String(m.room||'').toUpperCase().replace(/[^A-Z0-9]/g,'').slice(0,8);if(!code)return;
        ws.room=code;ws.name=String(m.name||'Guest').slice(0,20);
        if(!rooms.has(code))rooms.set(code,new Set());rooms.get(code).add(ws);
        ws.send(JSON.stringify({t:'joined',room:code}));
        bcast(code,{t:'members',list:members(code)});}
      else if(m.t==='talking'&&ws.room){bcast(ws.room,{t:'talking',name:ws.name,on:!!m.on},ws);}
      else if(m.t==='meta'&&ws.room){ws.pending={mime:String(m.mime||'').slice(0,60),dur:+m.dur||0};}
    }else if(ws.room&&ws.pending){
      const meta=ws.pending;ws.pending=null;
      const s=rooms.get(ws.room);const head=JSON.stringify({t:'voice',name:ws.name,mime:meta.mime,dur:meta.dur,ts:Date.now()});
      const hb=Buffer.from(head);const len=Buffer.alloc(4);len.writeUInt32BE(hb.length);
      const out=Buffer.concat([len,hb,data]);
      for(const w of s)if(w!==ws&&w.readyState===1)w.send(out,{binary:true});
      ws.send(JSON.stringify({t:'sent',dur:meta.dur}));
    }
  });
  ws.on('close',()=>{if(ws.room&&rooms.has(ws.room)){const s=rooms.get(ws.room);s.delete(ws);if(!s.size)rooms.delete(ws.room);else bcast(ws.room,{t:'members',list:members(ws.room)});}});
});
setInterval(()=>{for(const w of wss.clients){if(!w.isAlive){w.terminate();continue;}w.isAlive=false;w.ping();}},25000);
server.listen(process.env.PORT||3000,()=>console.log('up'));
