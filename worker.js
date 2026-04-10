const CORS = {"Access-Control-Allow-Origin":"*","Access-Control-Allow-Methods":"GET,POST,PATCH,DELETE,OPTIONS","Access-Control-Allow-Headers":"Content-Type,Authorization,apikey,Prefer,Range,Accept"};
function json(data,status=200){return new Response(JSON.stringify(data),{status,headers:{"Content-Type":"application/json",...CORS}});}
function err(msg,status=400){return json({error:msg},status);}
function authOk(req,env){const auth=req.headers.get("Authorization")||"";const token=auth.startsWith("Bearer ")?auth.slice(7):auth;return token===env.API_SECRET;}

const GUMROAD_PRODUCTS = {
  monthly:  "KOG7NkCyNhQXlJflOxhKTw==",
  lifetime: "EmI9PT7jHaxropTH6YWW3w=="
};

export class ChatRoom {
  constructor(state,env){this.state=state;this.env=env;this.sessions=new Set();}
  async fetch(req){
    const url=new URL(req.url);
    if(req.headers.get("Upgrade")==="websocket"){
      const{0:client,1:server}=new WebSocketPair();
      server.accept();
      this.sessions.add(server);
      server.addEventListener("close",()=>this.sessions.delete(server));
      server.addEventListener("error",()=>this.sessions.delete(server));
      return new Response(null,{status:101,webSocket:client});
    }
    if(req.method==="POST"&&url.pathname==="/broadcast"){
      const msg=await req.text();
      for(const s of this.sessions){try{s.send(msg);}catch(e){this.sessions.delete(s);}}
      return new Response("ok");
    }
    return new Response("Not found",{status:404});
  }
}

export default {
  async fetch(req,env,ctx){
    const url=new URL(req.url);
    const path=url.pathname;
    if(req.method==="OPTIONS")return new Response(null,{status:204,headers:CORS});
    if(path==="/ws"){
      const upgrade=req.headers.get("Upgrade");
      if(upgrade&&upgrade.toLowerCase()==="websocket"){
        const id=env.CHAT_ROOM.idFromName("global");
        const room=env.CHAT_ROOM.get(id);
        return room.fetch(req);
      }
      return new Response("Expected WebSocket",{status:426});
    }
    if(path.startsWith("/media/")){
      const key=path.slice(7);
      const obj=await env.MEDIA_BUCKET.get(key);
      if(!obj)return new Response("Not found",{status:404});
      const headers=new Headers(CORS);
      headers.set("Content-Type",obj.httpMetadata?.contentType||"application/octet-stream");
      headers.set("Cache-Control","public, max-age=31536000, immutable");
      return new Response(obj.body,{headers});
    }
    if(path.startsWith("/api/")){if(!authOk(req,env))return err("Unauthorized",401);}
    if(path==="/api/validate-license")return handleValidateLicense(req,env);
    if(path==="/api/users")return handleUsers(req,url,env,ctx);
    if(path==="/api/global_chat")return handleGlobalChat(req,url,env,ctx);
    if(path==="/api/global_pinned")return handleGlobalPinned(req,url,env);
    if(path==="/api/dms")return handleDMs(req,url,env,ctx);
    if(path==="/api/dm_meta")return handleDMMeta(req,url,env);
    if(path==="/api/presence")return handlePresence(req,url,env,ctx);
    if(path==="/api/media/upload")return handleMediaUpload(req,env);
    return err("Not found",404);
  }
};

async function handleValidateLicense(req,env){
  if(req.method!=="POST")return err("Method not allowed",405);
  const{key,uid}=await req.json();
  if(!key||!uid)return err("Missing key or uid");
  const cleanKey=key.trim().toUpperCase();
  for(const[plan,productId]of Object.entries(GUMROAD_PRODUCTS)){
    try{
      const resp=await fetch("https://api.gumroad.com/v2/licenses/verify",{method:"POST",headers:{"Content-Type":"application/x-www-form-urlencoded"},body:`product_id=${encodeURIComponent(productId)}&license_key=${encodeURIComponent(cleanKey)}&increment_uses_count=false`});
      const data=await resp.json();
      if(data.success){
        const existing=await env.DB.prepare("SELECT * FROM license_keys WHERE key=?").bind(cleanKey).first();
        if(existing&&existing.used_by&&existing.used_by!==uid)return json({valid:false,error:"Key already in use by another account"});
        await env.DB.prepare(`INSERT INTO license_keys(key,plan,used_by,activated_at)VALUES(?,?,?,?)ON CONFLICT(key)DO UPDATE SET used_by=excluded.used_by,activated_at=excluded.activated_at`).bind(cleanKey,plan,uid,new Date().toISOString()).run();
        const expiry=plan==="monthly"?Date.now()+30*24*60*60*1000:null;
        await env.DB.prepare("UPDATE users SET license_key=?,license_expiry=?,premium=1 WHERE id=?").bind(cleanKey,expiry,uid).run();
        return json({valid:true,plan,expiry});
      }
    }catch(e){}
  }
  return json({valid:false,error:"Invalid license key"});
}

async function broadcast(env,table,record){
  try{
    const id=env.CHAT_ROOM.idFromName("global");
    const room=env.CHAT_ROOM.get(id);
    await room.fetch(new Request("http://internal/broadcast",{method:"POST",body:JSON.stringify({event:"postgres_changes",payload:{type:"INSERT",table,data:{type:"INSERT",record}}})}));
  }catch(e){}
}

async function handleUsers(req,url,env,ctx){
  const{method}=req;
  const id=url.searchParams.get("id");
  const uid=id?id.replace(/^eq\./,""):null;
  if(method==="GET"){
    if(uid){const row=await env.DB.prepare("SELECT * FROM users WHERE id=?").bind(uid).first();return json(row?[row]:[]);}
    const order=url.searchParams.get("order")||"username.asc";
    const col=order.split(".")[0];const dir=order.includes("desc")?"DESC":"ASC";
    const safeCol=["username","joined_at","id"].includes(col)?col:"username";
    const{results}=await env.DB.prepare(`SELECT * FROM users ORDER BY ${safeCol} ${dir}`).all();
    return json(results||[]);
  }
  if(method==="POST"){
    const body=await req.json();
    if(url.searchParams.get("on_conflict")){
      await env.DB.prepare(`INSERT INTO users(id,username,password_hash,gender,bio,photo_url,joined_at,license_key,license_expiry,premium,muted_until,kicked,banned_until)VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)ON CONFLICT(id)DO UPDATE SET username=excluded.username,password_hash=COALESCE(excluded.password_hash,users.password_hash),gender=excluded.gender,bio=excluded.bio,photo_url=excluded.photo_url,license_key=excluded.license_key,license_expiry=excluded.license_expiry,premium=excluded.premium,muted_until=excluded.muted_until,kicked=excluded.kicked,banned_until=excluded.banned_until`).bind(body.id||null,body.username||null,body.password_hash||null,body.gender||"male",body.bio||"",body.photo_url||"",body.joined_at||new Date().toISOString(),body.license_key||null,body.license_expiry||null,body.premium||0,body.muted_until||null,body.kicked||0,body.banned_until||null).run();
      const row=await env.DB.prepare("SELECT * FROM users WHERE id=?").bind(body.id).first();
      return json(row?[row]:[],201);
    }
    try{
      await env.DB.prepare(`INSERT INTO users(id,username,password_hash,gender,bio,photo_url,joined_at)VALUES(?,?,?,?,?,?,?)`).bind(body.id,body.username,body.password_hash,body.gender||"male",body.bio||"",body.photo_url||"",body.joined_at||new Date().toISOString()).run();
      const row=await env.DB.prepare("SELECT * FROM users WHERE id=?").bind(body.id).first();
      return json(row?[row]:[],201);
    }catch(e){if(e.message&&e.message.includes("UNIQUE"))return err("Username taken",409);return err(e.message,500);}
  }
  if(method==="PATCH"&&uid){
    const body=await req.json();const sets=[],vals=[];
    for(const[k,v]of Object.entries(body)){if(["username","password_hash","gender","bio","photo_url","license_key","license_expiry","premium","muted_until","kicked","banned_until"].includes(k)){sets.push(`${k}=?`);vals.push(v);}}
    if(!sets.length)return json([]);vals.push(uid);
    await env.DB.prepare(`UPDATE users SET ${sets.join(",")} WHERE id=?`).bind(...vals).run();
    const row=await env.DB.prepare("SELECT * FROM users WHERE id=?").bind(uid).first();
    if(body.kicked==1||body.kicked===true||(body.banned_until!==undefined&&body.banned_until!==null)){
      ctx.waitUntil(broadcast(env,"users",{id:uid,kicked:body.kicked??null,banned_until:body.banned_until??null}));
    }
    return json(row?[row]:[]);
  }
  if(method==="DELETE"&&uid){await env.DB.prepare("DELETE FROM users WHERE id=?").bind(uid).run();return json([]);}
  return err("Method not allowed",405);
}

async function handleGlobalChat(req,url,env,ctx){
  const{method}=req;
  if(method==="GET"){
    const order=url.searchParams.get("order")||"timestamp.desc";
    const limit=Math.min(parseInt(url.searchParams.get("limit")||"40"),100);
    const tsGt=(url.searchParams.get("timestamp")||"").replace(/^gt\./,"");
    const dir=order.includes("asc")?"ASC":"DESC";
    let results;
    if(tsGt){({results}=await env.DB.prepare(`SELECT * FROM global_chat WHERE timestamp>? ORDER BY timestamp ASC LIMIT ?`).bind(tsGt,limit).all());}
    else{({results}=await env.DB.prepare(`SELECT * FROM global_chat ORDER BY timestamp ${dir} LIMIT ?`).bind(limit).all());}
    return json(results||[]);
  }
  if(method==="POST"){
    const body=await req.json();const id=crypto.randomUUID();const ts=body.timestamp||new Date().toISOString();
    await env.DB.prepare(`INSERT INTO global_chat(id,uid,username,gender,photo_url,text,type,media_url,pinned,timestamp)VALUES(?,?,?,?,?,?,?,?,?,?)`).bind(id,body.uid,body.username,body.gender||"male",body.photo_url||"",body.text||"",body.type||"text",body.media_url||"",body.pinned||0,ts).run();
    const row=await env.DB.prepare("SELECT * FROM global_chat WHERE id=?").bind(id).first();
    if(row)ctx.waitUntil(broadcast(env,"global_chat",row));
    return json(row?[row]:[],201);
  }
  if(method==="PATCH"){
    const msgId=(url.searchParams.get("id")||"").replace(/^eq\./,"");const body=await req.json();const sets=[],vals=[];
    for(const[k,v]of Object.entries(body)){if(["text","type","media_url","pinned"].includes(k)){sets.push(`${k}=?`);vals.push(v);}}
    if(!sets.length)return json([]);vals.push(msgId);
    await env.DB.prepare(`UPDATE global_chat SET ${sets.join(",")} WHERE id=?`).bind(...vals).run();
    const row=await env.DB.prepare("SELECT * FROM global_chat WHERE id=?").bind(msgId).first();
    return json(row?[row]:[]);
  }
  if(method==="DELETE"){
    return err("Not allowed",403);
  }
  return err("Method not allowed",405);
}

async function handleGlobalPinned(req,url,env){
  const{method}=req;
  if(method==="GET"){const{results}=await env.DB.prepare("SELECT * FROM global_pinned").all();return json(results||[]);}
  if(method==="POST"){
    const body=await req.json();
    await env.DB.prepare(`INSERT INTO global_pinned(id,msg_id,text,username,gender,pinned_at)VALUES('current',?,?,?,?,?)ON CONFLICT(id)DO UPDATE SET msg_id=excluded.msg_id,text=excluded.text,username=excluded.username,gender=excluded.gender,pinned_at=excluded.pinned_at`).bind(body.msg_id||null,body.text||"",body.username||"",body.gender||"male",body.pinned_at||new Date().toISOString()).run();
    const row=await env.DB.prepare("SELECT * FROM global_pinned WHERE id='current'").first();
    return json(row?[row]:[],201);
  }
  if(method==="DELETE"){await env.DB.prepare("DELETE FROM global_pinned WHERE id='current'").run();return json([]);}
  return err("Method not allowed",405);
}

async function handleDMs(req,url,env,ctx){
  const{method}=req;
  if(method==="GET"){
    const limit=Math.min(parseInt(url.searchParams.get("limit")||"500"),500);
    const channel=(url.searchParams.get("channel")||"").replace(/^eq\./,"");
    if(channel){const{results}=await env.DB.prepare("SELECT * FROM dms WHERE channel=? ORDER BY timestamp ASC LIMIT ?").bind(decodeURIComponent(channel),limit).all();return json(results||[]);}
    const{results}=await env.DB.prepare("SELECT * FROM dms ORDER BY timestamp ASC LIMIT ?").bind(limit).all();return json(results||[]);
  }
  if(method==="POST"){
    const body=await req.json();const id=crypto.randomUUID();const ts=body.timestamp||new Date().toISOString();
    await env.DB.prepare(`INSERT INTO dms(id,channel,uid,username,gender,text,type,media_url,photo_url,timestamp)VALUES(?,?,?,?,?,?,?,?,?,?)`).bind(id,body.channel,body.uid,body.username,body.gender||"male",body.text||"",body.type||"text",body.media_url||"",body.photo_url||"",ts).run();
    const row=await env.DB.prepare("SELECT * FROM dms WHERE id=?").bind(id).first();
    if(row)ctx.waitUntil(broadcast(env,"dms",{channel:row.channel,uid:row.uid,username:row.username}));
    return json(row?[row]:[],201);
  }
  if(method==="DELETE"){
    const chF=decodeURIComponent((url.searchParams.get("channel")||"").replace(/^eq\./,""));
    const uidF=(url.searchParams.get("uid")||"").replace(/^eq\./,"");
    if(chF)await env.DB.prepare("DELETE FROM dms WHERE channel=?").bind(chF).run();
    else if(uidF)await env.DB.prepare("DELETE FROM dms WHERE uid=?").bind(uidF).run();
    return json([]);
  }
  return err("Method not allowed",405);
}

async function handleDMMeta(req,url,env){
  const{method}=req;
  if(method==="GET"){
    const channel=(url.searchParams.get("channel")||"").replace(/^eq\./,"");
    if(channel){const row=await env.DB.prepare("SELECT * FROM dm_meta WHERE channel=?").bind(decodeURIComponent(channel)).first();return json(row?[row]:[]);}
    const limit=Math.min(parseInt(url.searchParams.get("limit")||"200"),200);const order=url.searchParams.get("order")||"last_time.desc";const dir=order.includes("asc")?"ASC":"DESC";const{results}=await env.DB.prepare(`SELECT * FROM dm_meta ORDER BY last_time ${dir} LIMIT ?`).bind(limit).all();return json(results||[]);
  }
  if(method==="POST"){
    const body=await req.json();
    await env.DB.prepare(`INSERT INTO dm_meta(channel,last_msg,last_sender,last_time,msg_count,other_username,other_gender)VALUES(?,?,?,?,?,?,?)ON CONFLICT(channel)DO UPDATE SET last_msg=excluded.last_msg,last_sender=excluded.last_sender,last_time=excluded.last_time,msg_count=excluded.msg_count,other_username=excluded.other_username,other_gender=excluded.other_gender`).bind(body.channel,body.last_msg||"",body.last_sender||"",body.last_time||new Date().toISOString(),body.msg_count||0,body.other_username||"",body.other_gender||"male").run();
    const row=await env.DB.prepare("SELECT * FROM dm_meta WHERE channel=?").bind(body.channel).first();
    return json(row?[row]:[],201);
  }
  if(method==="DELETE"){
    const chF=decodeURIComponent((url.searchParams.get("channel")||"").replace(/^eq\./,""));
    if(chF)await env.DB.prepare("DELETE FROM dm_meta WHERE channel=?").bind(chF).run();
    return json([]);
  }
  return err("Method not allowed",405);
}

async function handlePresence(req,url,env,ctx){
  const{method}=req;
  if(method==="GET"){
    const lsF=(url.searchParams.get("last_seen")||"").replace(/^gt\./,"");
    if(lsF){const{results}=await env.DB.prepare("SELECT * FROM presence WHERE last_seen>?").bind(parseInt(lsF)).all();return json(results||[]);}
    const{results}=await env.DB.prepare("SELECT * FROM presence").all();return json(results||[]);
  }
  if(method==="POST"){
    const body=await req.json();
    await env.DB.prepare(`INSERT INTO presence(uid,username,gender,last_seen)VALUES(?,?,?,?)ON CONFLICT(uid)DO UPDATE SET username=excluded.username,gender=excluded.gender,last_seen=excluded.last_seen`).bind(body.uid,body.username,body.gender||"male",body.last_seen||Date.now()).run();
    const row=await env.DB.prepare("SELECT * FROM presence WHERE uid=?").bind(body.uid).first();
    ctx.waitUntil(broadcast(env,"presence",{type:"JOIN",uid:body.uid,username:body.username,gender:body.gender||"male",last_seen:body.last_seen||Date.now()}));
    return json(row?[row]:[],200);
  }
  if(method==="DELETE"){
    const uid=(url.searchParams.get("uid")||"").replace(/^eq\./,"");
    if(uid){
      await env.DB.prepare("DELETE FROM presence WHERE uid=?").bind(uid).run();
      ctx.waitUntil(broadcast(env,"presence",{type:"LEAVE",uid}));
    }
    return json([]);
  }
  return err("Method not allowed",405);
}

async function handleMediaUpload(req,env){
  const formData=await req.formData();const file=formData.get("file");
  if(!file)return err("No file provided");
  const arrBuf=await file.arrayBuffer();
  if(arrBuf.byteLength>5*1024*1024)return err("File too large. Max 5MB.");
  const ext=(file.name||"").split(".").pop()||"bin";
  const key=`media/${crypto.randomUUID()}.${ext}`;
  await env.MEDIA_BUCKET.put(key,arrBuf,{httpMetadata:{contentType:file.type||"application/octet-stream"}});
  const origin=new URL(req.url).origin;
  return json({url:`${origin}/media/${key}`});
}