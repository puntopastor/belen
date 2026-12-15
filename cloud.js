/* Nube de la fiesta: subida con cola (sin cobertura se reintenta sola), código de acceso y galería.
   Compartido por la cámara (index.html) y la galería (galeria.html). */
(function(){
'use strict';
const CFG=window.APP_CONFIG||{};
const KC='infamia_codigo',KA='infamia_admin';
const mem={};
const ls={
  get(k){try{return localStorage.getItem(k)||''}catch(e){return mem[k]||''}},
  set(k,v){try{localStorage.setItem(k,v)}catch(e){mem[k]=v}},
  del(k){try{localStorage.removeItem(k)}catch(e){delete mem[k]}}
};
const configured=()=>!!(CFG.url&&CFG.key)&&!/PEGA_AQUI/.test(CFG.url+CFG.key);
const BUCKET=CFG.bucket||'fotos';
const H=()=>({apikey:CFG.key,Authorization:'Bearer '+CFG.key});
const isNet=e=>e&&(e.name==='TypeError'||/network|fetch|failed/i.test(e.message||''))&&!e.status;

async function rpc(name,args){
  const r=await fetch(CFG.url+'/rest/v1/rpc/'+name,{method:'POST',headers:{...H(),'Content-Type':'application/json'},body:JSON.stringify(args||{})});
  let j=null;try{j=await r.json()}catch(e){}
  if(!r.ok){const e=new Error((j&&(j.message||j.error))||('http '+r.status));e.status=r.status;throw e}
  return j;
}
const publicUrl=p=>`${CFG.url}/storage/v1/object/public/${BUCKET}/${p}`;
const thumbPath=p=>p.replace(/\.jpg$/,'_t.jpg');

/* ---------- códigos ---------- */
async function verify(code){            // 'ok' | 'bad' | 'net'
  try{return (await rpc('verificar_codigo',{p:code}))===true?'ok':'bad'}
  catch(e){return isNet(e)?'net':'bad'}
}
async function isAdmin(code){try{return (await rpc('es_admin',{p:code}))===true}catch(e){return false}}

/* ---------- cola en IndexedDB (con copia en memoria si no hay IDB) ---------- */
const memQ=new Map();let dbp=null;
function db(){
  if(dbp)return dbp;
  dbp=new Promise((res,rej)=>{
    try{const q=indexedDB.open('infamia',1);
      q.onupgradeneeded=()=>q.result.createObjectStore('cola',{keyPath:'id'});
      q.onsuccess=()=>res(q.result);q.onerror=()=>rej(q.error);q.onblocked=()=>rej(new Error('blocked'));
    }catch(e){rej(e)}
  }).catch(()=>null);
  return dbp;
}
async function qAll(){
  const d=await db();if(!d)return [...memQ.values()].sort((a,b)=>a.ts-b.ts);
  return new Promise(r=>{try{const q=d.transaction('cola').objectStore('cola').getAll();q.onsuccess=()=>r((q.result||[]).sort((a,b)=>a.ts-b.ts));q.onerror=()=>r([])}catch(e){r([])}});
}
async function qPut(it){
  const d=await db();if(!d){memQ.set(it.id,it);return}
  return new Promise(r=>{try{const t=d.transaction('cola','readwrite');t.objectStore('cola').put(it);t.oncomplete=()=>r();t.onerror=()=>{memQ.set(it.id,it);r()}}catch(e){memQ.set(it.id,it);r()}});
}
async function qDel(id){
  memQ.delete(id);const d=await db();if(!d)return;
  return new Promise(r=>{try{const t=d.transaction('cola','readwrite');t.objectStore('cola').delete(id);t.oncomplete=()=>r();t.onerror=()=>r()}catch(e){r()}});
}

/* ---------- estado ---------- */
const listeners=new Set();
const st={pending:new Set(),done:new Set(),needCode:false,error:''};
const emit=()=>listeners.forEach(f=>{try{f(snapshot())}catch(e){}});
const snapshot=()=>({pending:st.pending.size,needCode:st.needCode,error:st.error,
  status:id=>st.done.has(id)?'done':st.pending.has(id)?'pending':'none'});
function onState(f){listeners.add(f);try{f(snapshot())}catch(e){}return()=>listeners.delete(f)}

/* ---------- miniatura ---------- */
async function makeThumb(blob,w=520){
  let bmp=null;
  try{bmp=await createImageBitmap(blob)}catch(e){}
  if(!bmp){
    bmp=await new Promise((res,rej)=>{const i=new Image(),u=URL.createObjectURL(blob);i.onload=()=>{res(i);setTimeout(()=>URL.revokeObjectURL(u),2000)};i.onerror=rej;i.src=u});
  }
  const sw=bmp.width||bmp.naturalWidth,sh=bmp.height||bmp.naturalHeight,k=Math.min(1,w/Math.max(sw,sh));
  const c=document.createElement('canvas');c.width=Math.max(1,Math.round(sw*k));c.height=Math.max(1,Math.round(sh*k));
  c.getContext('2d').drawImage(bmp,0,0,c.width,c.height);
  if(bmp.close)bmp.close();
  return new Promise(r=>c.toBlob(r,'image/jpeg',.78));
}

/* ---------- subida ---------- */
async function putObject(path,blob){
  const r=await fetch(`${CFG.url}/storage/v1/object/${BUCKET}/${path}`,{method:'POST',
    headers:{...H(),'Content-Type':'image/jpeg','cache-control':'max-age=31536000','x-upsert':'false'},body:blob});
  if(r.ok)return;
  let j=null;try{j=await r.json()}catch(e){}
  if(r.status===409||(j&&String(j.statusCode)==='409'))return;       // ya estaba subida: vale
  const e=new Error((j&&(j.message||j.error))||('http '+r.status));e.status=r.status;throw e;
}
let flushing=false,again=false;
async function flush(){
  if(!configured())return;
  if(flushing){again=true;return}
  flushing=true;
  try{
    do{
      again=false;
      const items=await qAll();
      st.pending=new Set(items.map(i=>i.id));emit();
      if(!items.length)break;
      const code=ls.get(KC);
      if(!code){st.needCode=true;emit();break}
      for(const it of items){
        try{
          await putObject(it.path,it.blob);
          if(it.thumb)await putObject(thumbPath(it.path),it.thumb);
          await rpc('registrar_foto',{p_codigo:code,p_path:it.path,p_filtro:it.filtro||''});
          await qDel(it.id);st.pending.delete(it.id);st.done.add(it.id);st.error='';emit();
        }catch(e){
          if(/codigo_incorrecto/.test(e.message||'')){ls.del(KC);st.needCode=true;st.error='codigo';emit();return}
          if(isNet(e)){st.error='red';emit();return}               // sin cobertura: se reintenta luego
          st.error=e.message||'error';emit();                      // error de esa foto: pasa a la siguiente
        }
      }
    }while(again);
  }finally{flushing=false}
}
async function enqueue(blob,filtro){
  const id=Date.now().toString(36)+Math.random().toString(36).slice(2,7);
  const path=`subidas/${id}.jpg`;
  let thumb=null;try{thumb=await makeThumb(blob)}catch(e){}
  await qPut({id,path,blob,thumb,filtro:filtro||'',ts:Date.now()});
  st.pending.add(id);emit();
  flush();
  return id;
}
async function pendingCount(){return (await qAll()).length}

/* ---------- galería ---------- */
async function list(){
  const code=ls.get(KC);
  const rows=await rpc('listar_fotos',{p_codigo:code});
  return (rows||[]).map(r=>({id:r.id,path:r.path,filtro:r.filtro,creada:r.creada}));
}
const hide=(id,flag=true)=>rpc('ocultar_foto',{p_admin:ls.get(KA),p_id:id,p_oculta:flag});

/* ---------- ventana del código ---------- */
function injectCss(){
  if(document.getElementById('cloudCss'))return;
  const s=document.createElement('style');s.id='cloudCss';
  s.textContent=`
  #codeBox{position:fixed;inset:0;z-index:60;display:flex;flex-direction:column;align-items:center;gap:14px;padding:calc(env(safe-area-inset-top) + 22px) 20px calc(env(safe-area-inset-bottom) + 26px);text-align:center;overflow-y:auto;-webkit-overflow-scrolling:touch;
    background:radial-gradient(circle at 20% 15%,rgba(255,43,214,.25),transparent 50%),radial-gradient(circle at 85% 90%,rgba(42,232,244,.2),transparent 50%),rgba(12,12,12,.97);color:#fff;font-family:var(--tw,monospace)}
  #codeBox p{margin:0;max-width:30ch;line-height:1.45;font-size:15px;color:#f4efe2}
  #codeBox input{width:min(300px,86vw);padding:14px;font:inherit;font-size:22px;text-align:center;text-transform:none;border:3px solid #fff;border-radius:6px;background:#0c0c0c;color:var(--y,#ffe733);letter-spacing:.06em}
  #codeBox button{border:0;background:none;padding:0}
  #codeBox .cerr{color:#ff6a62;min-height:1.3em;font-size:14px}
  #codeBox .skip{color:#aaa;text-decoration:underline;font-size:14px;margin-top:4px}
  #codeBox .inner{margin:auto 0;display:flex;flex-direction:column;align-items:center;gap:14px;width:100%}
  #codeBox .inst{width:min(420px,100%);text-align:left;border:3px dashed var(--c,#2ae8f4);border-radius:8px;padding:12px 14px;background:rgba(42,232,244,.07)}
  #codeBox .inst h4{margin:0 0 8px;font:inherit;font-size:16px;color:var(--c,#2ae8f4)}
  #codeBox .itabs{display:flex;gap:8px;margin-bottom:10px}
  #codeBox .itabs button{flex:1;padding:8px 4px;border:2px solid #fff;border-radius:6px;font-size:15px;color:#fff}
  #codeBox .itabs button.on{background:var(--y,#ffe733);border-color:var(--y,#ffe733);color:#0c0c0c}
  #codeBox ol{margin:0;padding:0 0 0 22px;font-size:14px;line-height:1.5;color:#f4efe2}
  #codeBox ol li{margin:0 0 5px}
  #codeBox ol b{color:var(--y,#ffe733)}
  #codeBox .inote{margin-top:8px;font-size:13px;color:#cfc8b6}`;
  document.head.appendChild(s);
}
const INSTALL={
  ios:['Abre esta página en <b>Safari</b> (no vale Chrome ni el navegador de WhatsApp o Instagram).',
       'Toca <b>Compartir</b> (el cuadrado con la flecha hacia arriba), abajo en el centro.',
       'Baja en el menú y toca <b>Añadir a pantalla de inicio</b>. Si no sale, toca «Más».',
       'Toca <b>Añadir</b>, arriba a la derecha.',
       'Abre la app desde su <b>icono</b>. Ahí te pedirá el código y la cámara.'],
  android:['Abre esta página en <b>Chrome</b>.',
       'Toca los <b>tres puntos ⋮</b>, arriba a la derecha.',
       'Toca <b>Instalar aplicación</b> (o «Añadir a la pantalla de inicio»).',
       'Confirma con <b>Instalar</b>.',
       'Abre la app desde su <b>icono</b>. Ahí te pedirá el código y la cámara.']
};
const isStandalone=()=>{try{return navigator.standalone===true||matchMedia('(display-mode: standalone)').matches}catch(e){return false}};
function promptCode(o={}){
  injectCss();
  return new Promise(resolve=>{
    const admin=!!o.admin;
    const box=document.createElement('div');box.id='codeBox';
    const showInst=!admin&&!isStandalone();
    const instHtml=showInst?`<div class="inst"><h4>📲 Primero, instala la app en tu móvil</h4>
        <div class="itabs"><button data-os="ios">🍎 iPhone</button><button data-os="android">🤖 Android</button></div>
        <ol id="instList"></ol>
        <div class="inote">Si ya la tienes instalada, ábrela desde su icono y escribe aquí el código.</div></div>`:'';
    box.innerHTML=`<div class="inner">
      <span class="sw" style="--rot:-2deg"><span class="scrap ${admin?'m':'y'} t1">${admin?'MODO ORGANIZADOR':'CÓDIGO DE LA FIESTA'}</span></span>
      ${instHtml}
      <p>${o.text||(admin?'Escribe el código de organizador para poder quitar fotos.':'Escribe el código que te han dado para subir y ver las fotos.')}</p>
      <input id="codeIn" type="${o.password?'password':'text'}" autocomplete="off" autocapitalize="off" autocorrect="off" spellcheck="false" enterkeyhint="go" aria-label="Código">
      <div class="cerr" id="codeErr"></div>
      <button id="codeOk"><span class="sw" style="--rot:1.5deg"><span class="scrap g t2">Entrar</span></span></button>
      ${o.skippable||o.cancel?`<button class="skip" id="codeSkip">${o.skippable?'Ahora no':'Cancelar'}</button>`:''}</div>`;
    document.body.appendChild(box);
    const inp=box.querySelector('#codeIn'),err=box.querySelector('#codeErr');
    if(showInst){
      let os=/Android/i.test(navigator.userAgent)?'android':'ios';
      const paint=()=>{box.querySelectorAll('.itabs button').forEach(b=>b.classList.toggle('on',b.dataset.os===os));
        box.querySelector('#instList').innerHTML=INSTALL[os].map(s=>`<li>${s}</li>`).join('')};
      box.querySelectorAll('.itabs button').forEach(b=>b.onclick=()=>{os=b.dataset.os;paint()});paint();
    }
    const close=v=>{box.remove();resolve(v)};
    async function go(){
      const c=inp.value.trim();if(!c){err.textContent='Escribe el código.';return}
      err.textContent='Comprobando…';
      let r;
      if(admin){const ok=await isAdmin(c);r=ok?'ok':'bad'}
      else r=await verify(c);
      if(r==='ok'){if(o.keep===false){close(c);return}ls.set(admin?KA:KC,c);if(!admin){st.needCode=false;st.error='';emit();flush()}close(true)}
      else if(r==='net')err.textContent='Sin conexión. Inténtalo con cobertura.';
      else err.textContent='Código incorrecto.';
    }
    box.querySelector('#codeOk').onclick=go;
    inp.addEventListener('keydown',e=>{if(e.key==='Enter')go()});
    const sk=box.querySelector('#codeSkip');if(sk)sk.onclick=()=>close(false);
    if(!showInst)setTimeout(()=>inp.focus(),150);
  });
}

/* ---------- reintentos automáticos ---------- */
window.addEventListener('online',()=>flush());
document.addEventListener('visibilitychange',()=>{if(!document.hidden)flush()});
setInterval(()=>{if(!document.hidden)flush()},20000);

async function epoch(){try{const v=await rpc('epoca_contador');return typeof v==='number'?v:parseInt(v,10)}catch(e){return null}}
async function resetAll(code){try{await rpc('reiniciar_contadores',{p_admin:code});return 'ok'}catch(e){return isNet(e)?'net':'bad'}}
window.Cloud={epoch,resetAll,configured,getCode:()=>ls.get(KC),getAdmin:()=>ls.get(KA),clearAdmin:()=>ls.del(KA),clearCode:()=>ls.del(KC),
  verify,isAdmin,promptCode,enqueue,flush,onState,pendingCount,list,hide,publicUrl,thumbPath};
})();
