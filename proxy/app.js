const http = require('http');
const fs = require('fs');
const WebSocket = require('ws');

const LISTEN_PORT = parseInt(process.env.LISTEN_PORT || '9003', 10);
const CONFIG_FILE = process.env.CONFIG_FILE || '/config/upstreams.json';
function loadUpstreams() {
  if (process.env.UPSTREAMS) return JSON.parse(process.env.UPSTREAMS);
  if (fs.existsSync(CONFIG_FILE)) return JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8'));
  throw new Error(`No upstream config found. Mount config/upstreams.json or set UPSTREAMS. See config/upstreams.sample.json.`);
}
const UPSTREAMS = loadUpstreams();
const LOG_FRAMES = (process.env.LOG_FRAMES || 'false') === 'true';
function sanitizeUrl(url) {
  try {
    const u = new URL(url);
    if (u.search) u.search = '?***';
    if (u.username || u.password) { u.username = '***'; u.password = '***'; }
    return u.toString();
  } catch { return String(url || '').replace(/([?&]auth=)[^&]+/i, '$1***'); }
}
function sanitizeUpstreams(items) {
  return items.map(({basicAuth,bearerToken,authorization,headers,...rest}) => ({...rest, url: sanitizeUrl(rest.url)}));
}
function upstreamOptions(cfg) {
  const headers = Object.assign({}, cfg.headers || {});
  if (cfg.basicAuth && cfg.basicAuth.username !== undefined) {
    const user = String(cfg.basicAuth.username);
    const pass = String(cfg.basicAuth.password || '');
    headers.Authorization = 'Basic ' + Buffer.from(user + ':' + pass).toString('base64');
  }
  if (cfg.bearerToken) headers.Authorization = 'Bearer ' + cfg.bearerToken;
  if (cfg.authorization) headers.Authorization = cfg.authorization;
  const opts = { handshakeTimeout: cfg.handshakeTimeout || 10000 };
  if (Object.keys(headers).length) opts.headers = headers;
  if (cfg.rejectUnauthorized === false) opts.rejectUnauthorized = false;
  return opts;
}
function now(){return new Date().toISOString();}
function log(...args){console.log(now(),...args);}
function safeJson(x){try{return JSON.parse(x.toString());}catch{return null;}}
function uid(prefix){return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2,10)}`;}
function isCall(m){return Array.isArray(m)&&m[0]===2;}
function isResult(m){return Array.isArray(m)&&(m[0]===3||m[0]===4);}
function actionOf(m){return isCall(m)?m[2]:'';}
class Session{
 constructor(cpWs,req){this.cpWs=cpWs;this.path=(req.url||'/').split('?')[0];const parts=this.path.split('/').filter(Boolean).map(decodeURIComponent);this.cpid=parts[0]||'unknown';this.upstreamPath=this.cpid==='unknown'?this.path:`/${encodeURIComponent(this.cpid)}/${encodeURIComponent(parts[1]||this.cpid)}`;this.upstreams=new Map();this.pendingCpCalls=new Map();this.pendingCsCalls=new Map();this.closed=false;log(`[${this.cpid}] charger connected from ${req.socket.remoteAddress}, protocol=${cpWs.protocol||'-'} path=${this.path}`);this.connectUpstreams();cpWs.on('message',(d)=>this.fromCharger(d));cpWs.on('close',(c,r)=>this.close(`charger closed ${c} ${r}`));cpWs.on('error',(e)=>log(`[${this.cpid}] charger error`,e.message));}
 connectUpstreams(){for(const cfg of UPSTREAMS){const url=cfg.url.replaceAll('{cpid}', encodeURIComponent(this.cpid)).replaceAll('{path}', this.upstreamPath);const protocols=this.cpWs.protocol?[this.cpWs.protocol]:['ocpp1.6'];const ws=new WebSocket(url,protocols,upstreamOptions(cfg));const state={cfg,ws,open:false};this.upstreams.set(cfg.name,state);ws.on('open',()=>{state.open=true;log(`[${this.cpid}] upstream ${cfg.name} connected ${sanitizeUrl(url)}, protocol=${ws.protocol||'-'}`);});ws.on('message',(d)=>this.fromUpstream(cfg.name,d));ws.on('close',(c,r)=>{state.open=false;log(`[${this.cpid}] upstream ${cfg.name} closed ${c} ${r}`);});ws.on('error',(e)=>log(`[${this.cpid}] upstream ${cfg.name} error`,e.message));}}
 send(ws,msg,label){if(!ws||ws.readyState!==WebSocket.OPEN)return false;const raw=JSON.stringify(msg);if(LOG_FRAMES)log(`[${this.cpid}] -> ${label}`,raw.slice(0,1000));ws.send(raw);return true;}
 fromCharger(data){const msg=safeJson(data);if(!msg)return log(`[${this.cpid}] invalid JSON from charger`);if(LOG_FRAMES)log(`[${this.cpid}] <- charger`,data.toString().slice(0,1000));if(isCall(msg)){const originalUid=msg[1], action=msg[2];let primarySent=false;for(const [name,state] of this.upstreams){if(!state.open)continue;const newUid=uid(`cp-${name}`);this.pendingCpCalls.set(newUid,{originalUid,upstreamName:name,primary:!!state.cfg.primary,action});const ok=this.send(state.ws,[2,newUid,msg[2],msg[3]||{}],`upstream ${name}`);if(ok&&state.cfg.primary)primarySent=true;}if(!primarySent){log(`[${this.cpid}] no primary upstream available for charger CALL ${action}; fallback Accepted`);const fallback=action==='BootNotification'?{status:'Accepted',currentTime:new Date().toISOString(),interval:60}:{};this.send(this.cpWs,[3,originalUid,fallback],'charger');}return;}if(isResult(msg)){const chargerUid=msg[1];const pending=this.pendingCsCalls.get(chargerUid);if(!pending)return log(`[${this.cpid}] unmatched charger result ${chargerUid}`);this.pendingCsCalls.delete(chargerUid);const state=this.upstreams.get(pending.upstreamName);if(state&&state.open){const reply=[...msg];reply[1]=pending.upstreamUid;this.send(state.ws,reply,`upstream ${pending.upstreamName}`);}return;}}
 fromUpstream(name,data){const msg=safeJson(data);if(!msg)return log(`[${this.cpid}] invalid JSON from upstream ${name}`);if(LOG_FRAMES)log(`[${this.cpid}] <- upstream ${name}`,data.toString().slice(0,1000));const state=this.upstreams.get(name);if(isResult(msg)){const upstreamUid=msg[1];const pending=this.pendingCpCalls.get(upstreamUid);if(!pending)return log(`[${this.cpid}] unmatched upstream result ${name} ${upstreamUid}`);this.pendingCpCalls.delete(upstreamUid);if(pending.primary&&this.cpWs.readyState===WebSocket.OPEN){const reply=[...msg];reply[1]=pending.originalUid;this.send(this.cpWs,reply,'charger');}return;}if(isCall(msg)){if(state&&state.cfg.allowCommands===false){log(`[${this.cpid}] blocking command from ${name}: ${actionOf(msg)}`);this.send(state.ws,[4,msg[1],'NotSupported','Commands disabled by proxy policy',{}],`upstream ${name}`);return;}const upstreamUid=msg[1];const chargerUid=uid(`cs-${name}`);this.pendingCsCalls.set(chargerUid,{upstreamName:name,upstreamUid});this.send(this.cpWs,[2,chargerUid,msg[2],msg[3]||{}],'charger');return;}}
 close(reason){if(this.closed)return;this.closed=true;log(`[${this.cpid}] closing session: ${reason}`);for(const state of this.upstreams.values()){try{state.ws.close();}catch{}}}}
const server=http.createServer((req,res)=>{if(req.url==='/health'){res.writeHead(200);res.end('ok\n');return;}res.writeHead(404);res.end('not found\n');});
const wss=new WebSocket.Server({server,handleProtocols:(protocols)=>{if(protocols.has&&protocols.has('ocpp1.6'))return 'ocpp1.6';if(protocols.has&&protocols.has('ocpp2.0.1'))return 'ocpp2.0.1';if(Array.isArray(protocols))return protocols.includes('ocpp1.6')?'ocpp1.6':protocols[0];return false;}});
wss.on('connection',(ws,req)=>new Session(ws,req));
server.listen(LISTEN_PORT,'0.0.0.0',()=>log(`ocpp-proxy listening on ${LISTEN_PORT}; upstreams=${JSON.stringify(sanitizeUpstreams(UPSTREAMS))}`));
