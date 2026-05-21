const http = require('http');
const fs = require('fs');
const WebSocket = require('ws');

const LISTEN_PORT = parseInt(process.env.LISTEN_PORT || '9003', 10);
const CONFIG_FILE = process.env.CONFIG_FILE || '/config/upstreams.json';

function readConfig() {
  if (process.env.UPSTREAMS) return { upstreams: JSON.parse(process.env.UPSTREAMS) };
  if (fs.existsSync(CONFIG_FILE)) {
    const cfg = JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8'));
    return Array.isArray(cfg) ? { upstreams: cfg } : cfg;
  }
  throw new Error('No upstream config found. Mount config/upstreams.json or set UPSTREAMS. See config/upstreams.sample.json.');
}

const CONFIG = readConfig();
const UPSTREAMS = CONFIG.upstreams || [];
function boolSetting(envName, legacyEnvName, configValue, defaultValue=false) {
  if (process.env[envName] !== undefined) return String(process.env[envName]).toLowerCase() === 'true';
  if (configValue !== undefined) return String(configValue).toLowerCase() === 'true';
  if (process.env[legacyEnvName] !== undefined) return String(process.env[legacyEnvName]).toLowerCase() === 'true';
  return defaultValue;
}
const LOG_FRAMES = boolSetting('LOG_MESSAGES', 'LOG_FRAMES', CONFIG.logMessages, false);
const LOG_TIMEZONE = process.env.LOG_TIMEZONE || CONFIG.logTimezone || CONFIG.timezone || 'GMT';
const DEFAULT_RECONNECT = Object.assign({ initialDelayMs: 1000, maxDelayMs: 60000, factor: 2, jitter: 0.2 }, CONFIG.reconnect || {});
const PENDING_TIMEOUT_MS = parseInt(process.env.PENDING_TIMEOUT_MS || CONFIG.pendingTimeoutMs || '120000', 10);
const PING_INTERVAL_MS = parseInt(process.env.PING_INTERVAL_MS || CONFIG.pingIntervalMs || '30000', 10);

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
function pad(n, len=2) { return String(n).padStart(len, '0'); }
function now() {
  const d = new Date();
  let parts;
  try {
    parts = Object.fromEntries(new Intl.DateTimeFormat('en-CA', {
      timeZone: LOG_TIMEZONE,
      year: 'numeric', month: '2-digit', day: '2-digit',
      hour: '2-digit', minute: '2-digit', second: '2-digit',
      hour12: false, timeZoneName: 'short'
    }).formatToParts(d).filter(p => p.type !== 'literal').map(p => [p.type, p.value]));
  } catch (e) {
    parts = Object.fromEntries(new Intl.DateTimeFormat('en-CA', {
      timeZone: 'GMT',
      year: 'numeric', month: '2-digit', day: '2-digit',
      hour: '2-digit', minute: '2-digit', second: '2-digit',
      hour12: false, timeZoneName: 'short'
    }).formatToParts(d).filter(p => p.type !== 'literal').map(p => [p.type, p.value]));
  }
  return `${parts.year}-${parts.month}-${parts.day}T${parts.hour}:${parts.minute}:${parts.second}.${pad(d.getMilliseconds(),3)} ${parts.timeZoneName || LOG_TIMEZONE}`;
}
function log(...args) { console.log(now(), ...args); }
function safeJson(x){try{return JSON.parse(x.toString());}catch{return null;}}
function uid(prefix){return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2,10)}`;}
function isCall(m){return Array.isArray(m)&&m[0]===2;}
function isResult(m){return Array.isArray(m)&&(m[0]===3||m[0]===4);}
function actionOf(m){return isCall(m)?m[2]:'';}
function reconnectPolicy(cfg) { return Object.assign({}, DEFAULT_RECONNECT, cfg.reconnect || {}); }
function reconnectDelay(policy, attempts) {
  const base = Math.min(policy.maxDelayMs, Math.round(policy.initialDelayMs * Math.pow(policy.factor, Math.max(0, attempts - 1))));
  const jitter = Math.round(base * (policy.jitter || 0) * Math.random());
  return base + jitter;
}
function fallbackResult(action) {
  if (action === 'BootNotification') return {status:'Accepted', currentTime:new Date().toISOString(), interval:60};
  return {};
}
function attachHeartbeat(ws, label, logFn) {
  if (!PING_INTERVAL_MS || PING_INTERVAL_MS <= 0) return;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  const timer = setInterval(() => {
    if (ws.readyState !== WebSocket.OPEN) return;
    if (ws.isAlive === false) {
      logFn(`${label} ping timeout; terminating socket`);
      try { ws.terminate(); } catch {}
      return;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) { logFn(`${label} ping failed: ${e.message}`); }
  }, PING_INTERVAL_MS);
  ws.on('close', () => clearInterval(timer));
}

class Session{
 constructor(cpWs,req){
  this.cpWs=cpWs;this.path=(req.url||'/').split('?')[0];
  const parts=this.path.split('/').filter(Boolean).map(decodeURIComponent);
  this.cpid=parts[0]||'unknown';
  this.upstreamPath=this.cpid==='unknown'?this.path:`/${encodeURIComponent(this.cpid)}/${encodeURIComponent(parts[1]||this.cpid)}`;
  this.upstreams=new Map();this.pendingCpCalls=new Map();this.pendingCsCalls=new Map();this.closed=false;
  log(`[${this.cpid}] charger connected from ${req.socket.remoteAddress}, protocol=${cpWs.protocol||'-'} path=${this.path}`);
  attachHeartbeat(cpWs, `[${this.cpid}] charger`, (m)=>log(m));
  this.connectUpstreams();
  cpWs.on('message',(d)=>this.fromCharger(d));
  cpWs.on('close',(c,r)=>this.close(`charger closed ${c} ${r}`));
  cpWs.on('error',(e)=>log(`[${this.cpid}] charger error`,e.message));
 }
 connectUpstreams(){for(const cfg of UPSTREAMS)this.connectUpstream(cfg);}
 connectUpstream(cfg){
  let state=this.upstreams.get(cfg.name);
  if(!state){state={cfg,ws:null,open:false,attempts:0,timer:null,url:null};this.upstreams.set(cfg.name,state);}
  if(this.closed)return;
  if(state.timer){clearTimeout(state.timer);state.timer=null;}
  state.url=cfg.url.replaceAll('{cpid}', encodeURIComponent(this.cpid)).replaceAll('{path}', this.upstreamPath);
  const protocols=this.cpWs.protocol?[this.cpWs.protocol]:['ocpp1.6'];
  log(`[${this.cpid}] upstream ${cfg.name} connecting ${sanitizeUrl(state.url)}`);
  const ws=new WebSocket(state.url,protocols,upstreamOptions(cfg));
  state.ws=ws;state.open=false;
  attachHeartbeat(ws, `[${this.cpid}] upstream ${cfg.name}`, (m)=>log(m));
  ws.on('open',()=>{
    if (state.ws !== ws) return log(`[${this.cpid}] upstream ${cfg.name} stale open ignored`);
    state.open=true;state.attempts=0;
    log(`[${this.cpid}] upstream ${cfg.name} connected ${sanitizeUrl(state.url)}, protocol=${ws.protocol||'-'}`);
  });
  ws.on('message',(d)=>{ if (state.ws === ws) this.fromUpstream(cfg.name,d); else log(`[${this.cpid}] upstream ${cfg.name} stale message ignored`); });
  ws.on('close',(c,r)=>{
    if (state.ws !== ws) return log(`[${this.cpid}] upstream ${cfg.name} stale close ignored ${c} ${r}`);
    state.open=false;
    log(`[${this.cpid}] upstream ${cfg.name} closed ${c} ${r}`);
    this.failPendingForUpstream(cfg.name, `upstream closed ${c}`);
    this.scheduleReconnect(state, c, r);
  });
  ws.on('error',(e)=>{ if (state.ws === ws) log(`[${this.cpid}] upstream ${cfg.name} error`,e.message); else log(`[${this.cpid}] upstream ${cfg.name} stale error ignored`, e.message); });
 }
 scheduleReconnect(state, code, reason){
  if(this.closed || state.cfg.reconnect === false)return;
  state.attempts += 1;
  const policy = reconnectPolicy(state.cfg);
  const delay = reconnectDelay(policy, state.attempts);
  log(`[${this.cpid}] upstream ${state.cfg.name} reconnect scheduled in ${delay}ms (attempt ${state.attempts}, previous close ${code}${reason ? ' '+reason : ''})`);
  state.timer=setTimeout(()=>this.connectUpstream(state.cfg), delay);
 }
 setPendingCp(uid, data){
  data.createdAt = Date.now();
  data.timer = setTimeout(() => {
    const pending = this.pendingCpCalls.get(uid);
    if (!pending) return;
    this.pendingCpCalls.delete(uid);
    log(`[${this.cpid}] charger CALL ${pending.action} via ${pending.upstreamName} timed out after ${PENDING_TIMEOUT_MS}ms`);
    if (pending.primary && this.cpWs.readyState === WebSocket.OPEN) {
      this.send(this.cpWs, [3, pending.originalUid, fallbackResult(pending.action)], 'charger timeout fallback');
    }
  }, PENDING_TIMEOUT_MS);
  this.pendingCpCalls.set(uid, data);
 }
 setPendingCs(uid, data){
  data.createdAt = Date.now();
  data.timer = setTimeout(() => {
    const pending = this.pendingCsCalls.get(uid);
    if (!pending) return;
    this.pendingCsCalls.delete(uid);
    log(`[${this.cpid}] upstream command from ${pending.upstreamName} timed out after ${PENDING_TIMEOUT_MS}ms`);
    const state = this.upstreams.get(pending.upstreamName);
    if (state && state.open) this.send(state.ws, [4, pending.upstreamUid, 'Timeout', 'Charger did not respond before proxy timeout', {}], `upstream ${pending.upstreamName}`);
  }, PENDING_TIMEOUT_MS);
  this.pendingCsCalls.set(uid, data);
 }
 deletePendingCp(uid){ const p=this.pendingCpCalls.get(uid); if(p&&p.timer)clearTimeout(p.timer); return this.pendingCpCalls.delete(uid); }
 deletePendingCs(uid){ const p=this.pendingCsCalls.get(uid); if(p&&p.timer)clearTimeout(p.timer); return this.pendingCsCalls.delete(uid); }
 failPendingForUpstream(name, reason){
  for (const [uid,p] of [...this.pendingCpCalls]) {
    if (p.upstreamName !== name) continue;
    this.deletePendingCp(uid);
    log(`[${this.cpid}] clearing pending charger CALL ${p.action} via ${name}: ${reason}`);
    if (p.primary && this.cpWs.readyState === WebSocket.OPEN) this.send(this.cpWs, [3, p.originalUid, fallbackResult(p.action)], 'charger upstream-closed fallback');
  }
  for (const [uid,p] of [...this.pendingCsCalls]) {
    if (p.upstreamName !== name) continue;
    this.deletePendingCs(uid);
    log(`[${this.cpid}] clearing pending upstream command from ${name}: ${reason}`);
  }
 }
 send(ws,msg,label){if(!ws||ws.readyState!==WebSocket.OPEN)return false;const raw=JSON.stringify(msg);if(LOG_FRAMES)log(`[${this.cpid}] -> ${label}`,raw.slice(0,1000));ws.send(raw);return true;}
 fromCharger(data){
  const msg=safeJson(data);if(!msg)return log(`[${this.cpid}] invalid JSON from charger`);if(LOG_FRAMES)log(`[${this.cpid}] <- charger`,data.toString().slice(0,1000));
  if(isCall(msg)){
   const originalUid=msg[1], action=msg[2];let primarySent=false;
   for(const [name,state] of this.upstreams){if(!state.open)continue;const newUid=uid(`cp-${name}`);const ok=this.send(state.ws,[2,newUid,msg[2],msg[3]||{}],`upstream ${name}`);if(ok){this.setPendingCp(newUid,{originalUid,upstreamName:name,primary:!!state.cfg.primary,action});if(state.cfg.primary)primarySent=true;}}
   if(!primarySent){log(`[${this.cpid}] no primary upstream available for charger CALL ${action}; fallback Accepted`);this.send(this.cpWs,[3,originalUid,fallbackResult(action)],'charger');}
   return;
  }
  if(isResult(msg)){
   const chargerUid=msg[1];const pending=this.pendingCsCalls.get(chargerUid);if(!pending)return log(`[${this.cpid}] unmatched charger result ${chargerUid}`);this.deletePendingCs(chargerUid);const state=this.upstreams.get(pending.upstreamName);if(state&&state.open){const reply=[...msg];reply[1]=pending.upstreamUid;this.send(state.ws,reply,`upstream ${pending.upstreamName}`);}return;
  }
 }
 fromUpstream(name,data){
  const msg=safeJson(data);if(!msg)return log(`[${this.cpid}] invalid JSON from upstream ${name}`);if(LOG_FRAMES)log(`[${this.cpid}] <- upstream ${name}`,data.toString().slice(0,1000));const state=this.upstreams.get(name);
  if(isResult(msg)){const upstreamUid=msg[1];const pending=this.pendingCpCalls.get(upstreamUid);if(!pending)return log(`[${this.cpid}] unmatched upstream result ${name} ${upstreamUid}`);this.deletePendingCp(upstreamUid);if(pending.primary&&this.cpWs.readyState===WebSocket.OPEN){const reply=[...msg];reply[1]=pending.originalUid;this.send(this.cpWs,reply,'charger');}return;}
  if(isCall(msg)){if(state&&state.cfg.allowCommands===false){log(`[${this.cpid}] blocking command from ${name}: ${actionOf(msg)}`);this.send(state.ws,[4,msg[1],'NotSupported','Commands disabled by proxy policy',{}],`upstream ${name}`);return;}const upstreamUid=msg[1];const chargerUid=uid(`cs-${name}`);if(this.send(this.cpWs,[2,chargerUid,msg[2],msg[3]||{}],'charger'))this.setPendingCs(chargerUid,{upstreamName:name,upstreamUid});else this.send(state.ws,[4,upstreamUid,'Unavailable','Charger websocket is not open',{}],`upstream ${name}`);return;}
 }
 close(reason){
  if(this.closed)return;this.closed=true;log(`[${this.cpid}] closing session: ${reason}`);
  for(const [uid,p] of this.pendingCpCalls){ if(p.timer)clearTimeout(p.timer); }
  for(const [uid,p] of this.pendingCsCalls){ if(p.timer)clearTimeout(p.timer); }
  this.pendingCpCalls.clear();this.pendingCsCalls.clear();
  for(const state of this.upstreams.values()){if(state.timer)clearTimeout(state.timer);try{state.ws&&state.ws.close();}catch{}}
 }
}
const server=http.createServer((req,res)=>{if(req.url==='/health'){res.writeHead(200);res.end('ok\n');return;}res.writeHead(404);res.end('not found\n');});
const wss=new WebSocket.Server({server,handleProtocols:(protocols)=>{if(protocols.has&&protocols.has('ocpp1.6'))return 'ocpp1.6';if(protocols.has&&protocols.has('ocpp2.0.1'))return 'ocpp2.0.1';if(Array.isArray(protocols))return protocols.includes('ocpp1.6')?'ocpp1.6':protocols[0];return false;}});
wss.on('connection',(ws,req)=>new Session(ws,req));
server.listen(LISTEN_PORT,'0.0.0.0',()=>log(`ocpp-proxy listening on ${LISTEN_PORT}; logTimezone=${LOG_TIMEZONE}; logMessages=${LOG_FRAMES}; pingIntervalMs=${PING_INTERVAL_MS}; pendingTimeoutMs=${PENDING_TIMEOUT_MS}; upstreams=${JSON.stringify(sanitizeUpstreams(UPSTREAMS))}`));
