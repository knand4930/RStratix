#include "rstratix/http/http_server.hpp"

namespace rstratix::http {

// RStratix web administration console: one self-contained page (inline CSS, vanilla JS and
// inline SVG charts; no external assets, so it works in air-gapped deployments). Every value it
// shows comes from the /api/v1 management API using the operator's bearer token.
// The page is split into several adjacent raw-string literals to stay under compiler limits.
const std::string& dashboard_html() {
  static const std::string html =
R"HTML(<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="referrer" content="no-referrer"><link rel="icon" href="data:,">
<title>RStratix Console</title>
<style>
:root{--bg:#f4f5f7;--panel:#fff;--sunk:#f8f9fa;--fg:#1b1f27;--muted:#5d6675;--faint:#8a93a2;--line:#e1e4e9;--line2:#cfd4db;
--accent:#1f6fd1;--accent-fg:#fff;--accent-soft:#e8f0fb;--s1:#257de0;--s2:#f47230;
--ok:#067647;--ok-bg:#e7f5ee;--warn:#9a5b00;--warn-bg:#fdf3e1;--bad:#b42318;--bad-bg:#fdecea;--info:#4a5568;--info-bg:#eef0f3;
--mono:ui-monospace,SFMono-Regular,Menlo,Consolas,"Liberation Mono",monospace;--shadow:0 8px 28px rgba(16,24,40,.18)}
@media (prefers-color-scheme:dark){:root{--bg:#101318;--panel:#171b21;--sunk:#13161b;--fg:#e4e7ec;--muted:#9aa3b1;--faint:#6f7886;--line:#262c35;--line2:#343b46;
--accent:#5b9cf0;--accent-fg:#0d1420;--accent-soft:#1a2738;--s1:#338ced;--s2:#e76624;
--ok:#3ccb7f;--ok-bg:#12291e;--warn:#f0b443;--warn-bg:#2e2410;--bad:#f97066;--bad-bg:#331716;--info:#aab3c0;--info-bg:#20252d;--shadow:0 8px 28px rgba(0,0,0,.5)}}
*{box-sizing:border-box}
[hidden]{display:none!important}
html,body{margin:0;height:100%}
body{font:13.5px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;background:var(--bg);color:var(--fg)}
a{color:var(--accent)}
code,.mono{font-family:var(--mono);font-size:12px}
h1,h2,h3{margin:0;font-weight:600}
h2{font-size:18px}h3{font-size:14px;margin:0 0 8px}
button,input,select,textarea{font:inherit;color:inherit}
input,select,textarea{background:var(--panel);border:1px solid var(--line2);border-radius:6px;padding:6px 8px;min-width:0}
textarea{font-family:var(--mono);font-size:12px}
input:focus-visible,select:focus-visible,textarea:focus-visible,button:focus-visible,a:focus-visible,summary:focus-visible,tr:focus-visible{outline:2px solid var(--accent);outline-offset:1px}
.btn{display:inline-flex;align-items:center;gap:6px;border:1px solid var(--line2);background:var(--panel);border-radius:6px;padding:5px 11px;cursor:pointer;white-space:nowrap}
.btn:hover{border-color:var(--faint)}
.btn.primary{background:var(--accent);border-color:var(--accent);color:var(--accent-fg)}
.btn.danger{color:var(--bad);border-color:var(--bad)}
.btn.danger.solid{background:var(--bad);color:#fff}
.btn.sm{padding:2px 8px;font-size:12px}
.btn:disabled{opacity:.45;cursor:not-allowed}
.linkbtn{background:none;border:0;padding:0;color:var(--accent);cursor:pointer;text-decoration:underline;text-underline-offset:2px}
/* layout */
#app{display:none;min-height:100%}
#app.on{display:grid;grid-template-columns:212px minmax(0,1fr);grid-template-rows:auto auto 1fr}
#top{grid-row:1}.banner{grid-row:2}#nav,main{grid-row:3}
/* the page behind the detail drawer or a dialog does not scroll with it */
body:has(#drawer.on),body:has(dialog[open]){overflow:hidden}
#top{grid-column:1/3;display:flex;flex-wrap:wrap;align-items:center;gap:8px 14px;padding:10px 18px;background:var(--panel);border-bottom:1px solid var(--line);position:sticky;top:0;z-index:5}
.brand{font-weight:700;letter-spacing:.2px;font-size:15px}
.brand small{font-weight:400;color:var(--muted);margin-left:8px;font-size:12px}
#top .sp{flex:1}
.who{display:flex;flex-wrap:wrap;align-items:center;gap:4px 10px;color:var(--muted);font-size:12.5px;min-width:0}
.who b{color:var(--fg);font-weight:600}
#nav{background:var(--panel);border-right:1px solid var(--line);padding:12px 8px;position:sticky;top:49px;height:calc(100vh - 49px);overflow:auto}
#nav a{display:flex;align-items:center;justify-content:space-between;padding:7px 10px;margin:1px 0;border-radius:6px;color:var(--fg);text-decoration:none}
#nav a:hover{background:var(--sunk)}
#nav a.on{background:var(--accent-soft);color:var(--accent);font-weight:600}
#nav a.off{color:var(--faint)}
#nav .cnt{font-size:11px;padding:0 6px;border-radius:9px;background:var(--bad-bg);color:var(--bad);font-variant-numeric:tabular-nums}
#nav .foot{margin-top:16px;padding:8px 10px;border-top:1px solid var(--line);color:var(--faint);font-size:11.5px}
#nav .foot a{display:inline;padding:0;margin:0;color:var(--accent)}
main{padding:18px 22px 40px;min-width:0}
.vh{display:flex;align-items:center;gap:12px;margin-bottom:14px;flex-wrap:wrap}
.vh .sp{flex:1}
.upd{color:var(--faint);font-size:12px}
.banner{grid-column:1/3;padding:8px 18px;font-weight:500;border-bottom:1px solid}
.banner.warn{background:var(--warn-bg);color:var(--warn);border-color:var(--warn)}
.card{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:14px 16px;margin-bottom:14px;min-width:0}
.card>h3{display:flex;align-items:center;gap:8px}
.card>h3 .sp{flex:1}
.grid{display:grid;gap:14px}
.g2{grid-template-columns:repeat(auto-fit,minmax(380px,1fr))}
.g3{grid-template-columns:repeat(auto-fit,minmax(300px,1fr))}
.kpis{display:grid;grid-template-columns:repeat(auto-fill,minmax(275px,1fr));gap:12px;margin-bottom:14px}
.kpi{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:11px 14px}
.kpi h4{margin:0 0 6px;font-size:12px;font-weight:600;color:var(--muted)}
.kpi .row{display:flex;flex-wrap:wrap;gap:4px 14px}
.kpi .m{display:flex;flex-direction:column;min-width:40px}
.kpi .m b{font-size:19px;font-weight:600;font-variant-numeric:tabular-nums;line-height:1.2}
.kpi .m span{font-size:11.5px;color:var(--muted)}
.kpi .sub{margin-top:6px;font-size:11.5px;color:var(--faint);font-variant-numeric:tabular-nums}
.kv{display:grid;grid-template-columns:max-content 1fr;gap:4px 14px;font-variant-numeric:tabular-nums}
.kv dt{color:var(--muted)}.kv dd{margin:0;min-width:0;overflow-wrap:anywhere}
.tw{overflow:auto;border:1px solid var(--line);border-radius:8px;background:var(--panel)}
.tw:focus-visible{outline:2px solid var(--accent);outline-offset:1px}
#totop{position:fixed;right:18px;bottom:18px;z-index:6;box-shadow:var(--shadow)}
table{width:100%;border-collapse:collapse}
th,td{text-align:left;padding:6px 10px;border-bottom:1px solid var(--line);vertical-align:top;font-variant-numeric:tabular-nums}
th{font-weight:600;color:var(--muted);font-size:12px;background:var(--sunk);position:sticky;top:0;white-space:nowrap}
td.n,th.n{text-align:right}
td.nw{white-space:nowrap}
tbody tr:last-child td{border-bottom:0}
tbody tr.click{cursor:pointer}
tbody tr.click:hover td{background:var(--sunk)}
tr.hl td{background:var(--bad-bg)}
td.acts{white-space:nowrap;text-align:right}
td.acts .btn{margin-left:4px}
.btnrow{display:flex;flex-wrap:wrap;gap:6px;margin-bottom:10px}
.empty{color:var(--muted);padding:14px;text-align:center}
.vbad{color:var(--bad);font-weight:600}.vwarn{color:var(--warn);font-weight:600}
.nw{white-space:nowrap}
.muted{color:var(--muted)}.faint{color:var(--faint)}
.small{font-size:12px}
.pill{display:inline-flex;align-items:center;gap:5px;padding:0 8px;border-radius:10px;font-size:12px;font-weight:500;white-space:nowrap;line-height:20px;background:var(--info-bg);color:var(--info)}
.pill::before{content:"";width:7px;height:7px;border-radius:50%;background:currentColor}
.pill.ok{background:var(--ok-bg);color:var(--ok)}.pill.warn{background:var(--warn-bg);color:var(--warn)}.pill.bad{background:var(--bad-bg);color:var(--bad)}
.pill.plain::before{display:none}
.tag{display:inline-block;padding:0 6px;border:1px solid var(--line2);border-radius:4px;font-size:11.5px;margin:1px 3px 1px 0;white-space:nowrap}
.errbox{border:1px solid var(--bad);background:var(--bad-bg);color:var(--bad);border-radius:6px;padding:8px 12px;margin:8px 0}
.errbox .rid{display:block;font-size:11.5px;opacity:.85;font-family:var(--mono)}
.note{border:1px solid var(--line2);background:var(--sunk);border-radius:6px;padding:8px 12px;margin:8px 0;color:var(--muted)}
.okbox{border:1px solid var(--ok);background:var(--ok-bg);color:var(--ok);border-radius:6px;padding:8px 12px;margin:8px 0}
.tabs{display:flex;gap:2px;border-bottom:1px solid var(--line);margin-bottom:14px;flex-wrap:wrap}
.tabs button{background:none;border:0;border-bottom:2px solid transparent;padding:8px 12px;cursor:pointer;color:var(--muted)}
.tabs button.on{color:var(--fg);border-bottom-color:var(--accent);font-weight:600}
.filters{display:flex;flex-wrap:wrap;gap:8px 10px;align-items:flex-end;margin-bottom:12px}
.filters label,.form label{display:flex;flex-direction:column;gap:3px;font-size:12px;color:var(--muted)}
.filters label.chk,.form label.chk{flex-direction:row;align-items:center;gap:6px;color:var(--fg);font-size:13px}
.form{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:12px}
.form .full{grid-column:1/-1}
.form .hint{font-size:11.5px;color:var(--faint)}
.checks{display:flex;flex-wrap:wrap;gap:4px 14px;max-height:180px;overflow:auto;padding:6px 8px;border:1px solid var(--line2);border-radius:6px;background:var(--panel)}
.checks label{flex-direction:row;align-items:flex-start;gap:6px;color:var(--fg);font-size:13px;min-width:210px}
.checks label span{color:var(--faint);font-size:11.5px;display:block}
pre{font-family:var(--mono);font-size:12px;background:var(--sunk);border:1px solid var(--line);border-radius:6px;padding:8px 10px;overflow:auto;max-height:420px;margin:6px 0;white-space:pre-wrap;word-break:break-word}
details>summary{cursor:pointer;color:var(--accent);font-size:12.5px}
/* charts */
.chart{position:relative}
.chart svg{display:block;width:100%;height:170px;overflow:visible}
.chart .ax{stroke:var(--line);stroke-width:1}
.chart .gl{stroke:var(--line);stroke-width:1;stroke-dasharray:2 3}
.chart text{fill:var(--faint);font-size:10.5px;font-variant-numeric:tabular-nums}
.chart .xh{stroke:var(--faint);stroke-width:1}
.legend{display:flex;gap:14px;font-size:12px;color:var(--muted);margin:2px 0 4px}
.legend i{display:inline-block;width:14px;height:2px;vertical-align:middle;margin-right:5px}
.tip{position:absolute;pointer-events:none;background:var(--panel);border:1px solid var(--line2);border-radius:6px;padding:5px 8px;font-size:12px;box-shadow:var(--shadow);white-space:nowrap;display:none;z-index:2;font-variant-numeric:tabular-nums}
/* incidents strip */
.strip{display:flex;flex-direction:column;gap:6px;margin-bottom:14px}
.inc{display:flex;align-items:center;gap:10px;padding:8px 12px;border:1px solid var(--line);border-left:3px solid var(--warn);background:var(--panel);border-radius:6px}
.inc.critical{border-left-color:var(--bad)}.inc.info{border-left-color:var(--info)}
.inc .msg{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
/* drawer & dialogs */
#scrim{position:fixed;inset:0;background:rgba(10,14,20,.35);display:none;z-index:20}
#drawer{position:fixed;top:0;right:0;bottom:0;width:min(760px,100vw);background:var(--panel);border-left:1px solid var(--line);box-shadow:var(--shadow);z-index:21;display:none;flex-direction:column}
#drawer.on,#scrim.on{display:flex}
#drawer header{display:flex;align-items:center;gap:10px;padding:12px 16px;border-bottom:1px solid var(--line)}
#drawer header h2{font-size:16px;flex:1;min-width:0;overflow-wrap:anywhere}
#dbody{padding:14px 16px;overflow:auto;flex:1;overscroll-behavior:contain}
#dbody section{margin-bottom:16px}
dialog{border:1px solid var(--line2);border-radius:10px;background:var(--panel);color:var(--fg);padding:0;width:min(560px,94vw);box-shadow:var(--shadow)}
dialog.wide{width:min(820px,96vw)}
dialog::backdrop{background:rgba(10,14,20,.45)}
dialog .dh{padding:14px 18px 0;font-size:15px;font-weight:600}
dialog .db{padding:12px 18px;max-height:70vh;overflow:auto;overscroll-behavior:contain}
dialog .df{display:flex;justify-content:flex-end;gap:8px;padding:10px 18px 16px}
.secret{display:flex;gap:8px}
.secret input{flex:1;font-family:var(--mono);font-size:12.5px}
/* login */
#login{display:none;min-height:100%;align-items:center;justify-content:center;padding:20px}
#login.on{display:flex}
#login form{width:min(440px,100%);background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:26px 26px 22px}
#login h1{font-size:20px;margin-bottom:4px}
#login p{color:var(--muted);margin:0 0 16px}
#login label{display:flex;flex-direction:column;gap:5px;font-size:12.5px;color:var(--muted);margin-bottom:12px}
#login input{font-family:var(--mono);padding:8px 10px}
#login .btn{width:100%;justify-content:center;padding:8px}
.sr{position:absolute;width:1px;height:1px;overflow:hidden;clip:rect(0 0 0 0)}
.lvl{font-family:var(--mono);font-size:11.5px;font-weight:600;text-transform:uppercase}
.lvl.error,.lvl.critical,.lvl.fatal{color:var(--bad)}.lvl.warn{color:var(--warn)}.lvl.debug,.lvl.trace{color:var(--faint)}
td.msgc{font-family:var(--mono);font-size:12px;max-width:640px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.logs td{padding:3px 8px}
/* resources */
.meter{display:block;height:8px;border-radius:4px;background:var(--sunk);border:1px solid var(--line);overflow:hidden;min-width:60px}
.meter i{display:block;height:100%;background:var(--accent)}
.meter.warn i{background:var(--warn)}.meter.bad i{background:var(--bad)}
.ur{display:grid;grid-template-columns:minmax(120px,190px) 1fr 64px;gap:4px 12px;align-items:center;padding:4px 0}
.ur>b{text-align:right;font-variant-numeric:tabular-nums;font-weight:600}
.ur small{display:block;color:var(--faint);font-size:11.5px}
.mcell{display:flex;gap:8px;align-items:center;min-width:150px}.mcell .meter{flex:1}.mcell span{font-variant-numeric:tabular-nums;min-width:48px;text-align:right}
tr.wl td{background:var(--warn-bg)}
.limed{display:inline-flex;gap:4px;align-items:center}
.limed input{width:120px;padding:2px 6px;font-size:12px;font-family:var(--mono)}
@media (max-width:820px){#app.on{grid-template-columns:minmax(0,1fr);grid-template-rows:auto auto auto 1fr}#nav{grid-row:3}main{grid-row:4}
#nav{position:static;height:auto;display:flex;flex-wrap:nowrap;gap:2px;overflow-x:auto;overscroll-behavior-x:contain;border-right:0;border-bottom:1px solid var(--line)}#nav a{flex:none}
#nav .foot{display:none}#top{grid-column:1}.banner{grid-column:1}.g2,.g3{grid-template-columns:minmax(0,1fr)}main{padding:14px 12px 40px}}
</style></head><body>
<div id="login" role="main"><form id="loginForm" autocomplete="off">
<h1>RStratix Console</h1><p>Sign in with an access token to administer this cluster.</p>
<div id="loginMsg"></div>
<label for="tokIn">Access token<input id="tokIn" type="password" placeholder="rsx_0123456789abcdef_..." spellcheck="false" autocomplete="off" required></label>
<label class="chk" style="flex-direction:row;align-items:center;gap:8px"><input id="remIn" type="checkbox"> Keep me signed in on this browser</label>
<button class="btn primary" type="submit">Sign in</button>
<p class="small faint" style="margin:14px 0 0">Signing in starts a session on this node. The browser keeps only a session cookie that page scripts cannot read; the token stays on the node. The session ends when you log out, after a period without activity, or when the token is revoked or expires. Without <i>Keep me signed in</i> it also ends when the browser closes. New nodes write a one-time bootstrap token to <code>&lt;data_dir&gt;/bootstrap.token</code>.</p>
<p id="noAuthLink" class="small" style="margin:10px 0 0;display:none"><button type="button" class="linkbtn" id="noAuthBtn">Continue without a token (authentication is disabled on this node)</button></p>
</form></div>
<div id="app">
<header id="top"><span class="brand">RStratix<small id="clusterName"></small></span><span class="sp"></span>
<span class="who" id="who"></span><button class="btn sm" id="logoutBtn" type="button">Log out</button></header>
<div id="banner" class="banner warn" role="alert" style="display:none"></div>
<nav id="nav" aria-label="Sections"></nav>
<main id="main" tabindex="-1"></main>
</div>
<div id="scrim"></div>
<aside id="drawer" role="dialog" aria-modal="true" aria-labelledby="dtitle"><header><h2 id="dtitle"></h2><span class="upd" id="dupd"></span><button class="btn sm" id="dclose" type="button">Close</button></header><div id="dbody"></div></aside>
<button id="totop" class="btn" type="button" title="Back to top" hidden>&uarr; Top</button>
<dialog id="dlg"></dialog>
<dialog id="secretDlg" class="wide"></dialog>
<script>
"use strict";
/* ================================================================ core */
const $=s=>document.querySelector(s);
const TK="rstratix.token";
/* signed in through a session cookie (HttpOnly: the token itself is never held by this page) */
let token=false;
let legacyTok=null;try{legacyTok=sessionStorage.getItem(TK);sessionStorage.removeItem(TK)}catch(e){}/* pre-0.9 tabs kept the token here */
let me=null,anonOk=false,NODES=[],ACTIVE_INC=[],INC_ERR=null,MON=null;/* MON: monitoring surface served on this port (null = unknown) */
const esc=s=>String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const enc=encodeURIComponent;
class ApiError extends Error{constructor(status,code,msg,rid){super(msg);this.status=status;this.code=code;this.rid=rid}}
async function api(method,path,body,o={}){
  const h={"Accept":"application/json","X-RStratix-Session":"1"};
  if(body!==undefined)h["Content-Type"]="application/json";
  let r;
  try{r=await fetch(path,{method,headers:h,body:body===undefined?undefined:JSON.stringify(body),cache:"no-store",credentials:"same-origin"})}
  catch(e){throw new ApiError(0,"network","Cannot reach the node: "+e.message,"")}
  const rid=r.headers.get("X-Request-Id")||"";
  if(o.raw&&r.ok)return r;
  const txt=await r.text();let j=null;try{j=txt?JSON.parse(txt):null}catch(e){}
  if(!r.ok){
    const e=new ApiError(r.status,(j&&j.error)||("http_"+r.status),(j&&j.message)||r.statusText||("HTTP "+r.status),rid);
    if(r.status===401&&!o.noRedirect)sessionLost(e.message);
    throw e;
  }
  if(j===null&&txt)throw new ApiError(r.status,"bad_response","response is not valid JSON",rid);
  return j;
}
const get=(p,o)=>api("GET",p,undefined,o);
const post=(p,b)=>api("POST",p,b===undefined?{}:b);
const put=(p,b)=>api("PUT",p,b);
const del=p=>api("DELETE",p);
/* Typed management call. GET query strings are passed to the server as strings, which it ignores
   for numeric/boolean options (limit, after_seq, points, all, cascade...), so those go through
   POST /api/v1/admin with a JSON body. */
const op=(name,params)=>post("/api/v1/admin",Object.assign({op:name},params||{}));
function errHtml(e){
  if(!(e instanceof ApiError))return `<div class="errbox" role="alert"><b>Error</b>: ${esc(e&&e.message||e)}</div>`;
  /* An optional component that is not installed (core-only node): explain, don't alarm. */
  const off=e.status===404&&/the (monitoring|logging) surface is not served/.exec(e.message||"");
  if(off)return `<div class="note">The <b>${off[1]}</b> component is not enabled on this node, so this section has no data. `+
    `Enable it with <code>sudo rstratix component install ${off[1]}</code> and <code>sudo rstratix restart</code>, `+
    `or install the <code>rstratix-${off[1]}</code> package from the release.</div>`;
  return `<div class="errbox" role="alert"><b>${e.status?"HTTP "+e.status+" ":""}${esc(e.code)}</b>: ${esc(e.message)}${e.rid?`<span class="rid">X-Request-Id: ${esc(e.rid)}</span>`:""}</div>`;
}
const can=c=>!!me&&Array.isArray(me.capabilities)&&(me.capabilities.includes("*")||me.capabilities.includes(c));
const canAny=(...cs)=>cs.some(can);
function needHtml(c){return `<div class="note">Your access token lacks the <code>${esc(c)}</code> capability required for this section.</div>`}

/* ================================================================ formatting */
const isNum=v=>typeof v==="number"&&isFinite(v);
function num(v,d=0){if(!isNum(v))return v==null||v===""?"&ndash;":esc(v);return v.toLocaleString(undefined,{maximumFractionDigits:d,minimumFractionDigits:0})}
function rate(v){if(!isNum(v))return "&ndash;";const a=Math.abs(v);return a===0?"0":a<10?v.toFixed(2):a<100?v.toFixed(1):compact(v)}
function compact(v){if(!isNum(v))return "&ndash;";const a=Math.abs(v);if(a<1e4)return num(v,a<10?2:0);const u=[[1e12,"T"],[1e9,"G"],[1e6,"M"],[1e3,"k"]];for(const[k,s]of u)if(a>=k)return (v/k).toFixed(a/k<10?2:1)+s;return num(v)}
function bytes(v){if(!isNum(v))return "&ndash;";const u=["B","KiB","MiB","GiB","TiB","PiB"];let i=0,n=Math.abs(v);while(n>=1024&&i<u.length-1){n/=1024;i++}return (v<0?"-":"")+(i?n.toFixed(n<10?2:1):n.toFixed(0))+" "+u[i]}
const bps=v=>isNum(v)?bytes(v)+"/s":"&ndash;";
const pct=(v,d=1)=>isNum(v)?v.toFixed(d)+"%":"&ndash;";
const ms=v=>!isNum(v)?"&ndash;":v===0?"0 ms":v<1?v.toFixed(3)+" ms":v<100?v.toFixed(2)+" ms":v<10000?v.toFixed(0)+" ms":dur(v/1000);
function dur(s){if(!isNum(s))return "&ndash;";s=Math.max(0,s);if(s<1)return Math.round(s*1000)+" ms";if(s<60)return (s<10?s.toFixed(1):Math.round(s))+"s";
  const d=Math.floor(s/86400),h=Math.floor(s%86400/3600),m=Math.floor(s%3600/60),x=Math.floor(s%60);
  return d?`${d}d ${h}h`:h?`${h}h ${m}m`:`${m}m ${x}s`}
const durMs=v=>isNum(v)?(v===0?"0":dur(v/1000)):"&ndash;";
function ago(t){if(!isNum(t)||t<=0)return "";const s=(Date.now()-t)/1000;return s>=0?dur(s)+" ago":"in "+dur(-s)}
function localTime(t){return new Date(t).toLocaleString(undefined,{year:"numeric",month:"short",day:"2-digit",hour:"2-digit",minute:"2-digit",second:"2-digit"})}
function shortTime(t){const d=new Date(t),n=new Date();return d.toDateString()===n.toDateString()?d.toLocaleTimeString(undefined,{hour:"2-digit",minute:"2-digit",second:"2-digit"}):
  d.toLocaleString(undefined,{month:"short",day:"2-digit",hour:"2-digit",minute:"2-digit"})+(d.getFullYear()!==n.getFullYear()?" "+d.getFullYear():"")}
function ts(t,opt={}){if(!isNum(t)||t<=0)return `<span class="faint">${esc(opt.none||"never")}</span>`;
  return `<span title="${esc(localTime(t)+" ("+new Date(t).toISOString()+")")}" class="nw">${esc(shortTime(t))}</span>${opt.noAgo?"":` <span class="faint small nw">${esc(ago(t))}</span>`}`}
const hhmmss=t=>new Date(t).toLocaleTimeString(undefined,{hour:"2-digit",minute:"2-digit",second:"2-digit"});
function cls(s){s=String(s??"").toLowerCase();
  if(["ok","running","alive","active","healthy","true","reachable","success","succeeded","pass","resolved","coordinator","enabled","yes"].includes(s))return "ok";
  if(["warn","warning","suspect","draining","starting","stopping","acknowledged","expired","degraded","escalated"].includes(s))return "warn";
  if(["fail","failed","failure","error","dead","critical","firing","revoked","disconnected","failing","unhealthy","false","unreachable","fatal","removed","denied"].includes(s))return "bad";
  return ""}
const pill=(s,c)=>`<span class="pill ${c??cls(s)}">${esc(s)}</span>`;
const tags=a=>Array.isArray(a)&&a.length?a.map(x=>`<span class="tag">${esc(typeof x==="object"?JSON.stringify(x):x)}</span>`).join(""):`<span class="faint">&ndash;</span>`;
const yn=b=>b?"yes":"no";
function val(v){if(v===null||v===undefined||v==="")return `<span class="faint">&ndash;</span>`;
  if(typeof v==="boolean")return yn(v);if(isNum(v))return num(v,3);
  if(Array.isArray(v)&&v.every(x=>typeof x!=="object"))return tags(v);
  if(typeof v==="object")return `<code>${esc(JSON.stringify(v))}</code>`;return esc(v)}
function kv(o,keys){const ks=keys||Object.keys(o||{});if(!ks.length)return `<span class="faint">none</span>`;
  return `<dl class="kv">${ks.map(k=>Array.isArray(k)?`<dt>${esc(k[0])}</dt><dd>${k[1]}</dd>`:`<dt>${esc(k)}</dt><dd>${val(o[k])}</dd>`).join("")}</dl>`}
function table(cols,rows,o={}){
  if(!rows||!rows.length)return `<div class="tw"><div class="empty">${o.empty||"Nothing to show."}</div></div>`;
  return `<div class="tw"${o.max?` style="max-height:${o.max}px"`:""}><table class="${o.cls||""}"><thead><tr>${cols.map(c=>`<th scope="col" class="${c[2]||""}">${c[0]}</th>`).join("")}</tr></thead><tbody>${
    rows.map((r,i)=>`<tr${o.row?o.row(r,i):""}>${cols.map(c=>`<td class="${c[2]||""}">${c[1](r,i)}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`}
/* table of arbitrary objects (union of keys) */
function autoTable(arr,o){if(!Array.isArray(arr)||!arr.length)return table([],[],o);
  const keys=[];arr.forEach(r=>r&&typeof r==="object"&&Object.keys(r).forEach(k=>{if(!keys.includes(k))keys.push(k)}));
  if(!keys.length)return `<pre>${esc(JSON.stringify(arr,null,2))}</pre>`;
  return table(keys.map(k=>[esc(k),r=>/(_at|_ms)$/.test(k)&&isNum(r[k])&&r[k]>1e12?ts(r[k]):val(r[k])]),arr,o)}
function anyHtml(d){if(d==null)return `<span class="faint">none</span>`;if(Array.isArray(d))return d.length&&d.every(x=>x&&typeof x==="object"&&!Array.isArray(x))?autoTable(d):`<pre>${esc(JSON.stringify(d,null,2))}</pre>`;
  if(typeof d==="object")return kv(d);return `<pre>${esc(d)}</pre>`}
const sel=(opts,cur)=>opts.map(o=>{const[v,l]=Array.isArray(o)?o:[o,o];return `<option value="${esc(v)}"${String(v)===String(cur)?" selected":""}>${esc(l)}</option>`}).join("");
const btn=(label,act,data={},c="")=>`<button type="button" class="btn sm ${c}" data-act="${act}"${Object.entries(data).map(([k,v])=>` data-${k}="${esc(v)}"`).join("")}>${label}</button>`;
const splitList=s=>String(s||"").split(/[,\n]/).map(x=>x.trim()).filter(Boolean);

/* ================================================================ downloads */
async function download(path,fallbackName){
  const r=await api("GET",path,undefined,{raw:true});
  const cd=r.headers.get("Content-Disposition")||"";const m=/filename="?([^";]+)"?/.exec(cd);
  const blob=await r.blob();const url=URL.createObjectURL(blob);
  const a=document.createElement("a");a.href=url;a.download=m?m[1]:fallbackName;document.body.appendChild(a);a.click();a.remove();
  setTimeout(()=>URL.revokeObjectURL(url),4000);
  return blob.size;
}

/* ================================================================ regions */
let gen=0;
/* Render html produced by fn into element #id. Keeps <details data-k> open state, skips a refresh
   while the user is typing inside the region, and shows API errors inline. */
async function fill(id,fn){
  const g=gen;let html;
  try{html=await fn()}catch(e){if(e instanceof ApiError&&e.status===401)return;html=errHtml(e)}
  if(g!==gen)return;const el=document.getElementById(id);if(!el)return;
  const ae=document.activeElement;
  if(ae&&el.contains(ae)&&/^(INPUT|SELECT|TEXTAREA)$/.test(ae.tagName))return;
  const open=new Set([...el.querySelectorAll("details[data-k][open]")].map(d=>d.dataset.k));
  const closed=new Set([...el.querySelectorAll("details[data-k]:not([open])")].map(d=>d.dataset.k));
  const sc=keepScroll(el);
  el.innerHTML=html;
  el.querySelectorAll("details[data-k]").forEach(d=>{if(open.has(d.dataset.k))d.open=true;else if(closed.has(d.dataset.k))d.open=false});
  restoreScroll(el,sc);
}
/* Scroll areas inside a region that is redrawn keep their position on both axes and keyboard
   focus, and scrollable tables can be reached with Tab and scrolled with the arrow keys. */
const scrollers=el=>[...el.querySelectorAll(".tw,pre,.checks")];
function keepScroll(el){const s=scrollers(el);return {pos:s.map(t=>[t.scrollTop,t.scrollLeft]),focus:s.indexOf(document.activeElement)}}
function restoreScroll(el,k){const s=scrollers(el);
  s.forEach((t,i)=>{const p=k&&k.pos[i];if(p){if(p[0])t.scrollTop=p[0];if(p[1])t.scrollLeft=p[1]}});
  el.querySelectorAll(".tw").forEach(t=>{if(!t.hasAttribute("tabindex")&&(t.scrollWidth>t.clientWidth||t.scrollHeight>t.clientHeight)){t.tabIndex=0;t.setAttribute("role","region");t.setAttribute("aria-label","Scrollable table")}});
  if(k&&k.focus>=0&&s[k.focus]&&(document.activeElement===document.body||!document.activeElement))s[k.focus].focus({preventScroll:true})}
const settle=async(...ps)=>Promise.allSettled(ps);

/* ================================================================ dialogs */
const dlg=$("#dlg");
/* fields: [{name,label,type:'text'|'textarea'|'select'|'checkbox'|'number',value,options,hint,required}] */
function ask({title,body="",fields=[],ok="Confirm",danger=false,wide=false}){
  return new Promise(res=>{
    dlg.className=wide?"wide":"";
    dlg.innerHTML=`<form method="dialog"><div class="dh">${esc(title)}</div><div class="db">${body}<div class="form" style="margin-top:${fields.length?10:0}px">${fields.map(f=>{
      const id="f_"+f.name;
      if(f.type==="checkbox")return `<label class="chk full"><input type="checkbox" id="${id}" name="${f.name}"${f.value?" checked":""}> ${esc(f.label)}</label>`;
      const inp=f.type==="textarea"?`<textarea id="${id}" name="${f.name}" rows="${f.rows||3}">${esc(f.value||"")}</textarea>`:
        f.type==="select"?`<select id="${id}" name="${f.name}">${sel(f.options,f.value)}</select>`:
        `<input id="${id}" name="${f.name}" type="${f.type||"text"}" value="${esc(f.value??"")}"${f.required?" required":""}${f.placeholder?` placeholder="${esc(f.placeholder)}"`:""}>`;
      return `<label class="${f.full===false?"":"full"}">${esc(f.label)}${inp}${f.hint?`<span class="hint">${esc(f.hint)}</span>`:""}</label>`}).join("")}</div><div id="dlgErr"></div></div>
      <div class="df"><button class="btn" value="cancel" type="submit" formnovalidate>Cancel</button><button class="btn ${danger?"danger solid":"primary"}" value="ok" type="submit">${esc(ok)}</button></div></form>`;
    const form=dlg.querySelector("form");
    const done=v=>{dlg.onclose=null;res(v)};
    dlg.onclose=()=>{if(dlg.returnValue!=="ok")return done(null);const out={};
      fields.forEach(f=>{const e=form.elements[f.name];out[f.name]=f.type==="checkbox"?e.checked:e.value});done(out)};
    dlg.returnValue="";dlg.showModal();
    const first=dlg.querySelector(fields.length?"input,select,textarea":"button[value=cancel]");if(first)first.focus();
  })}
const confirmDo=(title,body,ok,danger=true)=>ask({title,body:`<p style="margin:0">${body}</p>`,ok,danger});
function info(title,html){return ask({title,body:html,ok:"Close"})}
/* run a mutation with error reporting */
async function act(fn,okMsg){
  try{const r=await fn();if(okMsg)toast(okMsg);await refreshNow();return r}
  catch(e){if(!(e instanceof ApiError&&e.status===401))await info("Request failed",errHtml(e));return null}}
let toastT;
function toast(m){let t=$("#toast");if(!t){t=document.createElement("div");t.id="toast";t.setAttribute("role","status");
  t.style.cssText="position:fixed;bottom:18px;left:50%;transform:translateX(-50%);background:var(--fg);color:var(--bg);padding:8px 14px;border-radius:6px;z-index:40;font-size:13px;box-shadow:var(--shadow)";document.body.appendChild(t)}
  t.textContent=m;t.style.display="block";clearTimeout(toastT);toastT=setTimeout(()=>t.style.display="none",3500)}

/* ================================================================ one-time secret dialog */
const sdlg=$("#secretDlg");
function showSecret(res,heading){
  let secret=res.token;
  sdlg.innerHTML=`<div class="dh">${esc(heading)}</div><div class="db">
   <div class="errbox" style="color:var(--warn);border-color:var(--warn);background:var(--warn-bg)"><b>${esc(res.warning||"Copy this token now: it is not stored and cannot be shown again.")}</b></div>
   ${kv(null,[["Token id",`<code>${esc(res.id)}</code>`],["Name",esc(res.name)],["Roles",tags(res.roles)],["Expires",res.expires_at?ts(res.expires_at):"never"]])}
   <h3 style="margin-top:14px">Access token</h3>
   <div class="secret"><input id="secretVal" readonly aria-label="Access token" spellcheck="false" autocomplete="off"><button class="btn primary" type="button" id="copyBtn">Copy</button></div>
   <div id="copyMsg" class="small faint" style="margin-top:4px" aria-live="polite"></div>
   <h3 style="margin-top:14px">Use it with the CLI</h3>
   <pre id="loginCmd"></pre>
   <p class="small muted">Run the command, paste the token when prompted and press Enter. Store the token in a secret manager; anyone holding it has the permissions shown above.</p>
  </div><div class="df"><button class="btn" type="button" id="secretClose">I have stored the token, close</button></div>`;
  const inp=$("#secretVal");inp.value=secret;
  $("#loginCmd").textContent=`rstratix login --server ${location.origin} --token -`;
  $("#copyBtn").onclick=async()=>{
    let ok=false;
    try{if(navigator.clipboard&&window.isSecureContext){await navigator.clipboard.writeText(inp.value);ok=true}}catch(e){}
    if(!ok){inp.focus();inp.select();try{ok=document.execCommand("copy")}catch(e){}}
    $("#copyMsg").textContent=ok?"Copied to clipboard.":"Copy is blocked here: the token is selected, press Ctrl+C (Cmd+C on macOS).";
    if(!ok){inp.focus();inp.select()}};
  const wipe=()=>{inp.value="";secret=null;res.token=undefined;sdlg.innerHTML="";sdlg.onclose=null};
  sdlg.onclose=wipe;
  $("#secretClose").onclick=()=>sdlg.close();
  sdlg.showModal();inp.focus();inp.select();
}

/* ================================================================ drawer */
let drawerFn=null,drawerTitle="";
function openDrawer(title,fn){drawerFn=fn;drawerTitle=title;$("#dtitle").textContent=title;$("#dbody").innerHTML=`<div class="empty">Loading&hellip;</div>`;
  $("#drawer").classList.add("on");$("#scrim").classList.add("on");$("#dclose").focus();return refreshDrawer()}
function closeDrawer(){drawerFn=null;$("#drawer").classList.remove("on");$("#scrim").classList.remove("on")}
async function refreshDrawer(){if(!drawerFn)return;const f=drawerFn;
  await fill("dbody",f);if(drawerFn===f)$("#dupd").textContent="updated "+hhmmss(Date.now())}
$("#dclose").onclick=closeDrawer;$("#scrim").onclick=closeDrawer;
document.addEventListener("keydown",e=>{if(e.key==="Escape"&&drawerFn&&!dlg.open&&!sdlg.open)closeDrawer()});

/* ================================================================ charts (inline SVG) */
const CH={};
)HTML"
R"HTML(function niceMax(v){if(!(v>0))return 1;const p=Math.pow(10,Math.floor(Math.log10(v)));const n=v/p;return (n<=1?1:n<=2?2:n<=2.5?2.5:n<=5?5:10)*p}
function chart(id,pts,series,fmt){
  const el=document.getElementById(id);if(!el)return;
  if(!pts||pts.length<2){el.innerHTML=`<div class="empty">Collecting samples&hellip;</div>`;return}
  const W=Math.max(260,el.clientWidth||560),H=170,L=58,R=10,T=10,B=22;
  const x0=pts[0].ts_ms,x1=pts[pts.length-1].ts_ms;
  let mx=0;series.forEach(s=>pts.forEach(p=>{const v=+s.get(p);if(v>mx)mx=v}));mx=niceMax(mx);
  const X=t=>L+(t-x0)/((x1-x0)||1)*(W-L-R),Y=v=>T+(1-Math.max(0,v||0)/mx)*(H-T-B);
  let g="";[0,.5,1].forEach(f=>{const y=Y(mx*f);g+=`<line class="${f?"gl":"ax"}" x1="${L}" x2="${W-R}" y1="${y}" y2="${y}"/><text x="${L-6}" y="${y+3.5}" text-anchor="end">${fmtTxt(fmt(mx*f))}</text>`});
  g+=`<text x="${L}" y="${H-5}">${hhmmss(x0)}</text><text x="${W-R}" y="${H-5}" text-anchor="end">${hhmmss(x1)}</text>`;
  const lines=series.map(s=>`<polyline fill="none" style="stroke:var(${s.c});stroke-width:2;stroke-linejoin:round;stroke-linecap:round" points="${pts.map(p=>X(p.ts_ms).toFixed(1)+","+Y(+s.get(p)).toFixed(1)).join(" ")}"/>`).join("");
  const last=pts[pts.length-1];
  const legend=`<div class="legend">${series.map(s=>`<span><i style="background:var(${s.c})"></i>${esc(s.label)} <b style="color:var(--fg);font-weight:600">${fmt(+s.get(last))}</b></span>`).join("")}</div>`;
  el.innerHTML=`${legend}<div class="chart" data-ch="${id}"><svg width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(series.map(s=>s.label).join(", "))}, last ${pts.length} samples">${g}${lines}<line class="xh" y1="${T}" y2="${H-B}" x1="-10" x2="-10" style="display:none"/>${series.map((s,i)=>`<circle r="3.5" data-i="${i}" style="fill:var(${s.c});stroke:var(--panel);stroke-width:2;display:none"/>`).join("")}</svg><div class="tip"></div></div>`;
  CH[id]={pts,series,fmt,X,Y,L,R,W};
  if(lastMM){const c=el.querySelector(".chart");if(c&&c.matches(":hover"))chartHover({target:c.querySelector("svg"),clientX:lastMM.clientX,clientY:lastMM.clientY})}
}
function fmtTxt(h){const d=document.createElement("div");d.innerHTML=h;return esc(d.textContent)}
let lastMM=null;
function chartHover(e){
  const c=e.target.closest&&e.target.closest(".chart");
  document.querySelectorAll(".chart.hover").forEach(o=>{if(o!==c){o.classList.remove("hover");o.querySelector(".tip").style.display="none";o.querySelector(".xh").style.display="none";o.querySelectorAll("circle").forEach(x=>x.style.display="none")}});
  if(!c)return;const d=CH[c.dataset.ch];if(!d)return;
  const svg=c.querySelector("svg"),rc=svg.getBoundingClientRect(),x=e.clientX-rc.left;
  if(x<d.L||x>d.W-d.R)return;
  let bi=0,bd=1e18;d.pts.forEach((p,i)=>{const dd=Math.abs(d.X(p.ts_ms)-x);if(dd<bd){bd=dd;bi=i}});
  const p=d.pts[bi],px=d.X(p.ts_ms);c.classList.add("hover");
  const xh=c.querySelector(".xh");xh.setAttribute("x1",px);xh.setAttribute("x2",px);xh.style.display="";
  c.querySelectorAll("circle").forEach(ci=>{const s=d.series[+ci.dataset.i];ci.setAttribute("cx",px);ci.setAttribute("cy",d.Y(+s.get(p)));ci.style.display=""});
  const tip=c.querySelector(".tip");tip.innerHTML=`<div class="faint">${esc(hhmmss(p.ts_ms))}</div>${d.series.map(s=>`<div><i style="display:inline-block;width:10px;height:2px;background:var(${s.c});vertical-align:middle;margin-right:5px"></i>${esc(s.label)}: <b>${d.fmt(+s.get(p))}</b></div>`).join("")}`;
  tip.style.display="block";const tw=tip.offsetWidth;tip.style.left=Math.min(Math.max(0,px+12),rc.width-tw)+"px";tip.style.top="8px";
}
document.addEventListener("mousemove",e=>{lastMM={clientX:e.clientX,clientY:e.clientY};chartHover(e)});

/* ================================================================ session & shell */
const VIEWS={};
const NAV=[["overview","Overview",["metrics.read"]],["cluster","Cluster & Nodes",["cluster.read","node.read"]],["resources","Resources",["metrics.read","node.read"]],["services","Services",["service.read"]],
  ["messaging","Messaging",["messaging.read","metrics.read"]],["cache","Cache",["cache.read","cache.write"]],["logs","Logs",["logs.read"]],["alerts","Alerts",["alerts.read"]],
  ["diagnostics","Diagnostics",["diagnostics.run"]],["access","Access",[]],["config","Configuration",["config.read"]]];
let cur=null,pollT=null,lastUpd=0,navCnt=0;
function showLogin(msg,err){
  stopPolling();closeDrawer();if(dlg.open)dlg.close();if(sdlg.open)sdlg.close();
  $("#app").classList.remove("on");$("#login").classList.add("on");
  $("#loginMsg").innerHTML=(msg?`<div class="note" role="alert">${esc(msg)}</div>`:"")+(err?errHtml(err):"");
  $("#noAuthLink").style.display=anonOk?"":"none";
  $("#tokIn").value="";$("#tokIn").focus();
}
function setToken(t){token=!!t}
function sessionLost(m){if(!me)return;setToken(false);me=null;showLogin("You were signed out: "+m+". Sign in again with a valid token.")}
$("#loginForm").onsubmit=async e=>{
  e.preventDefault();const v=$("#tokIn").value.trim();
  if(!/^(rsx_[0-9a-f]{16}_\S+|eyJ[\w-]+\.[\w-]+\.[\w-]+)$/.test(v)){$("#loginMsg").innerHTML=`<div class="errbox" role="alert">That does not look like an RStratix access token. Tokens have the form <code>rsx_&lt;16 hex&gt;_&lt;secret&gt;</code>. A JWT of the identity provider is accepted as well when the node has one configured.</div>`;return}
  try{await api("POST","/api/v1/session",{token:v,remember:$("#remIn").checked},{noRedirect:true});$("#tokIn").value="";
    setToken(true);me=await get("/api/v1/whoami",{noRedirect:true});enter()}
  catch(err){$("#tokIn").value="";$("#loginMsg").innerHTML=errHtml(err)}
};
$("#noAuthBtn").onclick=async()=>{setToken(false);try{me=await get("/api/v1/whoami",{noRedirect:true});enter()}catch(e){$("#loginMsg").innerHTML=errHtml(e)}};
$("#logoutBtn").onclick=async()=>{const had=token;if(had)try{await api("DELETE","/api/v1/session",undefined,{noRedirect:true})}catch(e){}
  setToken(false);me=null;NODES=[];ACTIVE_INC=[];showLogin(had?"You have been logged out.":null)};
async function boot(){
  if(legacyTok){try{await api("POST","/api/v1/session",{token:legacyTok},{noRedirect:true})}catch(e){}legacyTok=null}
  try{await get("/api/v1/session",{noRedirect:true});setToken(true);me=await get("/api/v1/whoami",{noRedirect:true});return enter()}
  catch(e){setToken(false);if(e.status&&e.status!==401&&e.status!==403&&e.status!==400)return showLogin(null,e)}
  try{const w=await get("/api/v1/whoami",{noRedirect:true});anonOk=true;
    if(w.auth_required===false){me=w;return enter()}
  }catch(e){if(e.status&&e.status!==401&&e.status!==403)return showLogin(null,e)}
  showLogin(null);
}
function enter(){
  $("#login").classList.remove("on");$("#app").classList.add("on");
  const b=$("#banner");
  if(me.auth_required===false){b.style.display="";b.textContent="Authentication is disabled on this node (auth_required=false). Anyone who can reach this port has full administrative access. Enable auth_required and use access tokens in production."}
  else if(!token){b.style.display="";b.textContent="You are using anonymous access without a token. Actions are limited to the anonymous principal's permissions."}
  else b.style.display="none";
  $("#clusterName").textContent=`${me.cluster||""} · ${me.node_id||""}`;
  $("#who").innerHTML=`<span>Signed in as <b>${esc(me.name||"anonymous")}</b></span><span>${tags(me.roles)}</span>${me.token_id?`<span class="mono faint" title="token id">${esc(me.token_id)}</span>`:""}`;
  $("#logoutBtn").textContent=token?"Log out":"Sign in";
  renderNav();
  if(MON===null)fetch("/metrics",{headers:{"X-RStratix-Session":"1"},cache:"no-store",credentials:"same-origin"})
    .then(r=>{MON=r.status!==404;renderNav()}).catch(()=>{});
  if(canAny("node.read"))get("/api/v1/nodes").then(n=>{NODES=n}).catch(()=>{});
  route();
}
function renderNav(){
  $("#nav").innerHTML=NAV.map(([k,l,cs])=>{const ok=!cs.length||canAny(...cs);
    return `<a href="#/${k}" data-k="${k}" class="${k===cur?"on":""} ${ok?"":"off"}"${k===cur?' aria-current="page"':""}${ok?"":` title="Requires ${esc(cs.join(" or "))}"`}>${esc(l)}${k==="alerts"&&ACTIVE_INC.length?`<span class="cnt" title="active incidents">${ACTIVE_INC.length}</span>`:""}</a>`}).join("")+
    `<div class="foot">Refreshes every 2.5 s while this tab is visible.<br>${MON===false
      ?`<span title="sudo rstratix component install monitoring &amp;&amp; sudo rstratix restart">Prometheus /metrics: monitoring not enabled</span>`
      :`<a href="/metrics">Prometheus /metrics</a>`}</div>`;
}
function route(){
  if(!me)return;
  let k=(location.hash.match(/^#\/(\w+)/)||[])[1];if(!VIEWS[k])k="overview";
  if(k!==cur){cur=k;gen++;closeDrawer();const v=VIEWS[k];
    $("#main").innerHTML=`<div class="vh"><h2>${esc(NAV.find(n=>n[0]===k)[1])}</h2><span class="sp"></span><span class="upd" id="upd"></span></div><div id="vbody"></div>`;
    window.scrollTo(0,0);setTimeout(navReveal);
    const need=NAV.find(n=>n[0]===k)[2];
    if(need.length&&!canAny(...need)){$("#vbody").innerHTML=needHtml(need.join(" or "));renderNav();return}
    renderNav();const g=gen;
    Promise.resolve().then(()=>v.mount($("#vbody"))).catch(e=>{$("#vbody").innerHTML=errHtml(e)}).then(()=>{if(g===gen)refreshNow()});
    return;
  }
  refreshNow();
}
window.addEventListener("hashchange",route);
function stopPolling(){clearTimeout(pollT);pollT=null;gen++}
async function refreshNow(){clearTimeout(pollT);await tick()}
let ticking=false;
async function tick(){
  clearTimeout(pollT);if(!me||document.hidden)return;
  if(ticking){pollT=setTimeout(tick,300);return}
  ticking=true;const g=gen,v=VIEWS[cur];
  try{
    const jobs=[];
    if(v&&v.poll)jobs.push(v.poll());
    if(drawerFn)jobs.push(refreshDrawer());
    if(can("alerts.read"))jobs.push(get("/api/v1/alerts").then(a=>{ACTIVE_INC=a.filter(i=>i.status!=="resolved");INC_ERR=null},e=>{INC_ERR=e}));
    await Promise.allSettled(jobs);
    if(g===gen){lastUpd=Date.now();const u=$("#upd");if(u)u.textContent="updated "+hhmmss(lastUpd);
      if(ACTIVE_INC.length!==navCnt){navCnt=ACTIVE_INC.length;renderNav()}}
  }finally{ticking=false;
    if(me&&!document.hidden&&g===gen){const iv=v&&v.interval!==undefined?v.interval:2500;pollT=setTimeout(tick,iv||2500)}}
}
document.addEventListener("visibilitychange",()=>{if(document.hidden)clearTimeout(pollT);else if(me)refreshNow()});
/* narrow screens: the section menu is one row that scrolls sideways; keep the current section in view */
function navReveal(){const n=$("#nav"),a=n&&n.querySelector("a.on");if(a&&n.scrollWidth>n.clientWidth)n.scrollLeft+=a.getBoundingClientRect().left-n.getBoundingClientRect().left-(n.clientWidth-a.offsetWidth)/2}
/* back to top, shown once the page is scrolled down */
const toTop=$("#totop");
window.addEventListener("scroll",()=>{toTop.hidden=!(me&&window.scrollY>600)},{passive:true});
toTop.onclick=()=>{window.scrollTo({top:0,behavior:"smooth"});$("#main").focus({preventScroll:true})};
/* delegated actions: data-act="name" */
const ACT={};
document.addEventListener("click",e=>{const t=e.target.closest("[data-act]");if(!t)return;const f=ACT[t.dataset.act];if(f){e.preventDefault();e.stopPropagation();f(t.dataset,t)}});
document.addEventListener("keydown",e=>{if(e.key==="Enter"&&e.target.matches("tr[data-act]")){const f=ACT[e.target.dataset.act];if(f){e.preventDefault();f(e.target.dataset,e.target)}}});
const rowAct=(a,data)=>` class="click" tabindex="0" data-act="${a}"${Object.entries(data).map(([k,v])=>` data-${k}="${esc(v)}"`).join("")}`;
function nodeOptions(withAll){const o=[];if(withAll)o.push(["all","All nodes (cluster-wide)"]);
  const ids=NODES.length?NODES.map(n=>n.node_id):[me.node_id];ids.forEach(i=>o.push([i,i+(i===me.node_id?" (this node)":"")]));return o}
async function ensureNodes(){if(!NODES.length&&can("node.read")){try{NODES=await get("/api/v1/nodes")}catch(e){}}}
const nq=n=>n&&n!==me.node_id?"?node="+enc(n):"";

/* ================================================================ Overview */
let HIST={t:0,pts:[]};
function m(label,v,c=""){return `<div class="m"><b class="${c}">${v}</b><span>${esc(label)}</span></div>`}
const bad=v=>isNum(v)&&v>0?"vbad":"",warnc=v=>isNum(v)&&v>0?"vwarn":"";
function incStrip(){
  if(!can("alerts.read"))return "";
  if(INC_ERR)return errHtml(INC_ERR);
  if(!ACTIVE_INC.length)return `<div class="inc" style="border-left-color:var(--ok)">${pill("ok")}<span class="msg">No active incidents.</span></div>`;
  return ACTIVE_INC.slice(0,8).map(i=>`<div class="inc ${esc(i.severity)}">${pill(i.severity)}${pill(i.status,"plain")}<span class="msg" title="${esc(i.message)}">${esc(i.message)}</span><span class="faint small nw">${esc(i.node)} &middot; ${esc(ago(i.started_at))}</span>${btn("Details","incident",{id:i.id})}</div>`).join("")+
    (ACTIVE_INC.length>8?`<div class="small muted">${ACTIVE_INC.length-8} more in <a href="#/alerts">Alerts</a></div>`:"");
}
VIEWS.overview={
  mount(el){HIST={t:0,pts:[]};
    el.innerHTML=`<div class="strip" id="ov-inc"></div><div id="ov-kpi"></div>
    <div class="grid g2">
     <div class="card"><h3>Message throughput</h3><div id="ch-msg"></div></div>
     <div class="card"><h3>Publish latency p99</h3><div id="ch-lat"></div></div>
     <div class="card"><h3>Process CPU</h3><div id="ch-cpu"></div></div>
     <div class="card"><h3>Process memory (% of limit)</h3><div id="ch-mem"></div></div>
     <div class="card"><h3>Network</h3><div id="ch-net"></div></div>
     <div class="card"><h3>Queue depth</h3><div id="ch-q"></div></div>
    </div><div id="ov-histerr"></div><div id="ov-lat"></div>`},
  async poll(){
    const el=$("#ov-inc");if(el)el.innerHTML=incStrip();
    let o=null;
    await fill("ov-kpi",async()=>{o=await get("/api/v1/metrics/overview");return kpis(o)});
    if(o)await fill("ov-lat",async()=>latency(o));
    try{
      if(!HIST.pts.length||Date.now()-HIST.t>60000){HIST={t:Date.now(),pts:await op("metrics.history",{points:150})}}
      else if(o&&o.ts_ms>HIST.pts[HIST.pts.length-1].ts_ms){HIST.pts.push(o);if(HIST.pts.length>150)HIST.pts.shift()}
      $("#ov-histerr").innerHTML="";
    }catch(e){if($("#ov-histerr"))$("#ov-histerr").innerHTML=errHtml(e)}
    const P=HIST.pts;
    chart("ch-msg",P,[{label:"published/s",c:"--s1",get:p=>p.messages&&p.messages.published_ps},{label:"consumed/s",c:"--s2",get:p=>p.messages&&p.messages.consumed_ps}],rate);
    chart("ch-lat",P,[{label:"publish p99",c:"--s1",get:p=>p.latency&&p.latency.publish&&p.latency.publish.p99_ms}],ms);
    chart("ch-cpu",P,[{label:"process CPU",c:"--s1",get:p=>p.process&&p.process.cpu_pct}],v=>pct(v));
    chart("ch-mem",P,[{label:"memory",c:"--s1",get:p=>p.memory_pct}],v=>pct(v,2));
    chart("ch-net",P,[{label:"in",c:"--s1",get:p=>p.network&&p.network.in_bps},{label:"out",c:"--s2",get:p=>p.network&&p.network.out_bps}],bps);
    chart("ch-q",P,[{label:"depth",c:"--s1",get:p=>p.queues&&p.queues.depth},{label:"unacked",c:"--s2",get:p=>p.queues&&p.queues.unacked}],v=>num(v));
  }};
function kpis(o){
  const M=o.messages||{},L=o.latency||{},C=o.connections||{},Q=o.queues||{},T=o.tasks||{},W=o.workers||{},S=o.streams||{},E=o.errors||{},V=o.services||{},K=o.cluster||{},PR=o.process||{},SY=o.system||{},D=o.disk||{};
  return `<div class="kpis">
  <div class="kpi"><h4>Messages per second</h4><div class="row">${m("published",rate(M.published_ps))}${m("consumed",rate(M.consumed_ps))}${m("acked",rate(M.acked_ps))}${m("failed",rate(M.failed_ps),bad(M.failed_ps))}</div>
   <div class="sub">Totals: ${num(M.published_total)} published &middot; ${num(M.consumed_total)} consumed &middot; ${num(M.acked_total)} acked &middot; ${num(M.failed_total)} failed &middot; ${num(M.dead_lettered_total)} dead-lettered</div></div>
  <div class="kpi"><h4>Connections</h4><div class="row">${m("active",num(C.active))}${m("idle",num(C.idle))}${m("rejected/s",rate(C.rejected_ps),warnc(C.rejected_ps))}</div>
   <div class="sub">${num(C.open)} open &middot; ${num(C.rejected_total)} rejected total &middot; ${num(C.opened_total)} opened total</div></div>
  <div class="kpi"><h4>Queues</h4><div class="row">${m("queues",num(Q.count))}${m("depth",num(Q.depth))}${m("unacked",num(Q.unacked))}${m("delayed",num(Q.delayed))}</div><div class="sub">${bytes(Q.bytes)} stored</div></div>
  <div class="kpi"><h4>Tasks</h4><div class="row">${m("pending",num(T.pending))}${m("running",num(T.running))}${m("completed",num(T.completed))}${m("failed",num(T.failed),bad(T.failed))}</div><div class="sub">${num(T.delayed)} delayed</div></div>
  <div class="kpi"><h4>Workers</h4><div class="row">${m("active",num(W.active))}${m("idle",num(W.idle))}${m("busy",num(W.busy))}${m("failing",num(W.failing),bad(W.failing))}${m("disconn.",num(W.disconnected),warnc(W.disconnected))}</div></div>
  <div class="kpi"><h4>Streams</h4><div class="row">${m("streams",num(S.count))}${m("partitions",num(S.partitions))}${m("messages",compact(S.messages))}${m("size",bytes(S.bytes))}</div></div>
  <div class="kpi"><h4>Errors</h4><div class="row">${m("errors",num(E.total),bad(E.total))}${m("errors/s",rate(E.per_s),bad(E.per_s))}${m("warnings",num(E.warnings_total))}${m("log dropped",num(E.log_dropped),warnc(E.log_dropped))}</div></div>
  <div class="kpi"><h4>Services</h4><div class="row">${m("running",num(V.running))}${m("failed",num(V.failed),bad(V.failed))}${m("unhealthy",num(V.unhealthy),warnc(V.unhealthy))}${m("stopped",num(V.stopped))}</div></div>
  <div class="kpi"><h4>Cluster</h4><div class="row">${m("alive",num(K.alive))}${m("suspect",num(K.suspect),warnc(K.suspect))}${m("dead",num(K.dead),bad(K.dead))}</div><div class="sub">${num(K.members)} members &middot; coordinator ${esc(K.coordinator||"–")}</div></div>
  <div class="kpi"><h4>Node resources</h4><div class="row">${m("CPU",pct(PR.cpu_pct))}${m("memory",pct(o.memory_pct,2))}${m("disk used",pct(D.used_pct))}</div><div class="sub">RSS ${bytes(PR.rss_bytes)} &middot; ${num(PR.threads)} threads &middot; host CPU ${pct(SY.cpu_pct)} &middot; load ${isNum(SY.load1)?SY.load1.toFixed(2):"–"} &middot; up ${dur(o.uptime_s)}</div></div>
  </div>`}
function latency(o){const L=o.latency||{};const lat=["publish","delivery","processing"].filter(k=>L[k]);
  return `<div class="card"><h3>Latency <span class="faint small" style="font-weight:400">node ${esc(o.node)} &middot; sample ${esc(hhmmss(o.ts_ms))}</span></h3>${table([["Path",r=>esc(r)],["Samples",r=>num(L[r].count),"n"],["Average",r=>ms(L[r].avg_ms),"n"],["p50",r=>ms(L[r].p50_ms),"n"],["p95",r=>ms(L[r].p95_ms),"n"],["p99",r=>ms(L[r].p99_ms),"n"],["p99.9",r=>ms(L[r].p999_ms),"n"],["p99.99",r=>ms(L[r].p9999_ms),"n"]],lat)}</div>`;
}
ACT.incident=d=>openIncident(d.id);

/* ================================================================ Cluster & nodes */
VIEWS.cluster={
  mount(el){el.innerHTML=`<div class="card"><h3>Cluster status</h3><div id="cl-st"></div></div>
   <div class="card"><h3>Nodes</h3><div id="cl-nodes"></div></div>
   <div class="card"><h3>Membership history</h3><div id="cl-ev"></div></div>`},
  async poll(){await settle(
    fill("cl-st",async()=>{if(!can("cluster.read"))return needHtml("cluster.read");const s=await get("/api/v1/cluster");
      return `<div class="grid g3"><div>${kv(null,[["Cluster",esc(s.cluster_name)],["Mode",esc(s.mode)],["Health",pill(s.health)],["Members",num(s.members)],["States",Object.entries(s.states||{}).map(([k,v])=>pill(`${k}: ${v}`,cls(k))).join(" ")]])}</div>
       <div>${kv(null,[["This node",esc(s.self)],["Coordinator",esc(s.coordinator)],["Self URL",`<code>${esc(s.self_url)}</code>`],["Membership consistent",s.membership_consistent?pill("yes","ok"):pill("no","bad")],["View hash",`<code>${esc(s.view_hash)}</code>`]])}</div>
       <div>${kv(null,[["Replication",esc(s.replication)]])}</div></div>`}),
    fill("cl-nodes",async()=>{if(!can("node.read"))return needHtml("node.read");const n=await get("/api/v1/nodes");NODES=n;return nodesTable(n)}),
    fill("cl-ev",async()=>{if(!can("cluster.read"))return needHtml("cluster.read");const ev=await get("/api/v1/cluster/events?limit=200");ev.sort((a,b)=>b.ts_ms-a.ts_ms);
      return table([["Time",e=>ts(e.ts_ms),"nw"],["Node",e=>esc(e.node_id)],["Event",e=>pill(e.event)],["Detail",e=>esc(e.detail)]],ev,{max:420,empty:"No membership changes recorded since this node started."})}))}};
function nodesTable(n){
  return table([["Node",r=>`<b>${esc(r.node_id)}</b>${r.is_self?` <span class="tag">this node</span>`:""}`],["State",r=>pill(r.state)+(r.draining&&r.state!=="draining"?" "+pill("draining"):"")],["Role",r=>esc(r.role)],
   ["Host",r=>esc(r.summary&&r.summary.hostname)],["URL",r=>`<code>${esc(r.url)}</code>`],["Version",r=>esc(r.version)],["Uptime",r=>dur(r.summary&&r.summary.uptime_s),"n nw"],
   ["CPU",r=>pct(r.summary&&r.summary.cpu_pct),"n"],["Mem",r=>pct(r.summary&&r.summary.memory_pct,2),"n"],["Disk",r=>pct(r.summary&&r.summary.disk_used_pct),"n"],
   ["Conns",r=>num(r.summary&&r.summary.connections),"n"],["Msg/s in / out",r=>`${rate(r.summary&&r.summary.published_ps)} / ${rate(r.summary&&r.summary.consumed_ps)}`,"n nw"],
   ["Heartbeat",r=>`<span class="${r.heartbeat_age_ms>5000?"vwarn":""}">${durMs(r.heartbeat_age_ms)} ago</span>`,"n nw"],
   ["Last error",r=>r.last_error?`<span class="vbad">${esc(r.last_error)}</span>`:`<span class="faint">&ndash;</span>`],
   ["",r=>btn("Details","node",{id:r.node_id})+(can("node.write")?(r.draining||r.state==="draining"?btn("Undrain","nodeAct",{id:r.node_id,a:"undrain"}):btn("Drain","nodeAct",{id:r.node_id,a:"drain"},"danger")):"")+
     (can("cluster.write")&&!r.is_self?btn("Remove","nodeAct",{id:r.node_id,a:"remove"},"danger"):""),"acts"]],n,{empty:"No members."})}
ACT.node=d=>openDrawer("Node "+d.id,async()=>{
  const n=await get("/api/v1/nodes/"+enc(d.id));const M=n.metrics||{},MM=M.messages||{};
  const svcs=Object.entries(n.services||{});
  return `<section>${kv(null,[["State",pill(n.state)+(n.draining?" "+pill("draining"):"")],["Role",esc(n.role)],["Cluster",esc(n.cluster)],["Version",esc(n.version)],["Hostname",esc(n.hostname)],["Kernel",esc(n.kernel)],["PID",esc(n.pid)],
    ["URL",`<code>${esc(n.url)}</code>`],["Ports",`tcp ${num(n.tcp_port)} &middot; http ${num(n.http_port)}`],["Started",ts(n.started_at)],["Uptime",dur(n.uptime_s)],
    ["Previous shutdown",n.unclean_previous_shutdown?pill("unclean","warn"):pill("clean","ok")]])}</section>
   <section><h3>Resources</h3>${kv(null,[["CPUs",num(n.cpus)],["Load",(n.load||[]).map(x=>x.toFixed(2)).join(" / ")],["Process CPU",pct(M.process&&M.process.cpu_pct)],["RSS",bytes(n.rss_bytes)],["Memory",`${bytes(n.mem_total-n.mem_available)} used of ${bytes(n.mem_total)}`],
    ["Disk",`${pct(n.disk_used_pct)} used, ${bytes(n.disk_available)} free of ${bytes(n.disk_total)}`],["Threads",num(n.threads)],["File descriptors",`${num(n.open_fds)} of ${num(n.fd_limit)}`],
    ["Messages/s",`${rate(MM.published_ps)} published, ${rate(MM.consumed_ps)} consumed, ${rate(MM.acked_ps)} acked`]])}</section>
   <section><h3>Services</h3>${svcs.length?svcs.map(([k,v])=>`<span class="tag">${esc(k)} ${pill(v)}</span>`).join(" "):"<span class='faint'>none</span>"}</section>
   <section><h3>Open connections (${(n.connections||[]).length})</h3>${connTable(n.connections||[],false)}</section>
   <section><details data-k="nodecfg"><summary>Effective configuration</summary>${kv(n.config||{})}</details></section>`});
ACT.nodeAct=async d=>{
  const txt={drain:`Drain node <b>${esc(d.id)}</b>? It stops accepting new work and reports not-ready to load balancers until undrained.`,undrain:`Return node <b>${esc(d.id)}</b> to service?`,
    remove:`Remove node <b>${esc(d.id)}</b> from the cluster membership? Use this for nodes that were decommissioned or are permanently dead.`}[d.a];
  if(!await confirmDo(d.a[0].toUpperCase()+d.a.slice(1)+" node",txt,d.a[0].toUpperCase()+d.a.slice(1),d.a!=="undrain"))return;
  act(()=>post(`/api/v1/nodes/${enc(d.id)}/${d.a}`),`Node ${d.id}: ${d.a} requested`)};

/* ================================================================ Services */
let SV={node:""};
VIEWS.services={
  async mount(el){SV.node=me.node_id;await ensureNodes();
    el.innerHTML=`<div class="filters"><label>Node<select id="sv-node">${sel(nodeOptions(false),SV.node)}</select></label></div>
     <div id="sv-list"></div><div class="card" style="margin-top:14px"><h3>Service events</h3><div id="sv-ev"></div></div>`;
    $("#sv-node").onchange=e=>{SV.node=e.target.value;$("#sv-list").innerHTML="";refreshNow()}},
  async poll(){await settle(
    fill("sv-list",async()=>svcTable(await get("/api/v1/services"+nq(SV.node)))),
    fill("sv-ev",async()=>{const ev=await get("/api/v1/services/events"+nq(SV.node));ev.sort((a,b)=>b.ts_ms-a.ts_ms);
      return table([["Time",e=>ts(e.ts_ms),"nw"],["Service",e=>esc(e.service)],["Event",e=>pill(e.event)],["Actor",e=>esc(e.actor)],["Detail",e=>esc(e.detail)]],ev,{max:380,empty:"No service events."})}))}};
function svcActions(s,node,compact){
  if(!can("service.control"))return "";const st=s.status,o={name:s.name,node};let h="";
  if(st==="disabled")h+=btn("Enable","svc",{...o,a:"enable"});
  else{
    if(st==="stopped"||st==="failed")h+=btn("Start","svc",{...o,a:"start"});
    if(st==="failed"||!s.healthy)h+=btn("Recover","svc",{...o,a:"recover"});
    if(s.stoppable!==false&&(st==="running"||st==="starting"))h+=btn("Restart","svc",{...o,a:"restart"},"danger")+btn("Stop","svc",{...o,a:"stop"},"danger");
    if(s.stoppable!==false&&!compact)h+=btn("Disable","svc",{...o,a:"disable"},"danger");
  }
  return h}
function svcTable(list){
  return table([["Service",s=>`<b title="${esc(s.description)}">${esc(s.name)}</b>`],["Type",s=>esc(s.type)],["Status",s=>pill(s.status)],
    ["Health",s=>`${pill(s.healthy?"healthy":"unhealthy")}<div class="small muted">${esc(s.health_detail)}</div>`],["PID",s=>esc(s.pid),"n"],
    ["Threads",s=>num((s.threads||[]).length),"n"],["CPU",s=>pct(s.cpu_pct),"n"],["Restarts",s=>`<span class="${s.restarts?"vwarn":""}">${num(s.restarts)}</span>`,"n"],
    ["Started",s=>ts(s.started_at,{none:"not started"})],["Heartbeat",s=>s.last_heartbeat?`${durMs(Date.now()-s.last_heartbeat)} ago<div class="faint small">every ${durMs(s.heartbeat_interval_ms)}</div>`:"&ndash;","nw"],
    ["Last error",s=>s.last_error?`<span class="vbad">${esc(s.last_error)}</span><div class="faint small">${esc(ago(s.last_error_at))}</div>`:`<span class="faint">&ndash;</span>`],
    ["Depends on",s=>tags(s.dependencies)],
    ["",s=>btn("Details","svcInfo",{name:s.name,node:s.node||SV.node})+svcActions(s,s.node||SV.node,true),"acts"]],list)}
ACT.svcInfo=d=>openDrawer(`Service ${d.name} on ${d.node}`,async()=>{
  const s=await get(`/api/v1/services/${enc(d.name)}`+nq(d.node));
  return `<section><div class="btnrow">${svcActions(s,d.node)}</div>${kv(null,[["Status",pill(s.status)],["Health",pill(s.healthy?"healthy":"unhealthy")+" "+esc(s.health_detail)],["Type",esc(s.type)],["Description",esc(s.description)],
   ["PID",esc(s.pid)],["Started",ts(s.started_at,{none:"not started"})],["Stopped",ts(s.stopped_at,{none:"–"})],["Restarts",num(s.restarts)],["Restart policy",esc(s.restart_policy)],
   ["Heartbeat",`${s.last_heartbeat?esc(ago(s.last_heartbeat)):"never"} (interval ${durMs(s.heartbeat_interval_ms)})`],["CPU",pct(s.cpu_pct)],
   ["Last error",s.last_error?`<span class="vbad">${esc(s.last_error)}</span> ${ts(s.last_error_at)}`:"none"],["Stoppable",s.stoppable===false?"no: "+esc(s.stop_note||""):"yes"],
   ["Depends on",tags(s.dependencies)],["Required by",tags(s.dependents)]])}</section>
   <section><h3>Threads</h3>${table([["TID",t=>esc(t.tid),"n"],["Name",t=>esc(t.name)],["State",t=>esc(t.state)],["CPU seconds",t=>num(t.cpu_seconds,2),"n"]],(s.threads||[]).map(t=>typeof t==="object"?t:{tid:t}),{empty:"This service runs on shared threads."})}</section>
   <section><h3>Configuration</h3>${kv(s.config||{})}</section>
   <section><h3>Details</h3>${anyHtml(s.details)}</section>
   <section><h3>Recent warnings and errors</h3>${logRows(s.recent_problems||[],"No warnings or errors logged by this service.")}</section>
   <section><h3>Events</h3>${table([["Time",e=>ts(e.ts_ms),"nw"],["Event",e=>pill(e.event)],["Actor",e=>esc(e.actor)],["Detail",e=>esc(e.detail)]],(s.events||[]).slice().reverse(),{empty:"No events."})}</section>`});
ACT.svc=async d=>{
  const what={start:"Start",stop:"Stop",restart:"Restart",enable:"Enable",disable:"Disable",recover:"Recover"}[d.a];
  const conseq={stop:"Clients depending on it will be affected until it is started again.",restart:"It is briefly unavailable while restarting.",disable:"It is stopped and will not be started by the supervisor until enabled.",
    start:"",enable:"",recover:"The failed service is restarted."}[d.a];
  const r=await ask({title:`${what} service`,body:`<p style="margin:0">${what} <b>${esc(d.name)}</b> on node <b>${esc(d.node)}</b>? ${esc(conseq)}</p>`,
    fields:d.a==="stop"?[{name:"cascade",type:"checkbox",label:"Also stop the services that depend on it (cascade)"}]:[],ok:what,danger:["stop","restart","disable"].includes(d.a)});
  if(!r)return;
  if(d.a==="stop"&&r.cascade)act(()=>op("service.stop",{name:d.name,node:d.node,cascade:true}),`${d.name}: stop (cascade) requested`);
  else act(()=>post(`/api/v1/services/${enc(d.name)}/${d.a}`+nq(d.node)),`${d.name}: ${d.a} requested`)};

/* ================================================================ Messaging */
let MG={tab:"queues",cstate:"",closed:false};
const MG_TABS=[["queues","Queues"],["topics","Streams / Topics"],["partitions","Partitions"],["consumers","Consumers"],["groups","Consumer groups"],["connections","Connections"]];
VIEWS.messaging={
  mount(el){el.innerHTML=`<div class="tabs" role="tablist">${MG_TABS.map(([k,l])=>`<button type="button" role="tab" data-act="mgTab" data-t="${k}" aria-selected="${k===MG.tab}" class="${k===MG.tab?"on":""}">${l}</button>`).join("")}</div><div id="mg-ctl"></div><div id="mg-body"></div>`;mgCtl()},
  async poll(){const t=MG.tab;await fill("mg-body",async()=>{
    if(t==="connections"){if(!can("metrics.read"))return needHtml("metrics.read")}else if(!can("messaging.read"))return needHtml("messaging.read");
    if(t==="queues")return table([["Queue",q=>`<b>${esc(q.config.name)}</b>${q.config.durable?"":` <span class="tag">transient</span>`}`],["Ready",q=>num(q.ready),"n"],["Delayed",q=>num(q.delayed),"n"],["Unacked",q=>num(q.unacked),"n"],
      ["Consumers",q=>num(q.consumers),"n"],["Published",q=>num(q.published),"n"],["Delivered",q=>num(q.delivered),"n"],["Acked",q=>num(q.acked),"n"],["Redelivered",q=>num(q.redelivered),"n"],
      ["Dead-lettered",q=>`<span class="${q.dead_lettered?"vwarn":""}">${num(q.dead_lettered)}</span>`,"n"],["Expired",q=>num(q.expired),"n"],["Dropped",q=>`<span class="${q.dropped?"vwarn":""}">${num(q.dropped)}</span>`,"n"],["Size",q=>bytes(q.bytes),"n"],
      ["Oldest ready",q=>q.ready?durMs(q.oldest_ready_age_ms):"&ndash;","n"]],await get("/api/v1/queues"),{row:q=>rowAct("queue",{name:q.config.name}),empty:"No queues. Create one with <code>rsxctl queue create &lt;name&gt;</code>."});
    if(t==="topics")return table([["Stream",s=>`<b>${esc(s.name)}</b>`],["Subjects",s=>tags(s.subjects)],["Partitions",s=>num(s.partitions),"n"],["Messages",s=>num(s.messages),"n"],["Size",s=>bytes(s.bytes),"n"],
)HTML"
R"HTML(      ["Retention",s=>esc(s.retention)],["Max age",s=>s.retention_ms?durMs(s.retention_ms):"unlimited","n"],["Max size",s=>s.retention_bytes?bytes(s.retention_bytes):"unlimited","n"],["Compacted",s=>yn(s.compact)],["Storage",s=>esc(s.storage)],["Replicas",s=>num(s.replication_factor),"n"]],
      await get("/api/v1/topics"),{row:s=>rowAct("topic",{name:s.name}),empty:"No streams."});
    if(t==="partitions")return table([["Partition",p=>`<code>${esc(p.id)}</code>`],["Stream",p=>esc(p.stream)],["#",p=>num(p.partition),"n"],["Start offset",p=>num(p.start_offset),"n"],["End offset",p=>num(p.end_offset),"n"],
      ["Messages",p=>num(p.messages),"n"],["Size",p=>bytes(p.bytes),"n"],["Leader",p=>esc(p.leader)],["Replicas",p=>tags(p.replicas)],["In sync",p=>tags(p.in_sync_replicas)],
      ["Group lag",p=>(p.consumer_groups||[]).length?p.consumer_groups.map(g=>`<span class="tag">${esc(g.group)}: ${num(g.lag)} behind</span>`).join(""):`<span class="faint">&ndash;</span>`]],await get("/api/v1/partitions"),{empty:"No stream partitions."});
    if(t==="consumers"){let a=await get("/api/v1/consumers");const counts={};a.forEach(c=>counts[c.state]=(counts[c.state]||0)+1);
      if(MG.cstate)a=a.filter(c=>c.state===MG.cstate);
      return `<div class="small muted" style="margin-bottom:6px">${Object.entries(counts).map(([k,v])=>pill(`${k}: ${v}`,cls(k))).join(" ")||""}</div>`+
      table([["Consumer",c=>`<code>${esc(c.id)}</code>`],["Kind",c=>esc(c.kind)],["Target",c=>esc(c.queue||c.group||c.subject||"")],["State",c=>pill(c.state)],["Principal",c=>esc(c.principal)],["Client",c=>esc(c.client_id)],["Remote",c=>esc(c.remote)],
       ["Prefetch / in flight",c=>c.prefetch!==undefined?`${num(c.prefetch)} / ${num(c.in_flight)}`:"&ndash;","n"],["Delivered",c=>num(c.delivered),"n"],["Acked",c=>num(c.acked),"n"],["Nacked",c=>num(c.nacked),"n"],["Timeouts",c=>`<span class="${c.timeouts?"vwarn":""}">${num(c.timeouts)}</span>`,"n"],
       ["Last delivery",c=>ts(c.last_delivery_at)]],a,{empty:"No consumers"+(MG.cstate?" in state "+esc(MG.cstate):"")+"."})}
    if(t==="groups")return table([["Group",g=>`<b>${esc(g.group)}</b>`],["Members",g=>num(g.members),"n"],["Generation",g=>num(g.generation),"n"]],await get("/api/v1/groups"),{row:g=>rowAct("group",{name:g.group}),empty:"No consumer groups."});
    if(t==="connections"){let a=await get("/api/v1/connections");if(!MG.closed)a=a.filter(c=>c.state!=="closed");a.sort((x,y)=>y.connected_at-x.connected_at);return connTable(a,true)}
  })}};
function mgCtl(){const c=$("#mg-ctl");if(!c)return;
  c.innerHTML=MG.tab==="consumers"?`<div class="filters"><label>State<select id="mg-cs">${sel([["","all"],"active","busy","idle","failing","disconnected"],MG.cstate)}</select></label></div>`:
    MG.tab==="connections"?`<div class="filters"><label class="chk"><input type="checkbox" id="mg-cl"${MG.closed?" checked":""}> Show recently closed connections</label></div>`:"";
  const cs=$("#mg-cs");if(cs)cs.onchange=e=>{MG.cstate=e.target.value;refreshNow()};
  const cl=$("#mg-cl");if(cl)cl.onchange=e=>{MG.closed=e.target.checked;refreshNow()}}
ACT.mgTab=d=>{MG.tab=d.t;document.querySelectorAll(".tabs button[data-act=mgTab]").forEach(b=>{b.classList.toggle("on",b.dataset.t===d.t);b.setAttribute("aria-selected",b.dataset.t===d.t)});$("#mg-body").innerHTML="";mgCtl();refreshNow()};
function connTable(a,actions){
  return table([["ID",c=>num(c.id),"n"],["Channel",c=>esc(c.channel)],["State",c=>pill(c.state)],["Principal",c=>esc(c.principal)],["Client",c=>esc(c.client_id)],["Remote",c=>esc(c.remote)],["Token",c=>c.token_id?`<code>${esc(c.token_id)}</code>`:"&ndash;"],
   ["Connected",c=>ts(c.connected_at)],["Last activity",c=>esc(ago(c.last_activity)),"nw"],["In / out",c=>`${bytes(c.bytes_in)} / ${bytes(c.bytes_out)}`,"n nw"],["Frames",c=>`${num(c.frames_in)} / ${num(c.frames_out)}`,"n nw"],
   ["Subs",c=>num(c.subscriptions),"n"],["Consumers",c=>num(c.consumers),"n"],["Closed",c=>c.closed_at?`${esc(ago(c.closed_at))}<div class="faint small">${esc(c.close_reason)}</div>`:"&ndash;"],
   ...(actions&&can("node.write")?[["",c=>c.state!=="closed"&&c.channel==="tcp"?btn("Close","connClose",{id:c.id},"danger"):"","acts"]]:[])],a,{empty:"No connections."})}
ACT.connClose=async d=>{if(await confirmDo("Close connection",`Close connection <b>#${esc(d.id)}</b>? The client is disconnected immediately and may reconnect.`,"Close connection"))act(()=>del("/api/v1/connections/"+enc(d.id)),"Connection closed")};
ACT.queue=d=>openDrawer("Queue "+d.name,async()=>{const q=await get(`/api/v1/queues/${enc(d.name)}?inspect=true`);const c=Object.assign({},q);delete c.config;delete c.consumers_detail;delete c.rates;
  return `<section>${q.rates?kv(null,[["Publish rate",rate(q.rates.publish_ps)+" /s"],["Ack rate",rate(q.rates.ack_ps)+" /s"]]):""}</section><section><h3>Counters</h3>${kv(c)}</section>
   <section><h3>Consumers</h3>${table([["ID",x=>num(x.consumer_id),"n"],["Connection",x=>num(x.connection_id),"n"],["State",x=>pill(x.state)],["Prefetch",x=>num(x.prefetch),"n"],["In flight",x=>num(x.in_flight),"n"],["Delivered",x=>num(x.delivered),"n"],["Acked",x=>num(x.acked),"n"],["Nacked",x=>num(x.nacked),"n"],["Timeouts",x=>num(x.timeouts),"n"],["Created",x=>ts(x.created_at)],["Last ack",x=>ts(x.last_ack_at)]],q.consumers_detail||[],{empty:"No consumers attached."})}</section>
   <section><h3>Configuration</h3>${kv(q.config||{})}</section>`});
ACT.topic=d=>openDrawer("Stream "+d.name,async()=>{const s=await get("/api/v1/topics/"+enc(d.name));const det=s.detail||{};
  return `<section>${kv(null,[["Messages",num(s.messages)],["Size",bytes(s.bytes)],["Published",num(det.published)],["Duplicates",num(det.duplicates)],["Persistent",yn(det.persistent)],["Consumer groups",tags(s.consumer_groups)]])}</section>
   <section><h3>Partitions</h3>${table([["#",p=>num(p.partition),"n"],["Start offset",p=>num(p.start_offset),"n"],["End offset",p=>num(p.end_offset),"n"],["Messages",p=>num(p.end_offset-p.start_offset),"n"],["Size",p=>bytes(p.bytes),"n"]],det.partitions||[])}</section>
   <section><h3>Configuration</h3>${kv(det.config||{})}</section>`});
ACT.group=d=>openDrawer("Consumer group "+d.name,async()=>{const g=await get("/api/v1/groups/"+enc(d.name));
  return `<section>${kv(null,[["Generation",num(g.generation)],["Assignor",esc(g.assignor)],["Exclusive",yn(g.exclusive)]])}</section>
   <section><h3>Members</h3>${(g.members||[]).length?autoTable(g.members):`<div class="note">No active members: committed offsets are kept, lag grows until a consumer joins.</div>`}</section>
   <section><h3>Committed offsets</h3>${table([["Stream",o=>esc(o.stream)],["Partition",o=>num(o.partition),"n"],["Offset",o=>num(o.offset),"n"]],g.offsets||[],{empty:"No committed offsets."})}</section>`});

/* ================================================================ Logs */
const LG={f:{service:"",node:"",level:"",component:"",search:"",trace_id:"",request_id:"",range:"1h",since:"",until:"",limit:"500"},recs:[],keys:new Set(),lastSeq:0,tail:true,err:null,info:"",more:true,services:null};
const LG_RANGES=[["15m","Last 15 minutes"],["1h","Last hour"],["6h","Last 6 hours"],["24h","Last 24 hours"],["7d","Last 7 days"],["all","All retained"],["custom","Custom range"]];
const rangeMs={"15m":9e5,"1h":36e5,"6h":216e5,"24h":864e5,"7d":6048e5};
/* ================================================================ Cache */
let CA={prev:null,match:"*",type:"",cursor:"0",pages:["0"],hist:[]};
const CA_TYPES=["string","hash","list","set","zset"];
const CA_POL=["allkeys-lru","allkeys-lfu","allkeys-random","volatile-lru","volatile-lfu","volatile-random","volatile-ttl","noeviction"];
VIEWS.cache={
  mount(el){CA={prev:null,match:"*",type:"",cursor:"0",pages:["0"],hist:[]};
    el.innerHTML=`<div id="ca-kpi"></div>
    <div class="grid g2">
     <div class="card"><h3>Commands per second</h3><div id="ca-ch-ops"></div></div>
     <div class="card"><h3>Memory</h3><div id="ca-ch-mem"></div></div>
    </div>
    <div class="grid g2">
     <div class="card"><h3>Keys by type</h3><div id="ca-types"></div></div>
     <div class="card"><h3>Settings</h3>
      <p class="small muted" style="margin:0 0 8px">${can("config.write")?"Changes apply at once to this node and are kept across restarts. Memory accepts units (<code>512MB</code>, <code>4GB</code>); <code>0</code> = a quarter of the node's memory budget.":"Read-only: changing settings requires <code>config.write</code>."}</p>
      <div id="ca-set"></div></div>
    </div>
    <div class="card"><h3>Keys<span class="sp"></span>${can("cache.admin")?btn("Flush all keys","caFlush",{},"danger"):""}</h3>
     <p class="small muted" style="margin:0 0 8px">Redis clients connect to the broker port (RESP2/RESP3), for example <code>redis-cli -p 7420</code>; HTTP clients use <code>/api/v1/cache</code>. Patterns use glob syntax (<code>user:*</code>, <code>sess?</code>, <code>[ab]*</code>).</p>
     <form class="filters" id="ca-f"><label>Pattern<input id="ca-m" value="*" autocomplete="off"></label>
      <label>Type<select id="ca-t">${sel([["","Any"],...CA_TYPES.map(t=>[t,t])],"")}</select></label><button class="btn sm" type="submit">Search</button>
      <span class="sp"></span><button class="btn sm" type="button" id="ca-prev">&larr; Previous</button><button class="btn sm" type="button" id="ca-next">Next &rarr;</button></form>
     <div id="ca-keys"></div></div>
    <div class="card"><h3>Engine</h3><div id="ca-eng"></div></div>`;
    $("#ca-f").onsubmit=e=>{e.preventDefault();CA.match=$("#ca-m").value||"*";CA.type=$("#ca-t").value;CA.pages=["0"];caKeys()};
    $("#ca-next").onclick=()=>{if(CA.cursor!=="0"){CA.pages.push(CA.cursor);caKeys()}};
    $("#ca-prev").onclick=()=>{if(CA.pages.length>1){CA.pages.pop();caKeys()}};
    caKeys()},
  async poll(){await settle(
    fill("ca-kpi",async()=>{const s=await get("/api/v1/cache"),t=Date.now();let ops=null,hr="&ndash;";
      if(CA.prev){const dt=(t-CA.prev.t)/1000;if(dt>0){ops=(s.commands-CA.prev.s.commands)/dt;
        const h=s.hits-CA.prev.s.hits,mi=s.misses-CA.prev.s.misses;hr=h+mi?pct(100*h/(h+mi)):"&ndash;"}}
      CA.prev={s,t};
      if(ops!=null){CA.hist.push({ts_ms:t,ops,mem:s.memory_bytes,lim:s.max_memory_bytes});if(CA.hist.length>150)CA.hist.shift()}
      chart("ca-ch-ops",CA.hist,[{label:"commands/s",c:"--s1",get:p=>p.ops}],rate);
      chart("ca-ch-mem",CA.hist,[{label:"used",c:"--s1",get:p=>p.mem},{label:"limit",c:"--s2",get:p=>p.lim||null}],bytes);
      caTypes(s);caSettings(s);
      const lim=s.max_memory_bytes?100*s.memory_bytes/s.max_memory_bytes:null;
      $("#ca-eng")&&($("#ca-eng").innerHTML=kv(null,[["Shards",num(s.shards)],["Table slots",num(s.table_slots)],["Keys with a TTL",num(s.keys_with_ttl)],
        ["Hits / misses",`${num(s.hits)} / ${num(s.misses)}`],["Writes",num(s.writes)],["Deletes",num(s.deletes)],
        ["Expired",num(s.expired)],["Evicted",`<span class="${s.evicted?"vwarn":""}">${num(s.evicted)}</span>`],["Refused (out of memory)",`<span class="${s.oom_rejections?"vbad":""}">${num(s.oom_rejections)}</span>`],
        ["Commands (since start)",num(s.commands)]]));
      return `<div class="kpis">${m("Keys",num(s.keys))}${m("Memory",bytes(s.memory_bytes)+(lim!=null?` <small>${pct(lim)} of ${bytes(s.max_memory_bytes)}</small>`:""),lim>90?"vwarn":"")}
        ${m("Hit ratio (now)",hr)}${m("Hit ratio (all time)",pct(100*s.hit_ratio))}${m("Commands/s",ops==null?"&ndash;":rate(ops))}${m("RESP connections",num(s.connections))}
        ${m("Evicted",num(s.evicted),s.evicted?"vwarn":"")}</div>`}))}};
function caTypes(s){const el=$("#ca-types");if(!el)return;const T=s.keys_by_type||{},tot=Math.max(1,s.keys);
  el.innerHTML=CA_TYPES.map(t=>{const n=T[t]||0,p=100*n/tot;
    return `<div class="userow"><span style="display:inline-block;width:70px"><code>${t}</code></span><span style="display:inline-block;width:110px" class="n">${num(n)}</span>
      <span style="display:inline-block;width:45%;height:8px;background:var(--line,#e5e5e5);border-radius:4px;vertical-align:middle"><span style="display:block;height:8px;width:${p.toFixed(1)}%;background:var(--s1,#3b82f6);border-radius:4px"></span></span>
      <span class="small muted"> ${pct(p)}</span></div>`}).join("")}
function caSettings(s){const el=$("#ca-set");if(!el||el.contains(document.activeElement))return;const W=can("config.write");
  const rows=[["cache_max_memory","Memory limit",String(s.max_memory_bytes),bytes(s.max_memory_bytes)],
    ["cache_eviction_policy","Eviction policy",s.eviction_policy,`<code>${esc(s.eviction_policy)}</code>`],
    ["cache_eviction_samples","Eviction samples",String(s.eviction_samples),num(s.eviction_samples)],
    ["cache_compact_max_entries","Packed collections up to (elements)",String(s.compact_max_entries),num(s.compact_max_entries)],
    ["cache_compact_max_value_bytes","Packed elements up to (bytes)",String(s.compact_max_value_bytes),num(s.compact_max_value_bytes)]];
  el.innerHTML=table([["Setting",r=>`${esc(r[1])}<div class="faint small"><code>${r[0]}</code></div>`],
    ["Value",r=>!W?r[3]:r[0]==="cache_eviction_policy"?`<select data-ck="${r[0]}">${sel(CA_POL.map(p=>[p,p]),r[2])}</select>`
      :`<input data-ck="${r[0]}" value="${esc(r[2])}" size="12" autocomplete="off">`],
    ["",r=>W?btn("Apply","caSet",{k:r[0]}):"","acts"]],rows)}
ACT.caSet=async d=>{const inp=document.querySelector(`[data-ck="${d.k}"]`);if(!inp)return;
  try{await put("/api/v1/config/"+enc(d.k),{value:inp.value.trim()});toast(`${d.k} updated`);inp.blur();refreshNow()}
  catch(e){if(e.status!==401)info("Setting rejected",errHtml(e))}};
async function caKeys(){
  const c=CA.pages[CA.pages.length-1];
  await fill("ca-keys",async()=>{const r=await get(`/api/v1/cache/keys?detail=true&match=${enc(CA.match)}&count=200&cursor=${enc(c)}${CA.type?"&type="+enc(CA.type):""}`);CA.cursor=r.cursor;
    $("#ca-next").disabled=r.cursor==="0";$("#ca-prev").disabled=CA.pages.length<2;
    return table([["Key",k=>`<code>${esc(k.key)}</code>`],["Type",k=>`<span class="tag">${esc(k.type)}</span>`],["TTL",k=>k.ttl_ms<0?`<span class="faint">none</span>`:durMs(k.ttl_ms),"nw"],
      ["Memory",k=>bytes(k.memory_bytes),"n"],
      ["",k=>btn("View","caKey",{k:k.key})+(can("cache.write")?btn("Delete","caDel",{k:k.key},"danger"):""),"acts"]],r.keys,
      {empty:CA.pages.length>1?"No more keys.":"No keys match."})})}
const caPath=k=>"/api/v1/cache/keys/"+k.split("/").map(enc).join("/");
const caTxt=v=>v&&typeof v==="object"?`<span class="faint">base64:</span>${esc(v.base64)}`:esc(v);
ACT.caKey=d=>openDrawer("Key "+d.k,async()=>{const v=await get(caPath(d.k)+"?limit=200");
  const head=kv(null,[["Key",`<code>${esc(v.key)}</code>`],["Type",`<span class="tag">${esc(v.type)}</span> <span class="faint small">${esc(v.encoding||"")}</span>`],
    ["TTL",v.ttl_ms<0?"none":durMs(v.ttl_ms)],[v.type==="string"?"Length":"Elements",num(v.length)],["Memory",bytes(v.memory_bytes)]]);
  let body;
  if(v.type==="string"){const val=v.value!==undefined?v.value:v.value_base64;
    body=`<h3>Value${v.value===undefined?" (binary, base64)":""}</h3><pre>${esc(val.length>65536?val.slice(0,65536)+"\n… (truncated)":val)}</pre>`}
  else{const more=v.truncated?`<p class="small muted">First ${num(v.items.length)} of ${num(v.length)} elements.</p>`:"";
    const cols=v.type==="hash"?[["Field",i=>caTxt(i.field)],["Value",i=>caTxt(i.value)]]:v.type==="zset"?[["Member",i=>caTxt(i.member)],["Score",i=>esc(i.score),"n"]]:[["Element",i=>caTxt(i)]];
    body=`<h3>Elements</h3>${more}${table(cols,v.items,{empty:"Empty."})}`}
  return `<section>${head}</section><section>${body}</section>`});
ACT.caDel=async d=>{if(!await confirmDo("Delete key",`Delete <code>${esc(d.k)}</code> from the cache?`,"Delete",true))return;act(()=>del(caPath(d.k)).then(caKeys),"Key deleted")};
ACT.caFlush=async()=>{if(!await confirmDo("Flush the cache","Delete <b>every key</b> in this node's cache? This cannot be undone.","Flush",true))return;
  act(()=>post("/api/v1/cache/flush").then(()=>{CA.pages=["0"];return caKeys()}),"Cache flushed")};

VIEWS.logs={
  get interval(){return LG.tail?1000:2500},
  async mount(el){if(!LG.f.node)LG.f.node=me.node_id;await ensureNodes();
    if(!LG.services){try{const s=await get("/api/v1/logs/stats");LG.services=s.services||[]}catch(e){LG.services=[];LG.err=e}}
    el.innerHTML=`<form id="lg-form" class="filters" autocomplete="off"></form><div id="lg-info" class="small muted" style="margin-bottom:6px"></div><div id="lg-err"></div><div id="lg-res"></div>
     <div style="margin-top:10px;display:flex;gap:10px;align-items:center"><button type="button" class="btn" id="lg-older">Load older</button><span id="lg-older-msg" class="small faint"></span></div>`;
    lgForm();$("#lg-older").onclick=lgOlder;lgRun()},
  async poll(){if(LG.tail&&LG.f.range!=="custom")await lgTail()}};
function lgForm(){const f=LG.f,F=$("#lg-form");if(!F)return;
  F.innerHTML=`<label>Service<select name="service">${sel([["","All services"],...(LG.services||[])],f.service)}</select></label>
   <label>Node<select name="node">${sel(nodeOptions(true),f.node)}</select></label>
   <label>Min level<select name="level">${sel([["","any"],"trace","debug","info","warn","error"],f.level)}</select></label>
   <label>Component<input name="component" size="11" value="${esc(f.component)}" placeholder="e.g. auth"></label>
   <label>Search<input name="search" size="18" value="${esc(f.search)}" placeholder="text in message or fields"></label>
   <label>Trace id<input name="trace_id" size="14" class="mono" value="${esc(f.trace_id)}"></label>
   <label>Request id<input name="request_id" size="12" class="mono" value="${esc(f.request_id)}"></label>
   <label>Time range<select name="range">${sel(LG_RANGES,f.range)}</select></label>
   <label class="lg-c"${f.range==="custom"?"":" hidden"}>From<input type="datetime-local" step="1" name="since" value="${esc(f.since)}"></label>
   <label class="lg-c"${f.range==="custom"?"":" hidden"}>To<input type="datetime-local" step="1" name="until" value="${esc(f.until)}"></label>
   <label>Limit<select name="limit">${sel(["100","200","500","1000","5000"],f.limit)}</select></label>
   <button class="btn primary" type="submit">Apply</button><button class="btn" type="button" id="lg-clear">Clear</button>
   <label class="chk"><input type="checkbox" id="lg-tail"${LG.tail?" checked":""}${f.range==="custom"?" disabled":""}> Live tail</label>
   <button class="btn" type="button" id="lg-exp">Export .jsonl</button>`;
  F.onsubmit=e=>{e.preventDefault();lgRead();lgRun()};
  F.elements.range.onchange=e=>{F.querySelectorAll(".lg-c").forEach(x=>x.hidden=e.target.value!=="custom");$("#lg-tail").disabled=e.target.value==="custom"};
  $("#lg-clear").onclick=()=>{Object.assign(LG.f,{service:"",level:"",component:"",search:"",trace_id:"",request_id:"",range:"1h",since:"",until:""});lgForm();lgRun()};
  $("#lg-tail").onchange=e=>{LG.tail=e.target.checked;refreshNow()};
  $("#lg-exp").onclick=lgExport}
function lgRead(){const F=$("#lg-form");if(!F)return;for(const k of Object.keys(LG.f)){const e=F.elements[k];if(e)LG.f[k]=e.value}}
function lgRange(){const f=LG.f,o={};
  if(f.range==="custom"){if(f.since)o.since_ms=new Date(f.since).getTime();if(f.until)o.until_ms=new Date(f.until).getTime()}
  else if(rangeMs[f.range])o.since_ms=Date.now()-rangeMs[f.range];return o}
function lgParams(extra){const f=LG.f,p={};["service","component","search","trace_id","request_id","level"].forEach(k=>{if(f[k].trim())p[k]=f[k].trim()});
  if(f.node&&f.node!==me.node_id)p.node=f.node;p.limit=+f.limit||500;return Object.assign(p,lgRange(),extra||{})}
const lkey=r=>(r.node||"")+":"+r.seq+":"+r.ts_us;
function lgAdd(rs){let n=0;for(const r of rs){if(!r)continue;const k=lkey(r);if(LG.keys.has(k))continue;LG.keys.add(k);LG.recs.push(r);n++}
  LG.recs.sort((a,b)=>b.ts_us-a.ts_us||b.seq-a.seq);
  if(LG.recs.length>20000){LG.recs.length=20000;LG.keys=new Set(LG.recs.map(lkey))}return n}
let lgBusy=false;
async function lgRun(){lgBusy=true;const g=gen;
  try{const r=await op("logs.query",lgParams());if(g!==gen)return;LG.recs=[];LG.keys=new Set();lgAdd(r.records||[]);LG.lastSeq=r.last_seq||0;LG.err=null;LG.more=true;
    LG.nodeErr=r.node_errors||[];$("#lg-older-msg").textContent=""}
  catch(e){LG.err=e}finally{lgBusy=false}lgRender()}
async function lgTail(){if(lgBusy)return;const g=gen;
  try{let r;if(LG.f.node==="all"){const newest=LG.recs.length?Math.floor(LG.recs[0].ts_us/1000):Date.now()-5000;r=await op("logs.query",lgParams({since_ms:newest,history:false}))}
    else r=await op("logs.query",lgParams({after_seq:LG.lastSeq,history:false}));
    if(g!==gen)return;LG.lastSeq=Math.max(LG.lastSeq,r.last_seq||0);const had=!!LG.err;LG.err=null;if(lgAdd(r.records||[])||had)lgRender()}
  catch(e){if(g===gen){LG.err=e;lgRender()}}}
async function lgOlder(){if(!LG.recs.length)return lgRun();const oldest=LG.recs[LG.recs.length-1];const g=gen;
  const p=lgParams({until_ms:Math.floor(oldest.ts_us/1000)+1});
  try{const r=await op("logs.query",p);if(g!==gen)return;const n=lgAdd(r.records||[]);$("#lg-older-msg").textContent=n?`Loaded ${n} older records.`:"No older records match these filters.";lgRender()}
  catch(e){LG.err=e;lgRender()}}
function lgRender(){const res=$("#lg-res");if(!res)return;
  $("#lg-err").innerHTML=(LG.err?errHtml(LG.err):"")+((LG.nodeErr||[]).length?`<div class="errbox">Some nodes did not answer: ${LG.nodeErr.map(x=>`${esc(x.node)}: ${esc(x.error)}`).join("; ")}</div>`:"");
  const r=LG.recs;
  $("#lg-info").innerHTML=`${num(r.length)} records${r.length?` from ${esc(localTime(r[r.length-1].ts_us/1000))} to ${esc(localTime(r[0].ts_us/1000))}`:""} &middot; newest first${LG.tail&&LG.f.range!=="custom"?" &middot; live tail on":""}`;
  const shown=r.slice(0,3000);const sc=keepScroll(res);
  res.innerHTML=logRows(shown,"No log records match these filters.",true)+(r.length>shown.length?`<div class="small muted">Showing the newest 3,000 of ${num(r.length)} loaded records; narrow the filters to see more.</div>`:"");
  restoreScroll(res,sc);
}
function logRows(rs,empty,main){
  if(!main)LOGS_SIDE=rs;
  return table([["Time",r=>`<span class="nw mono" title="${esc(r.ts)}">${esc(new Date(r.ts_us/1000).toLocaleString(undefined,{month:"short",day:"2-digit",hour:"2-digit",minute:"2-digit",second:"2-digit",fractionalSecondDigits:3}))}</span>`],
    ["Level",r=>`<span class="lvl ${esc(r.level)}">${esc(r.level)}</span>`],["Node",r=>esc(r.node)],["Service",r=>esc(r.service)],["Component",r=>esc(r.component)],
    ["Message",r=>`<div class="msgc" title="${esc(String(r.msg||"").slice(0,400))}">${esc(String(r.msg||"").split("\n")[0])}</div>`]],
    rs,{cls:"logs",max:main?640:360,empty,row:(r,i)=>rowAct("logRec",{i,src:main?"main":"side"})})}
let LOGS_SIDE=[];
ACT.logRec=d=>{const r=(d.src==="main"?LG.recs:LOGS_SIDE)[+d.i];if(r)showLog(r)};
function showLog(r){const snap=JSON.parse(JSON.stringify(r));
  openDrawer(`Log record ${snap.node}#${snap.seq}`,async()=>{
    const fl=snap.fields||{};
    return `<section>${kv(null,[["Time",`${esc(snap.ts)} <span class="faint">(${esc(localTime(snap.ts_us/1000))}, ${esc(ago(snap.ts_us/1000))})</span>`],["Level",`<span class="lvl ${esc(snap.level)}">${esc(snap.level)}</span>`],
      ["Node",esc(snap.node)],["Service",esc(snap.service)],["Component",esc(snap.component)],["Thread id",esc(snap.tid)],["Sequence",num(snap.seq)],
      ["Trace id",snap.trace_id?`<code>${esc(snap.trace_id)}</code> ${btn("Show all logs for this trace","logBy",{k:"trace_id",v:snap.trace_id})}`:"&ndash;"],
      ["Request id",snap.request_id?`<code>${esc(snap.request_id)}</code> ${btn("Show all logs for this request","logBy",{k:"request_id",v:snap.request_id})}`:"&ndash;"]])}</section>
     <section><h3>Message</h3><pre>${esc(snap.msg)}</pre></section>
     <section><h3>Fields</h3>${Object.keys(fl).length?`<dl class="kv">${Object.entries(fl).map(([k,v])=>`<dt>${esc(k)}</dt><dd>${fieldVal(v)}</dd>`).join("")}</dl>`:"<span class='faint'>none</span>"}</section>
     <section><details data-k="raw"><summary>Raw JSON</summary><pre>${esc(JSON.stringify(snap,null,2))}</pre></details></section>`})}
function fieldVal(v){if(typeof v!=="string")return `<pre>${esc(JSON.stringify(v,null,2))}</pre>`;
  const t=v.trim();if(/^[\[{]/.test(t)){try{return `<pre>${esc(JSON.stringify(JSON.parse(t),null,2))}</pre>`}catch(e){}}
  return v.includes("\n")?`<pre>${esc(v)}</pre>`:`<code>${esc(v)}</code>`}
ACT.logBy=d=>{Object.assign(LG.f,{service:"",level:"",component:"",search:"",trace_id:"",request_id:"",range:"all",since:"",until:"",node:"all"});LG.f[d.k]=d.v;closeDrawer();
  if(cur!=="logs")location.hash="#/logs";else{lgForm();lgRun()}};
async function lgExport(){lgRead();const p=lgParams();delete p.limit;const q=new URLSearchParams();
  for(const[k,v]of Object.entries(p)){if(k==="since_ms")q.set("since",String(v));else if(k==="until_ms")q.set("until",String(v));else q.set(k,String(v))}
  const b=$("#lg-exp");b.disabled=true;b.textContent="Exporting…";
  try{const n=await download("/api/v1/logs/export?"+q.toString(),"rstratix-logs.jsonl");toast(`Exported ${bytes(n)}`)}catch(e){if(!(e.status===401))info("Export failed",errHtml(e))}
  finally{b.disabled=false;b.textContent="Export .jsonl"}}

/* ================================================================ Alerts */
let AL={tab:"incidents",rules:null,types:[],channels:null};
VIEWS.alerts={
  mount(el){el.innerHTML=`<div class="tabs" role="tablist">${[["incidents","Incidents"],["rules","Rules"],["channels","Notification channels"]].map(([k,l])=>`<button type="button" role="tab" data-act="alTab" data-t="${k}" class="${k===AL.tab?"on":""}" aria-selected="${k===AL.tab}">${l}</button>`).join("")}</div><div id="al-body"></div>`;alBody()},
  async poll(){
    if(AL.tab==="incidents")await settle(
      fill("al-act",async()=>{const a=await get("/api/v1/alerts");return incTable(a.filter(i=>i.status!=="resolved"),"No active incidents.")}),
      fill("al-hist",async()=>{const a=await get("/api/v1/alerts/history");a.sort((x,y)=>y.started_at-x.started_at);return incTable(a,"No incidents recorded.",500)}));
    if(AL.tab==="rules")await fill("al-rules",async()=>{const r=await get("/api/v1/alerts/rules");AL.rules=r.rules||[];AL.types=r.types||[];return rulesTable(AL.rules)});
    if(AL.tab==="channels")await fill("al-ch",async()=>{AL.channels=await get("/api/v1/alerts/channels");return chTable(AL.channels)});
  }};
function alBody(){const b=$("#al-body");if(!b)return;const m=can("alerts.manage");
  b.innerHTML=AL.tab==="incidents"?`<div class="card"><h3>Active incidents</h3><div id="al-act"></div></div><div class="card"><h3>Incident history</h3><div id="al-hist"></div></div>`:
   AL.tab==="rules"?`<div class="card"><h3>Alert rules<span class="sp"></span>${m?btn("New rule","ruleEdit",{id:""},"primary"):""}</h3><div id="al-rules"></div></div>`:
   `<div class="card"><h3>Notification channels<span class="sp"></span>${m?btn("New channel","chEdit",{name:""},"primary"):""}</h3><div id="al-ch"></div></div>`}
ACT.alTab=d=>{AL.tab=d.t;document.querySelectorAll(".tabs button[data-act=alTab]").forEach(b=>{b.classList.toggle("on",b.dataset.t===d.t);b.setAttribute("aria-selected",b.dataset.t===d.t)});alBody();refreshNow()};
function incTable(a,empty,max){const m=can("alerts.manage");
  return table([["Severity",i=>pill(i.severity)],["Status",i=>pill(i.status,i.status==="resolved"?"ok":i.status==="acknowledged"?"warn":"bad")+(i.escalated?" "+pill("escalated","warn"):"")],["Rule",i=>esc(i.rule_name||i.rule_id),"nw"],["Target",i=>esc(i.target),"nw"],["Node",i=>esc(i.node),"nw"],
    ["Message",i=>esc(i.message)],["Value / threshold",i=>`${num(i.value,3)} / ${num(i.threshold,3)}`,"n nw"],["Started",i=>ts(i.started_at)],["Acknowledged",i=>i.acked_at?`${esc(i.acked_by)}<div class="faint small">${esc(ago(i.acked_at))}</div>`:"&ndash;"],
    ["Resolved",i=>i.resolved_at?`${esc(i.resolved_by||"auto")}<div class="faint small">${esc(ago(i.resolved_at))}</div>`:"&ndash;"],
    ["",i=>btn("Details","incident",{id:i.id})+(m&&i.status==="firing"?btn("Acknowledge","incAct",{id:i.id,a:"ack"}):"")+(m&&i.status!=="resolved"?btn("Resolve","incAct",{id:i.id,a:"resolve"}):""),"acts"]],a,{empty,max})}
function openIncident(id){openDrawer("Incident "+id,async()=>{const i=await get("/api/v1/alerts/"+enc(id));const m=can("alerts.manage");
  return `<section><div class="btnrow">${m&&i.status==="firing"?btn("Acknowledge","incAct",{id:i.id,a:"ack"}):""}${m&&i.status!=="resolved"?btn("Resolve","incAct",{id:i.id,a:"resolve"}):""}</div>
   ${kv(null,[["Status",pill(i.status,i.status==="resolved"?"ok":i.status==="acknowledged"?"warn":"bad")],["Severity",pill(i.severity)],["Message",esc(i.message)],["Rule",`${esc(i.rule_name)} <span class="faint">(${esc(i.rule_id)}, ${esc(i.type)})</span>`],
    ["Target",esc(i.target)],["Node",esc(i.node)],["Value",num(i.value,4)],["Threshold",num(i.threshold,4)],["Started",ts(i.started_at)],["Acknowledged",i.acked_at?`${esc(i.acked_by)}, ${ts(i.acked_at)}`:"no"],
    ["Resolved",i.resolved_at?`${esc(i.resolved_by||"automatically")}, ${ts(i.resolved_at)}${i.resolution?` &middot; ${esc(i.resolution)}`:""}`:"no"],["Escalated",yn(i.escalated)]])}</section>
   <section><h3>Timeline</h3>${table([["Time",e=>ts(e.ts_ms),"nw"],["Event",e=>pill(e.event,cls(e.event==="firing"?"failed":e.event))],["By",e=>esc(e.by||"")],["Detail",e=>esc(typeof e.detail==="string"?e.detail:JSON.stringify(e.detail))]],(i.timeline||[]).slice().reverse())}</section>
   <section><h3>Related warnings and errors (from 1 minute before the incident)</h3>${logRows(i.related_logs||[],"No related log records.")}</section>`})}
ACT.incAct=async d=>{const w=d.a==="ack"?"Acknowledge":"Resolve";
  const r=await ask({title:`${w} incident`,body:`<p style="margin:0">${w} incident <code>${esc(d.id)}</code>? ${d.a==="ack"?"Notifications stop escalating; the incident stays open until the condition clears or it is resolved.":"The incident is closed; it fires again if the condition persists."}</p>`,
    fields:[{name:"note",type:"textarea",label:"Note (recorded in the timeline)",rows:3}],ok:w,danger:false});
  if(r)act(()=>post(`/api/v1/alerts/${enc(d.id)}/${d.a}`,{note:r.note}),`Incident ${d.id}: ${d.a==="ack"?"acknowledged":"resolved"}`)};
function rulesTable(rs){const m=can("alerts.manage");
  return table([["Enabled",r=>pill(r.enabled?"enabled":"disabled",r.enabled?"ok":"")],["Rule",r=>`<b>${esc(r.name)}</b><div class="faint small mono">${esc(r.id)}</div>`],["Type",r=>`<code>${esc(r.type)}</code>`],["Condition",r=>`<code>${esc(r.comparator)} ${num(r.threshold,3)}</code>`,"nw"],
    ["For",r=>durMs(r.for_ms),"n"],["Severity",r=>pill(r.severity)],["Selector",r=>`<code>${esc(r.selector)}</code>`],["Channels",r=>tags(r.channels)],
    ["Escalation",r=>r.escalate_after_ms?`after ${durMs(r.escalate_after_ms)} to ${tags(r.escalate_channels)}`:"&ndash;"],["Description",r=>esc(r.description)],
    ...(m?[["",r=>btn("Edit","ruleEdit",{id:r.id})+btn(r.enabled?"Disable":"Enable","ruleToggle",{id:r.id},r.enabled?"danger":"")+btn("Delete","ruleDel",{id:r.id},"danger"),"acts"]]:[])],rs,{empty:"No alert rules."})}
ACT.ruleEdit=async d=>{
  if(!AL.types.length){try{const r=await get("/api/v1/alerts/rules");AL.rules=r.rules;AL.types=r.types}catch(e){return info("Cannot load rules",errHtml(e))}}
  if(!AL.channels){try{AL.channels=await get("/api/v1/alerts/channels")}catch(e){AL.channels=[]}}
  const r=(AL.rules||[]).find(x=>x.id===d.id)||{id:"",name:"",type:AL.types[0],comparator:">",threshold:0,for_ms:60000,severity:"warning",selector:"*",channels:["log"],escalate_after_ms:0,escalate_channels:[],enabled:true,description:""};
  const chs=(AL.channels||[]).map(c=>c.name).join(", ");
  const v=await ask({title:d.id?`Edit rule ${d.id}`:"New alert rule",wide:true,ok:d.id?"Save rule":"Create rule",fields:[
    {name:"id",label:"Rule id",value:r.id,required:true,full:false,hint:d.id?"Changing the id creates a new rule":"Lowercase identifier, e.g. queue-backlog-orders"},
    {name:"name",label:"Name",value:r.name,full:false},
    {name:"type",label:"Signal",type:"select",options:AL.types,value:r.type,full:false},
    {name:"comparator",label:"Comparator",type:"select",options:[">",">=","<","<=","==","!="],value:r.comparator,full:false},
    {name:"threshold",label:"Threshold",type:"number",value:r.threshold,full:false},
    {name:"for_ms",label:"Condition must hold for (ms)",type:"number",value:r.for_ms,full:false},
    {name:"severity",label:"Severity",type:"select",options:["info","warning","critical"],value:r.severity,full:false},
    {name:"selector",label:"Selector",value:r.selector,full:false,hint:"* for all, or a queue / group / node name pattern"},
    {name:"channels",label:"Notify channels (comma-separated)",value:(r.channels||[]).join(", "),hint:"Available: "+(chs||"none")},
    {name:"escalate_after_ms",label:"Escalate after (ms, 0 = never)",type:"number",value:r.escalate_after_ms,full:false},
    {name:"escalate_channels",label:"Escalation channels",value:(r.escalate_channels||[]).join(", "),full:false},
    {name:"description",label:"Description",value:r.description},
    {name:"enabled",type:"checkbox",label:"Enabled",value:r.enabled}]});
  if(!v)return;
  const body={id:v.id.trim(),name:v.name.trim()||v.id.trim(),type:v.type,comparator:v.comparator,threshold:+v.threshold||0,for_ms:Math.max(0,parseInt(v.for_ms)||0),severity:v.severity,selector:v.selector.trim()||"*",
    channels:splitList(v.channels),escalate_after_ms:Math.max(0,parseInt(v.escalate_after_ms)||0),escalate_channels:splitList(v.escalate_channels),enabled:v.enabled,description:v.description};
  act(()=>post("/api/v1/alerts/rules",body),`Rule ${body.id} saved`)};
ACT.ruleToggle=async d=>{const r=(AL.rules||[]).find(x=>x.id===d.id);if(!r)return;
  if(!await confirmDo(r.enabled?"Disable rule":"Enable rule",`${r.enabled?"Disable":"Enable"} alert rule <b>${esc(r.name)}</b>?${r.enabled?" It stops raising incidents until re-enabled.":""}`,r.enabled?"Disable":"Enable",r.enabled))return;
  act(()=>post("/api/v1/alerts/rules",Object.assign({},r,{enabled:!r.enabled})),`Rule ${r.id} ${r.enabled?"disabled":"enabled"}`)};
ACT.ruleDel=async d=>{if(await confirmDo("Delete rule",`Delete alert rule <b>${esc(d.id)}</b>? This cannot be undone.`,"Delete rule"))act(()=>del("/api/v1/alerts/rules/"+enc(d.id)),`Rule ${d.id} deleted`)};
function chTable(cs){const m=can("alerts.manage");
  return table([["Enabled",c=>pill(c.enabled?"enabled":"disabled",c.enabled?"ok":"")],["Name",c=>`<b>${esc(c.name)}</b>`],["Type",c=>esc(c.type)],["URL",c=>c.url?`<code>${esc(c.url)}</code>`:"&ndash;"],
    ["Headers",c=>tags(Object.keys(c.headers||{}))],["Minimum severity",c=>pill(c.min_severity)],
    ...(m?[["",c=>btn("Send test","chTest",{name:c.name})+btn("Edit","chEdit",{name:c.name})+btn("Delete","chDel",{name:c.name},"danger"),"acts"]]:[])],cs,{empty:"No channels."})}
ACT.chEdit=async d=>{const c=(AL.channels||[]).find(x=>x.name===d.name)||{name:"",type:"webhook",url:"",headers:{},min_severity:"warning",enabled:true};const hidden=Object.entries(c.headers||{}).filter(([k,x])=>x==="********").map(([k])=>k);
  const v=await ask({title:d.name?`Edit channel ${d.name}`:"New notification channel",wide:true,ok:"Save channel",fields:[
    {name:"name",label:"Name",value:c.name,required:true,full:false},{name:"type",label:"Type",type:"select",options:["webhook","log"],value:c.type,full:false},
    {name:"url",label:"Webhook URL",value:c.url,placeholder:"https://hooks.example.internal/rstratix"},
    {name:"headers",label:"HTTP headers (one per line, Name: value)",type:"textarea",value:Object.entries(c.headers||{}).filter(([k,x])=>x!=="********").map(([k,x])=>k+": "+x).join("\n"),rows:3,hint:hidden.length?`The value of ${hidden.join(", ")} is never shown: re-enter it here, otherwise saving removes it.`:"e.g. Authorization: Bearer ..."},
    {name:"min_severity",label:"Minimum severity",type:"select",options:["info","warning","critical"],value:c.min_severity,full:false},{name:"enabled",type:"checkbox",label:"Enabled",value:c.enabled}]});
  if(!v)return;const headers={};
  if(v.headers.trim())v.headers.split("\n").forEach(l=>{const i=l.indexOf(":");if(i>0)headers[l.slice(0,i).trim()]=l.slice(i+1).trim()});
  const body={name:v.name.trim(),type:v.type,url:v.url.trim(),headers,min_severity:v.min_severity,enabled:v.enabled};
  act(()=>post("/api/v1/alerts/channels",body),`Channel ${body.name} saved`)};
ACT.chTest=async d=>{try{const r=await post(`/api/v1/alerts/channels/${enc(d.name)}/test`);info(`Test sent to ${d.name}`,`<div class="okbox">The channel accepted the test notification.</div>${anyHtml(r)}`)}catch(e){if(e.status!==401)info(`Test of ${d.name} failed`,errHtml(e))}};
ACT.chDel=async d=>{if(await confirmDo("Delete channel",`Delete notification channel <b>${esc(d.name)}</b>? Rules that reference it stop notifying through it.`,"Delete channel"))act(()=>del("/api/v1/alerts/channels/"+enc(d.name)),`Channel ${d.name} deleted`)};

/* ================================================================ Diagnostics */
let DG={node:"",verify:false,auto:false,last:0,res:null,err:null,busy:false};
VIEWS.diagnostics={
  async mount(el){DG.node=DG.node||me.node_id;await ensureNodes();
    el.innerHTML=`<div class="filters"><label>Node<select id="dg-node">${sel(nodeOptions(false),DG.node)}</select></label>
      <label class="chk"><input type="checkbox" id="dg-ver"${DG.verify?" checked":""}> Verify storage checksums (reads all data; slower)</label>
      <button class="btn primary" type="button" id="dg-run">Run diagnostics</button>
      <label class="chk"><input type="checkbox" id="dg-auto"${DG.auto?" checked":""}> Re-run every 15 s</label>
      <span class="sp"></span><button class="btn" type="button" id="dg-dl">Download full report</button></div>
      <div id="dg-res"></div><div class="grid g2"><div class="card"><h3>Peer connectivity</h3><div id="dg-conn"></div></div><div class="card"><h3>Crash reports</h3><div id="dg-crash"></div></div></div>`;
    $("#dg-node").onchange=e=>{DG.node=e.target.value;dgRun()};$("#dg-ver").onchange=e=>DG.verify=e.target.checked;$("#dg-auto").onchange=e=>DG.auto=e.target.checked;
    $("#dg-run").onclick=dgRun;$("#dg-dl").onclick=async()=>{const b=$("#dg-dl");b.disabled=true;try{await download("/api/v1/diagnostics/report?download=true"+(DG.node!==me.node_id?"&node="+enc(DG.node):""),"rstratix-diagnostics.json");toast("Report downloaded")}catch(e){if(e.status!==401)info("Download failed",errHtml(e))}finally{b.disabled=false}};
    dgRun();dgSide()},
  async poll(){if(DG.auto&&!DG.busy&&Date.now()-DG.last>15000){await dgRun();dgSide()}}};
)HTML"
R"HTML(async function dgRun(){if(DG.busy)return;DG.busy=true;const b=$("#dg-run");if(b){b.disabled=true;b.textContent="Running…"}
  await fill("dg-res",async()=>{const r=await get(`/api/v1/diagnostics?verify_storage=${DG.verify}`+(DG.node!==me.node_id?"&node="+enc(DG.node):""));return dgHtml(r)});
  DG.last=Date.now();DG.busy=false;if($("#dg-run")){$("#dg-run").disabled=false;$("#dg-run").textContent="Run diagnostics"}}
function dgSide(){const nq2=DG.node!==me.node_id?"?node="+enc(DG.node):"";
  fill("dg-conn",async()=>table([["Peer",p=>esc(p.node_id)],["URL",p=>`<code>${esc(p.url)}</code>`],["State",p=>pill(p.state)],["Reachable",p=>pill(p.reachable?"reachable":"unreachable")],["RTT",p=>p.reachable?ms(p.rtt_ms):"&ndash;","n"],["Error",p=>esc(p.error||"")]],await get("/api/v1/diagnostics/connectivity"+nq2),{empty:"No peers: this node runs standalone."}));
  fill("dg-crash",async()=>{const c=await get("/api/v1/diagnostics/crashes"+nq2);c.sort((a,b)=>b.modified_ms-a.modified_ms);
    return c.length?c.map((x,i)=>`<details data-k="cr${i}"><summary>${esc(localTime(x.modified_ms))} &middot; ${esc(x.signal)} &middot; ${bytes(x.bytes)}</summary><div class="small mono faint">${esc(x.file)}</div><pre>${esc(x.content)}</pre></details>`).join(""):`<div class="empty">No crash reports on this node.</div>`})}
function dgHtml(r){const order={fail:0,error:0,warn:1,ok:2};const ch=(r.checks||[]).slice().sort((a,b)=>(order[a.status]??1)-(order[b.status]??1));
  const cnt={};ch.forEach(c=>cnt[c.status]=(cnt[c.status]||0)+1);
  return `<div class="card"><h3>Overall ${pill(r.status)}<span class="sp"></span><span class="faint small" style="font-weight:400">node ${esc(r.node)} &middot; ${esc(localTime(r.generated_at))} &middot; took ${ms(r.duration_ms)} &middot; ${Object.entries(cnt).map(([k,v])=>`${v} ${esc(k)}`).join(", ")}</span></h3>
   ${table([["Status",c=>pill(c.status)],["Check",c=>`<b>${esc(c.check)}</b>`],["Finding",c=>`${esc(c.summary)}${c.root_cause?`<div style="margin-top:4px"><span class="muted">Root cause:</span> ${esc(c.root_cause)}</div>`:""}${c.recommendation?`<div style="margin-top:2px"><span class="muted">Recommendation:</span> ${esc(c.recommendation)}</div>`:""}${c.details!==undefined&&!(Array.isArray(c.details)&&!c.details.length)?`<details data-k="dg-${esc(c.check)}" style="margin-top:4px"><summary>Details</summary>${anyHtml(c.details)}</details>`:""}`]],ch)}</div>`}

/* ================================================================ Access */
const CAPS=["cluster.read","cluster.write","node.read","node.write","service.read","service.control","logs.read","metrics.read","config.read","config.write",
  "token.read","token.manage","role.manage","alerts.read","alerts.manage","diagnostics.run","audit.read","messaging.read","messaging.manage","cache.read","cache.write","cache.admin"];
let AC={tab:"tokens",roles:null,rolesErr:null,status:"",q:"",failures:false};
const AC_TABS=[["tokens","Access tokens","token.read"],["roles","Roles","token.read"],["history","Authentication history","audit.read"],["sessions","Active sessions","audit.read"]];
VIEWS.access={
  async mount(el){await ensureNodes();if(can("token.read"))await acRoles();
    el.innerHTML=`<div class="card"><h3>Your identity</h3>${whoHtml()}</div>
     <div class="tabs" role="tablist">${AC_TABS.map(([k,l,c])=>`<button type="button" role="tab" data-act="acTab" data-t="${k}" class="${k===AC.tab?"on":""}" aria-selected="${k===AC.tab}">${l}</button>`).join("")}</div><div id="ac-body"></div>`;acBody()},
  async poll(){const t=AC.tab,need=AC_TABS.find(x=>x[0]===t)[2];if(!can(need))return;
    if(t==="tokens")await fill("ac-tok",async()=>tokTable(await op("token.list",{all:true})));
    if(t==="roles")await fill("ac-roles",async()=>{await acRoles(true);if(AC.rolesErr)throw AC.rolesErr;return rolesTable(AC.roles)});
    if(t==="history")await fill("ac-hist",async()=>histHtml(await get("/api/v1/auth/history?limit=200"+(AC.failures?"&failures=true":""))));
    if(t==="sessions"){await fill("ac-web",async()=>webSessTable(await get("/api/v1/auth/web-sessions")));
      await fill("ac-sess",async()=>{const s=await get("/api/v1/auth/sessions");return `<p class="small muted" style="margin:0 0 8px">Authenticated client connections currently open on node ${esc(me.node_id)} (binary protocol and WebSocket). Requests with a token header are stateless and appear in the authentication history.</p>`+connTable(s,true)})}}};
function webSessTable(L){const M=can("token.manage");
  return `<p class="small muted" style="margin:0 0 8px">Dashboard sign-ins on node ${esc(me.node_id)}. Each ends when its user logs out, after <code>session_idle_ms</code> without activity, after <code>session_ttl_ms</code>, or as soon as its token is revoked or expires.</p>`+
  (L.length?table([["Principal",w=>`<b>${esc(w.principal)}</b>${w.current?' <span class="tag">this browser</span>':""}`],["Token id",w=>w.token_id?`<code>${esc(w.token_id)}</code>`:"&ndash;"],["From",w=>esc(w.ip)],["Browser",w=>`<span class="small" title="${esc(w.user_agent)}">${esc((w.user_agent||"").slice(0,48))}</span>`],["Signed in",w=>ago(w.created_ms)],["Last used",w=>ago(w.last_used_ms)],["Ends",w=>ago(w.expires_ms)],["Kept",w=>w.persistent?"after browser closes":"until browser closes"],
    ...(M?[["",w=>`<button class="btn sm danger" type="button" data-act="endWeb" data-id="${esc(w.id)}">End</button>`]]:[])],L):`<div class="empty">No dashboard sessions.</div>`)}
ACT.endWeb=async d=>{if(!await confirmDo("End dashboard session","The browser using this session is signed out at its next request.","End session"))return;
  try{await api("DELETE","/api/v1/auth/web-sessions/"+enc(d.id));toast("Session ended");refreshNow()}catch(e){toast(e.message,"bad")}};
async function acRoles(force){if(AC.roles&&!force)return;try{AC.roles=await get("/api/v1/roles");AC.rolesErr=null}catch(e){AC.rolesErr=e;if(!AC.roles)AC.roles=[]}}
function whoHtml(){return `<div class="grid g3"><div>${kv(null,[["Principal",`<b>${esc(me.name)}</b>`],["Method",esc(me.method)],["Token id",me.token_id?`<code>${esc(me.token_id)}</code>`:"&ndash;"],["Roles",tags(me.roles)],["Tenant",esc(me.tenant)||"&ndash;"]])}</div>
  <div>${kv(null,[["Capabilities",me.capabilities.includes("*")?`<span class="tag">* (super admin: everything)</span>`:tags(me.capabilities)],["Node scope",me.nodes&&me.nodes.length?tags(me.nodes):"all nodes"],["Cluster scope",me.clusters&&me.clusters.length?tags(me.clusters):"all clusters"]])}</div>
  <div>${kv(null,[["Connected to",`${esc(me.node_id)} in cluster ${esc(me.cluster)}`],["Authentication",me.auth_required?pill("required","ok"):pill("disabled","bad")]])}</div></div>`}
ACT.acTab=d=>{AC.tab=d.t;document.querySelectorAll(".tabs button[data-act=acTab]").forEach(b=>{b.classList.toggle("on",b.dataset.t===d.t);b.setAttribute("aria-selected",b.dataset.t===d.t)});acBody();refreshNow()};
function acBody(){const b=$("#ac-body");if(!b)return;const t=AC.tab,need=AC_TABS.find(x=>x[0]===t)[2];
  if(!can(need)){b.innerHTML=needHtml(need);return}
  if(t==="tokens"){b.innerHTML=(can("token.manage")?`<div class="card"><h3>Generate an access token</h3><form id="tok-form" autocomplete="off">${tokForm()}</form></div>`:`<div class="note">You can view tokens but not issue them (requires <code>token.manage</code>). You can still revoke or rotate your own token.</div>`)+
    `<div class="card"><h3>Access tokens<span class="sp"></span></h3><div class="filters"><label>Status<select id="tok-st">${sel([["","all"],"active","expired","revoked"],AC.status)}</select></label><label>Search<input id="tok-q" value="${esc(AC.q)}" placeholder="name, id, role, creator"></label></div><div id="ac-tok"></div></div>`;
    const f=$("#tok-form");if(f){f.onsubmit=tokCreate;f.elements.expiry.onchange=e=>{$("#tok-custom").hidden=e.target.value!=="custom"}}
    $("#tok-st").onchange=e=>{AC.status=e.target.value;refreshNow()};$("#tok-q").oninput=e=>{AC.q=e.target.value;clearTimeout(AC.qt);AC.qt=setTimeout(refreshNow,250)}}
  if(t==="roles"){b.innerHTML=`<div class="card"><h3>Roles</h3><div id="ac-roles"></div></div>`+(can("role.manage")?`<div class="card"><h3>Create a custom role</h3><form id="role-form" autocomplete="off">${roleForm()}</form></div>`:"");
    const f=$("#role-form");if(f)f.onsubmit=roleCreate}
  if(t==="history"){b.innerHTML=`<div class="filters"><label class="chk"><input type="checkbox" id="ah-f"${AC.failures?" checked":""}> Failures only</label></div><div id="ac-hist"></div>`;$("#ah-f").onchange=e=>{AC.failures=e.target.checked;refreshNow()}}
  if(t==="sessions")b.innerHTML=`<div class="card"><h3>Dashboard sessions</h3><div id="ac-web"></div></div><div class="card"><h3>Client connections</h3><div id="ac-sess"></div></div>`}
function grantable(r){const p=r.permissions||{};if(me.capabilities.includes("*"))return true;if(p.admin)return false;return (p.capabilities||[]).every(c=>c!=="*"&&can(c))}
function tokForm(){const roles=AC.roles||[];
  return `${AC.rolesErr?errHtml(AC.rolesErr):""}<div class="form">
   <label>Name<input name="name" required maxlength="80" placeholder="e.g. ci-deploy, grafana, alice"></label>
   <label>Description<input name="description" maxlength="200" placeholder="What is this token for?"></label>
   <div class="full"><div class="small muted" style="margin-bottom:4px">Roles (at least one)</div><div class="checks" role="group" aria-label="Roles">${roles.map(r=>{const g=grantable(r);
     return `<label title="${esc(g?r.description:"You cannot grant this role: it exceeds your own permissions")}"><input type="checkbox" name="roles" value="${esc(r.name)}"${g?"":" disabled"}><div>${esc(r.name)}${r.builtin?"":` <span class="tag">custom</span>`}<span>${esc(r.description||"")}${g?"":" (exceeds your permissions)"}</span></div></label>`}).join("")||`<span class="faint">No roles available.</span>`}</div></div>
   <label>Expires<select name="expiry">${sel([["1h","in 1 hour"],["24h","in 24 hours"],["7d","in 7 days"],["30d","in 30 days"],["90d","in 90 days"],["never","never"],["custom","custom…"]],"30d")}</select></label>
   <label id="tok-custom" hidden>Custom lifetime<span style="display:flex;gap:6px"><input name="ttl_n" type="number" min="1" value="12" style="width:90px"><select name="ttl_u">${sel([["m","minutes"],["h","hours"],["d","days"]],"h")}</select></span></label>
   <label>IP allowlist<input name="ip_allow" placeholder="10.0.0.0/8, 192.168.1.20/32"><span class="hint">Comma-separated CIDRs; empty allows any address.</span></label>
   <label>Tenant<input name="tenant" placeholder="optional"></label>
   <div class="full"><div class="small muted" style="margin-bottom:4px">Node scope (none selected = all nodes${me.nodes&&me.nodes.length?"; your own node scope applies":""})</div><div class="checks" role="group" aria-label="Node scope">${(NODES.length?NODES.map(n=>n.node_id):[me.node_id]).map(n=>`<label><input type="checkbox" name="nodes" value="${esc(n)}"> ${esc(n)}</label>`).join("")}</div></div>
   <label>Cluster scope<input name="clusters" placeholder="${esc(me.cluster||"")}"><span class="hint">Comma-separated cluster names; empty = any cluster.</span></label>
   <div class="full" style="display:flex;gap:10px;align-items:center"><button class="btn primary" type="submit">Generate token</button><span class="small faint">The secret is displayed once, right after it is generated.</span></div>
   <div class="full" id="tok-err"></div></div>`}
async function tokCreate(e){e.preventDefault();const f=e.target,E=f.elements;
  const roles=[...f.querySelectorAll("input[name=roles]:checked")].map(x=>x.value),nodes=[...f.querySelectorAll("input[name=nodes]:checked")].map(x=>x.value);
  if(!roles.length){$("#tok-err").innerHTML=`<div class="errbox">Select at least one role.</div>`;return}
  const ip=splitList(E.ip_allow.value),bad=ip.filter(c=>!/^[0-9a-fA-F:.]+(\/\d{1,3})?$/.test(c));
  if(bad.length){$("#tok-err").innerHTML=`<div class="errbox">Not a valid IP or CIDR: ${esc(bad.join(", "))}</div>`;return}
  const body={name:E.name.value.trim(),description:E.description.value.trim(),roles,nodes,clusters:splitList(E.clusters.value),ip_allow:ip,tenant:E.tenant.value.trim()};
  const x=E.expiry.value;if(x==="custom"){const n=parseInt(E.ttl_n.value);if(!(n>0)){$("#tok-err").innerHTML=`<div class="errbox">Enter a positive custom lifetime.</div>`;return}body.ttl_ms=n*{m:6e4,h:36e5,d:864e5}[E.ttl_u.value]}else if(x!=="never")body.ttl=x;
  const sum=`<p style="margin:0 0 6px">Issue token <b>${esc(body.name)}</b> with roles ${tags(roles)}?</p>${kv(null,[["Expires",x==="never"?"never":x==="custom"?durMs(body.ttl_ms):"in "+esc(x)],["Nodes",nodes.length?tags(nodes):"all"],["Clusters",body.clusters.length?tags(body.clusters):"all"],["IP allowlist",ip.length?tags(ip):"any"],["Tenant",esc(body.tenant)||"&ndash;"]])}${x==="never"?`<div class="note">Tokens that never expire must be revoked manually. Prefer an expiry where possible.</div>`:""}`;
  if(!await ask({title:"Generate access token",body:sum,ok:"Generate"}))return;
  $("#tok-err").innerHTML="";
  try{const r=await post("/api/v1/tokens",body);f.reset();$("#tok-custom").hidden=true;showSecret(r,"Token created");refreshNow()}
  catch(err){if(err.status!==401)$("#tok-err").innerHTML=errHtml(err)}}
function tokTable(list){
  const q=AC.q.trim().toLowerCase();
  let a=list.filter(t=>(!AC.status||t.status===AC.status)&&(!q||[t.id,t.name,t.description,t.created_by,...(t.roles||[])].join(" ").toLowerCase().includes(q)));
  a.sort((x,y)=>(x.status==="active"?0:1)-(y.status==="active"?0:1)||y.created_at-x.created_at);
  const M=can("token.manage");
  return table([["Token",t=>`<code>${esc(t.id)}</code>${t.id===me.token_id?` <span class="tag">your session</span>`:""}${t.rotated_from?`<div class="faint small">rotated from ${esc(t.rotated_from)}</div>`:""}`],
   ["Name",t=>`<b>${esc(t.name)}</b>${t.description?`<div class="faint small">${esc(t.description)}</div>`:""}`],["Status",t=>pill(t.status)+(t.revoked_by?`<div class="faint small">by ${esc(t.revoked_by)}</div>`:"")],["Roles",t=>tags(t.roles)],
   ["Scope",t=>{const s=[];if((t.nodes||[]).length)s.push("nodes: "+t.nodes.map(esc).join(", "));if((t.clusters||[]).length)s.push("clusters: "+t.clusters.map(esc).join(", "));if((t.ip_allow||[]).length)s.push("IPs: "+t.ip_allow.map(esc).join(", "));if(t.tenant)s.push("tenant: "+esc(t.tenant));return s.length?s.join("<br>"):`<span class="faint">unrestricted</span>`}],
   ["Created by",t=>esc(t.created_by)],["Created",t=>ts(t.created_at)],["Expires",t=>t.expires_at?`<span class="${t.status==="active"&&t.expires_at-Date.now()<864e5?"vwarn":""}">${ts(t.expires_at)}</span>`:`<span class="faint">never</span>`],
   ["Last used",t=>ts(t.last_used_at)],["Last IP",t=>esc(t.last_ip)||"&ndash;"],["Uses",t=>num(t.use_count),"n"],
   ["",t=>{const own=t.id===me.token_id;if(!M&&!own)return "";if(t.status==="active")return btn("Rotate","tokRotate",{id:t.id,name:t.name})+btn("Revoke","tokRevoke",{id:t.id,name:t.name},"danger");return M?btn("Delete record","tokDel",{id:t.id,name:t.name},"danger"):""},"acts"]],
   a,{empty:list.length?"No tokens match the filter.":"No tokens."})}
ACT.tokRevoke=async d=>{const own=d.id===me.token_id;
  if(!await confirmDo("Revoke token",`Revoke token <b>${esc(d.name)}</b> (<code>${esc(d.id)}</code>)? Every client using it is rejected immediately and its open sessions are closed.${own?" <b>This is the token of your current session: you will be signed out.</b>":""}`,"Revoke token"))return;
  act(async()=>{const r=await post(`/api/v1/tokens/${enc(d.id)}/revoke`);toast(`Token revoked; ${r.sessions_closed||0} session(s) closed`);return r})};
ACT.tokRotate=async d=>{const own=d.id===me.token_id;
  const v=await ask({title:"Rotate token",body:`<p style="margin:0">Issue a replacement for <b>${esc(d.name)}</b> (<code>${esc(d.id)}</code>) with the same roles and scope. The new secret is shown once.${own?" Your session switches to the new token automatically.":""}</p>`,
    fields:[{name:"grace",type:"select",label:"Keep the old token valid for",value:"300000",options:[["0","no grace period (old token stops working now)"],["300000","5 minutes"],["3600000","1 hour"],["86400000","24 hours"],["604800000","7 days"]],hint:"A grace period lets running clients switch over without downtime."}],ok:"Rotate token",danger:true});
  if(!v)return;
  try{const r=await post(`/api/v1/tokens/${enc(d.id)}/rotate`,{grace_ms:+v.grace});if(own&&r.token)setToken(r.token);if(own){me.token_id=r.id;enter()}showSecret(r,"Token rotated");refreshNow()}
  catch(e){if(e.status!==401)info("Rotation failed",errHtml(e))}};
ACT.tokDel=async d=>{if(await confirmDo("Delete token record",`Delete the record of inactive token <b>${esc(d.name)}</b> (<code>${esc(d.id)}</code>)? Its usage history is removed from the token list; authentication history is kept.`,"Delete record"))act(()=>del("/api/v1/tokens/"+enc(d.id)),"Token record deleted")};
function rolesTable(rs){const M=can("role.manage");
  return table([["Role",r=>`<b>${esc(r.name)}</b>`],["Type",r=>r.builtin?`<span class="tag">built-in</span>`:`<span class="tag">custom</span>`],["Admin",r=>r.permissions&&r.permissions.admin?pill("yes","warn"):"no"],
   ["Capabilities",r=>r.permissions&&r.permissions.admin?`<span class="tag">* (everything)</span>`:tags(r.permissions&&r.permissions.capabilities)],
   ["Data permissions",r=>{const p=r.permissions||{};const s=["publish","subscribe","consume","manage"].filter(k=>(p[k]||[]).length).map(k=>`${k}: ${p[k].map(x=>`<code>${esc(x)}</code>`).join(" ")}`);return s.length?s.join("<br>"):`<span class="faint">none</span>`}],
   ["Description",r=>esc(r.description)],...(M?[["",r=>r.builtin?"":btn("Delete","roleDel",{name:r.name},"danger"),"acts"]]:[])],rs,{empty:"No roles."})}
function roleForm(){const all=[...new Set([...CAPS,...(AC.roles||[]).flatMap(r=>(r.permissions&&r.permissions.capabilities)||[]).filter(c=>c!=="*")])];
  return `<div class="form"><label>Name<input name="name" required pattern="[A-Za-z0-9_.\\-]+" placeholder="e.g. support_readonly"></label><label>Description<input name="description"></label>
   <div class="full"><div class="small muted" style="margin-bottom:4px">Capabilities</div><div class="checks">${all.map(c=>`<label><input type="checkbox" name="caps" value="${esc(c)}"${can(c)?"":" disabled title='you do not hold this capability'"}> <code>${esc(c)}</code></label>`).join("")}</div></div>
   <label>Publish subjects<input name="publish" placeholder="orders.>, metrics.*"></label><label>Subscribe subjects<input name="subscribe" placeholder=">"></label>
   <label>Consume (queues / streams)<input name="consume" placeholder="orders-*"></label><label>Manage (resources)<input name="manage" placeholder="*"></label>
   <div class="full"><button class="btn primary" type="submit">Create role</button></div><div class="full" id="role-err"></div></div>`}
async function roleCreate(e){e.preventDefault();const f=e.target,E=f.elements;
  const body={name:E.name.value.trim(),description:E.description.value.trim(),permissions:{capabilities:[...f.querySelectorAll("input[name=caps]:checked")].map(x=>x.value),
    publish:splitList(E.publish.value),subscribe:splitList(E.subscribe.value),consume:splitList(E.consume.value),manage:splitList(E.manage.value)}};
  if(!await ask({title:"Create role",body:`<p style="margin:0">Create role <b>${esc(body.name)}</b> with capabilities ${tags(body.permissions.capabilities)}?</p>`,ok:"Create role"}))return;
  try{await post("/api/v1/roles",body);f.reset();$("#role-err").innerHTML="";toast(`Role ${body.name} created`);await acRoles(true);refreshNow()}catch(err){if(err.status!==401)$("#role-err").innerHTML=errHtml(err)}}
ACT.roleDel=async d=>{if(await confirmDo("Delete role",`Delete custom role <b>${esc(d.name)}</b>? Tokens that hold it lose its permissions.`,"Delete role"))act(async()=>{const r=await del("/api/v1/roles/"+enc(d.name));await acRoles(true);return r},`Role ${d.name} deleted`)};
function histHtml(h){h=h.slice().sort((a,b)=>b.ts_ms-a.ts_ms);
  const by={};h.filter(x=>!x.success).forEach(x=>{const k=x.ip||"?";const o=by[k]||(by[k]={ip:k,n:0,last:0,principals:new Set(),reasons:new Set(),channels:new Set()});o.n++;o.last=Math.max(o.last,x.ts_ms);o.principals.add(x.principal||"?");if(x.reason)o.reasons.add(x.reason);o.channels.add(x.channel)});
  const ips=Object.values(by).sort((a,b)=>b.n-a.n),rep=new Set(ips.filter(o=>o.n>=3).map(o=>o.ip));
  return `<div class="card"><h3>Failed attempts by source address</h3>${ips.length?table([["Source IP",o=>`<code>${esc(o.ip)}</code>${o.n>=3?" "+pill("repeated failures","bad"):""}`],["Failures",o=>num(o.n),"n"],["Last attempt",o=>ts(o.last)],["Principals tried",o=>tags([...o.principals])],["Channels",o=>tags([...o.channels])],["Reasons",o=>[...o.reasons].map(esc).join("<br>")]],ips,{row:o=>o.n>=3?' class="hl"':""})
    :`<div class="okbox">No failed authentication attempts in the ${num(h.length)} most recent events.</div>`}</div>
   <div class="card"><h3>Authentication events <span class="faint small" style="font-weight:400">${num(h.length)} most recent, newest first</span></h3>${table([["Time",x=>ts(x.ts_ms),"nw"],["Result",x=>pill(x.success?"success":"failure")],["Principal",x=>esc(x.principal)],["Method",x=>esc(x.method)],["Token",x=>x.token_id?`<code>${esc(x.token_id)}</code>`:"&ndash;"],["IP",x=>`<code>${esc(x.ip)}</code>`],["Channel",x=>esc(x.channel)],["Reason",x=>esc(x.reason)]],h,{max:560,row:x=>!x.success&&rep.has(x.ip||"?")?' class="hl"':"",empty:"No authentication events recorded."})}</div>`}

/* ================================================================ Configuration */
let CF={edit:null,q:"",dyn:false,data:null};
VIEWS.config={
  mount(el){CF.edit=null;el.innerHTML=`<div class="card"><h3>Node configuration <span class="faint small" style="font-weight:400" id="cf-node"></span></h3><div class="filters"><label>Filter<input id="cf-q" value="${esc(CF.q)}" placeholder="key or description"></label><label class="chk"><input type="checkbox" id="cf-dyn"${CF.dyn?" checked":""}> Runtime-changeable keys only</label></div><div id="cf-list"></div></div>
    <div class="grid g2"><div class="card"><h3>Validation findings</h3><div id="cf-val"></div></div><div class="card"><h3>Plugins and strategies</h3><div id="cf-plug"></div></div></div>`;
    $("#cf-q").oninput=e=>{CF.q=e.target.value;CF.edit=null;cfRender()};$("#cf-dyn").onchange=e=>{CF.dyn=e.target.checked;CF.edit=null;cfRender()}},
  async poll(){await settle(
    (async()=>{if(CF.edit)return;try{CF.data=await get("/api/v1/config");CF.err=null}catch(e){CF.err=e}cfRender()})(),
    fill("cf-val",async()=>{const v=await get("/api/v1/config/validate");if(v.ok&&!v.check)return `<div class="okbox">No configuration findings.</div>`;
      return `<p style="margin:0 0 8px">${pill(v.status)} ${esc(v.summary)}</p>`+table([["Severity",f=>pill(f.severity)],["Finding",f=>esc(f.finding)],["Recommendation",f=>esc(f.recommendation)]],Array.isArray(v.details)?v.details:[],{empty:"No findings."})}),
    fill("cf-plug",async()=>{const p=await get("/api/v1/plugins");return kv(null,[["Plugin directory",p.plugin_dir?`<code>${esc(p.plugin_dir)}</code>`:"<span class='faint'>not configured</span>"],["Loaded plugins",tags(p.loaded)],
      ...Object.entries(p.registries||{}).map(([k,v])=>[k.replace(/_/g," "),tags(v)])])}))}};
function cfRender(force){const el=$("#cf-list");if(!el||(CF.edit&&!force))return;
  if(CF.err){el.innerHTML=errHtml(CF.err);return}if(!CF.data)return;
  $("#cf-node").textContent="node "+(CF.data.node||"");
  const q=CF.q.trim().toLowerCase(),W=can("config.write");
  const keys=(CF.data.keys||[]).filter(k=>(!CF.dyn||k.dynamic)&&(!q||(k.name+" "+k.description).toLowerCase().includes(q)));
  const sc=keepScroll(el);
  el.innerHTML=table([["Key",k=>`<code>${esc(k.name)}</code>`],["Value",k=>CF.edit===k.name?`<input id="cf-in" class="mono" style="width:100%" value="${esc(CF.data.values[k.name])}" aria-label="New value for ${esc(k.name)}">`:`<code>${esc(CF.data.values[k.name])}</code>`],
    ["Change",k=>k.dynamic?pill("at runtime","ok"):`<span class="faint">restart required</span>`],["Description",k=>esc(k.description)],
    ...(W?[["",k=>k.dynamic?(CF.edit===k.name?btn("Save","cfSave",{k:k.name},"primary")+btn("Cancel","cfCancel"):btn("Edit","cfEdit",{k:k.name})):"","acts"]]:[])],keys,{max:620,empty:"No keys match the filter."});restoreScroll(el,sc)}
ACT.cfEdit=d=>{CF.edit=d.k;cfRender(true);const i=$("#cf-in");if(!i)return;i.focus();i.select();
  i.onkeydown=ev=>{if(ev.key==="Enter"){ev.preventDefault();ACT.cfSave({k:d.k})}if(ev.key==="Escape"){ev.preventDefault();ev.stopPropagation();ACT.cfCancel()}}};
ACT.cfCancel=()=>{CF.edit=null;cfRender()};
ACT.cfSave=async d=>{const v=$("#cf-in").value,old=CF.data.values[d.k];
  if(v===old){CF.edit=null;cfRender();return}
  if(!await confirmDo("Change configuration",`Set <code>${esc(d.k)}</code> on node <b>${esc(CF.data.node)}</b> from <code>${esc(old)}</code> to <code>${esc(v)}</code>? The change applies immediately.`,"Apply change",false))return;
  try{await put("/api/v1/config/"+enc(d.k),{value:v});CF.edit=null;toast(`${d.k} updated`);refreshNow()}catch(e){if(e.status!==401)info("Configuration change rejected",errHtml(e))}};

)HTML"
R"HTML(/* ================================================================ Resources */
/* Resource, concurrency and auto-scaling management. /api/v1/metrics/resources is polled on every
   refresh (KPIs, utilization, client-side history); the heavier documents are re-read every 5 s or
   right after a change. Any endpoint may be missing (older node: 404) or forbidden (403). */
let RS={hist:[],full:0,draft:{},res:null,sc:null,pr:null,di:null,mt:null,err:{}};
const RS_KEYS={cores:"max_cores",memory:"max_memory",connections:"max_connections",workers:"max_workers",tasks:"max_tasks",blocking_threads:"exec_blocking_threads"};
const RS_LABEL={cores:"CPU cores",memory:"Memory",connections:"Connections",workers:"Workers",tasks:"Pending tasks",blocking_threads:"Blocking threads"};
const lvCls=s=>({ok:"ok",normal:"ok",open:"ok",allowed:"ok",elevated:"warn",delayed:"warn",reduced:"warn",frozen:"warn",critical:"bad",closed:"bad",rejecting:"bad"})[String(s??"").toLowerCase()]??cls(s);
const lvPill=s=>s==null||s===""?`<span class="faint">&ndash;</span>`:pill(s,lvCls(s));
const lvTxt=s=>({critical:"vbad",elevated:"vwarn"})[s]||"";
const srcCls=s=>({auto:"ok",configured:"",unlimited:"warn"})[s]??"";
function rsErr(e,what){
  if(!e)return `<div class="empty">No data yet.</div>`;
  if(e instanceof ApiError&&e.status===404)return `<div class="note">This node does not provide <code>${esc(what)}</code> (older version or feature not enabled).</div>`;
  if(e instanceof ApiError&&e.status===403)return `<div class="note">Your access token is not allowed to read <code>${esc(what)}</code>.</div>`;
  return errHtml(e)}
function limFmt(n,v){if(v===null)return "unlimited";if(!isNum(v))return "&ndash;";return n==="memory"?bytes(v):n==="cores"?num(v,2):num(v)}
/* horizontal bar: c = "", "ok", "warn" or "bad"; undefined picks a colour from the percentage */
function meter(p,c){const w=isNum(p)?Math.max(0,Math.min(100,p)):0;if(c===undefined)c=isNum(p)?(p>=90?"bad":p>=75?"warn":""):"";
  return `<span class="meter ${c}" role="img" aria-label="${isNum(p)?p.toFixed(1)+"%":"no data"}"><i style="width:${w}%"></i></span>`}
const mcell=(p,c,txt)=>`<div class="mcell">${meter(p,c)}<span>${txt??pct(p)}</span></div>`;
const lvMeter=l=>l==null||l===""?undefined:lvCls(l);
function useRow(label,p,level,detail){return `<div class="ur"><span>${esc(label)}${detail?`<small>${detail}</small>`:""}</span>${meter(p,lvMeter(level))}<b>${pct(p)}</b></div>`}
const rsU=()=>Object.assign({},RS.res?.usage||{},RS.mt?.usage||{});
const rsP=()=>Object.assign({},RS.res?.pressure||{},RS.mt?.pressure||{});
const rsAutoOn=()=>{const a=RS.res?.auto_scaling??RS.sc?.auto_scaling;return typeof a==="boolean"?a:null};
VIEWS.resources={
  mount(el){RS={hist:[],full:0,draft:{},res:null,sc:null,pr:null,di:null,mt:null,err:{}};const W=can("config.write");
    el.innerHTML=`<div id="rs-kpi"></div>
    <div class="grid g2">
     <div class="card"><h3>Detected capacity</h3><div id="rs-det"></div></div>
     <div class="card"><h3>Utilization</h3><div id="rs-use"></div></div>
    </div>
    <div class="card"><h3>Effective limits<span class="sp"></span><span id="rs-auto" class="nw"></span></h3>
     <p class="small muted" style="margin:0 0 8px">${W?"Enter a number (memory accepts units such as <code>512MB</code> or <code>4GB</code>), <code>auto</code> to restore the automatic value or <code>unlimited</code> to remove the limit. Changes apply to this node immediately; the node rejects limits it cannot achieve.":"Read-only: changing limits requires the <code>config.write</code> capability."}</p>
     <div id="rs-lim"></div></div>
    <div class="grid g3">
     <div class="card"><h3>CPU <span class="faint small" style="font-weight:400">last 60 samples</span></h3><div id="rs-ch-cpu"></div></div>
     <div class="card"><h3>Memory <span class="faint small" style="font-weight:400">% of limit</span></h3><div id="rs-ch-mem"></div></div>
     <div class="card"><h3>Connections</h3><div id="rs-ch-conn"></div></div>
    </div>
    <div class="card"><h3>Protection</h3><div id="rs-prot"></div></div>
    <div class="card"><h3>Performance and memory protection</h3>
     <p class="small muted" style="margin:0 0 8px">Large messages, network threads, <code>fsync=always</code> logs and host memory. ${W?"Enter a new value and press Enter or Apply. It applies at once on this node unless a restart is required.":"Changing these needs the <code>config.write</code> permission."}</p>
     <div id="rs-perf"></div></div>
    <div class="card"><h3>Execution pools</h3><div id="rs-pools"></div></div>
    <div class="card"><h3>Consumer scaling</h3><div id="rs-cons"></div></div>
    <div class="card"><h3>Cluster distribution</h3><div id="rs-dist"></div></div>
    <div class="card"><h3>Resource history <span class="faint small" style="font-weight:400">newest first, up to 50</span></h3><div id="rs-hist"></div></div>`;
    el.addEventListener("input",e=>{const k=e.target.dataset&&e.target.dataset.rsk;if(k)RS.draft[k]=e.target.value});
    el.addEventListener("keydown",e=>{const k=e.target.dataset&&e.target.dataset.rsk;
      if(!k)return;if(e.key==="Enter"){e.preventDefault();rsApply(k,e.target.value)}else if(e.key==="Escape"){e.preventDefault();e.target.value="";delete RS.draft[k];e.target.blur()}})},
  async poll(){const g=gen,full=Date.now()-RS.full>=5000;
    const one=(k,p)=>get(p).then(v=>{RS[k]=v&&typeof v==="object"?v:null;RS.err[k]=null},e=>{RS[k]=null;RS.err[k]=e});
    const jobs=[one("mt","/api/v1/metrics/resources")];
    if(full){RS.full=Date.now();jobs.push(one("res","/api/v1/resources"),one("sc","/api/v1/scaling"),one("pr","/api/v1/protection"),one("di","/api/v1/distribution"));if(can("config.read"))jobs.push(one("cf","/api/v1/config"))}
    await Promise.allSettled(jobs);if(g!==gen)return;
    rsSample(full);
    await settle(fill("rs-kpi",async()=>rsKpis()),fill("rs-det",async()=>rsDetected()),fill("rs-use",async()=>rsUsage()),
      fill("rs-auto",async()=>rsAutoCtl()),fill("rs-lim",async()=>rsLimits()),fill("rs-prot",async()=>rsProt()),
      fill("rs-perf",async()=>rsPerf()),fill("rs-pools",async()=>rsPools()),fill("rs-cons",async()=>rsCons()),fill("rs-dist",async()=>rsDist()),fill("rs-hist",async()=>rsHist()));
    if(g!==gen)return;
    rsChart("rs-ch-cpu","cpu",[{label:"process CPU",c:"--s1",get:p=>p.cpu}],v=>pct(v));
    rsChart("rs-ch-mem","mem",[{label:"memory",c:"--s1",get:p=>p.mem}],v=>pct(v));
    rsChart("rs-ch-conn","conns",[{label:"connections",c:"--s2",get:p=>p.conns}],v=>num(v));
  }};
/* performance and memory-protection settings: [key, label, value text, live reading, meaning] */
const RS_PERF=[
 ["io_threads","Network I/O threads",v=>+v?num(+v):"automatic",()=>isNum(RS.sc?.io_threads)?`${num(RS.sc.io_threads)} running`:"","More threads serve more producers and subscribers in parallel. 2 suits a single fast producer on a small machine."],
 ["zero_copy_min_bytes","Zero-copy threshold",v=>+v?bytes(+v):"off: always copy",()=>"","Messages at least this large are read in place and shared by every subscriber and worker instead of being copied for each connection."],
 ["subscriber_backpressure_ms","Wait for slow subscribers",v=>+v?`up to ${num(+v)} ms`:"off: never slow publishers",()=>"","A subscriber more than half of its pending-bytes limit behind makes publishers wait for it, so bursts are delivered instead of the subscriber being dropped. After this long the slow-consumer policy applies."],
 ["fsync_write_ahead_bytes","fsync write-ahead",v=>+v?bytes(+v):"off",V=>V.fsync?`fsync = <code>${esc(V.fsync)}</code>${V.fsync!=="always"?" (used only with always)":""}`:"","With fsync=always, logs keep zeros written this far ahead, so each disk sync needs no file-size journal commit. Applies to logs opened after a change."],
 ["host_memory_low_pct","Host memory low",v=>+v?`below ${num(+v)}% available`:"ignored",()=>{const d=RS.res?.detected;return d&&d.memory_total>0?`host has ${pct(100*d.memory_available/d.memory_total)} available`:""},"When other processes leave the machine this short of memory, producers are slowed (elevated pressure) rather than refused."],
 ["host_memory_critical_own_pct","Refuse publishes from",v=>`${num(+v)}% of own budget`,()=>isNum(rsU().memory_pct)?`broker uses ${pct(rsU().memory_pct)}`:"","While the host is short of memory, publishes are refused only once the broker itself holds this share of its memory budget."],
 ["memory_high_pct","Memory elevated at",v=>`${num(+v)}% of budget`,()=>"","Producers are slowed from this share of the broker's memory budget."],
 ["memory_critical_pct","Memory critical at",v=>`${num(+v)}% of budget`,()=>"","Publishes are refused from this share of the broker's memory budget."]];
function rsPerf(){if(!can("config.read"))return `<div class="note">Reading these settings needs the <code>config.read</code> permission.</div>`;
  const C=RS.cf;if(!C)return rsErr(RS.err.cf,"/api/v1/config");
  const V=C.values||{},K={},W=can("config.write"),dash=`<span class="faint">&ndash;</span>`;(C.keys||[]).forEach(k=>{K[k.name]=k});
  const rows=RS_PERF.filter(r=>r[0] in V);
  if(!rows.length)return `<div class="note">This node does not have these settings (older version).</div>`;
  return table([["Setting",r=>`<b>${esc(r[1])}</b><div class="faint small mono">${esc(r[0])}</div>`],
    ["Value",r=>r[2](V[r[0]]),"nw"],["Now",r=>r[3](V)||dash],["What it does",r=>esc(r[4])],
    ...(W?[["Change",r=>K[r[0]]?.dynamic?`<span class="limed"><input data-rsk="${esc(r[0])}" value="${esc(RS.draft[r[0]]??"")}" placeholder="${esc(V[r[0]])}" title="New value" aria-label="New value for ${esc(r[0])}" spellcheck="false" autocomplete="off">${btn("Apply","rsApply",{k:r[0]},"primary")}</span>`:`<span class="faint">restart required</span>`,"acts"]]:[])],rows)}
/* client-side history: one point per new /metrics/resources sample (or per full /resources read
   when the lightweight endpoint is not available) */
function rsSample(full){let t,u;
  if(RS.mt?.usage){t=isNum(RS.mt.ts_ms)?RS.mt.ts_ms:Date.now();u=RS.mt.usage}
  else if(full&&RS.res?.usage){t=Date.now();u=RS.res.usage}else return;
  const last=RS.hist[RS.hist.length-1];if(last&&t<=last.ts_ms)return;
  RS.hist.push({ts_ms:t,cpu:u.cpu_pct,mem:u.memory_pct,conns:u.connections});if(RS.hist.length>60)RS.hist.shift()}
function rsChart(id,f,series,fmt){const el=document.getElementById(id);if(!el)return;
  if(!RS.hist.some(p=>isNum(p[f]))){el.innerHTML=RS.hist.length||RS.err.mt&&RS.err.res?`<div class="empty">No data reported.</div>`:`<div class="empty">Collecting samples&hellip;</div>`;return}
  chart(id,RS.hist,series.map(s=>({...s,get:p=>{const v=s.get(p);return isNum(v)?v:0}})),fmt)}
function rsKpis(){const R=RS.res,U=rsU(),P=rsP(),L=R?.limits||{};
  if(!R&&!RS.mt)return rsErr(RS.err.res||RS.err.mt,"/api/v1/resources");
  const src=n=>L[n]?.source?pill(L[n].source,srcCls(L[n].source)):`<span class="faint">&ndash;</span>`;
  const a=rsAutoOn(),dims=["memory","cpu","disk","fds","connections","network","disk_latency","replica_lag"].filter(k=>P[k]);
  return `<div class="kpis">
  <div class="kpi"><h4>Connections</h4><div class="row">${m("active",num(U.connections))}${m("effective max",limFmt("connections",L.connections?.value))}${m("of max",pct(U.connections_pct),lvTxt(P.connections))}</div><div class="sub">limit source ${src("connections")}</div></div>
  <div class="kpi"><h4>Workers</h4><div class="row">${m("workers",num(U.workers))}${m("effective max",limFmt("workers",L.workers?.value))}</div><div class="sub">limit source ${src("workers")}</div></div>
  <div class="kpi"><h4>Tasks</h4><div class="row">${m("pending",num(U.tasks_pending))}${m("effective max",limFmt("tasks",L.tasks?.value))}${m("of max",pct(U.tasks_pct))}</div><div class="sub">limit source ${src("tasks")}</div></div>
  <div class="kpi"><h4>CPU</h4><div class="row">${m("process",pct(U.cpu_pct),lvTxt(P.cpu))}${m("cores limit",limFmt("cores",L.cores?.value))}</div><div class="sub">limit source ${src("cores")}</div></div>
  <div class="kpi"><h4>Memory</h4><div class="row">${m("of limit",pct(U.memory_pct),lvTxt(P.memory))}${m("RSS",bytes(U.rss_bytes))}${m("limit",limFmt("memory",L.memory?.value))}</div><div class="sub">limit source ${src("memory")}</div></div>
  <div class="kpi"><h4>Pressure</h4><div class="row">${m("overall",lvPill(P.overall))}${m("automatic scaling",a===null?"&ndash;":pill(a?"enabled":"disabled",a?"ok":"warn"))}</div>
   <div class="sub">${dims.length?dims.map(k=>`${esc(k)} <span class="${lvTxt(P[k])}">${esc(P[k])}</span>`).join(" &middot; "):"&ndash;"}</div></div>
  </div>`}
function rsDetected(){if(!RS.res)return rsErr(RS.err.res,"/api/v1/resources");const D=RS.res.detected||{};
  const none=`<span class="faint">none</span>`,psi=D.psi&&typeof D.psi==="object"?D.psi:null;
  const spd=v=>isNum(v)&&v>0?(v>=1000?num(v/1000,1)+" Gb/s":num(v)+" Mb/s"):"speed unknown";
  return kv(null,[["CPU cores",`${num(D.cores_online)} online &middot; ${num(D.cores_allowed)} allowed`],
   ["CPU quota",isNum(D.cpu_quota_cores)?(D.cpu_quota_cores>0?num(D.cpu_quota_cores,2)+" cores":none):"&ndash;"],
   ["Memory",`${bytes(D.memory_available)} available of ${bytes(D.memory_total)}`],
   ["cgroup memory limit",isNum(D.cgroup_memory_max)?(D.cgroup_memory_max>0?bytes(D.cgroup_memory_max):none):"&ndash;"],
   ["Disk",`${bytes(D.disk_available)} available of ${bytes(D.disk_total)}`],
   ["File descriptors",`soft ${num(D.fd_soft)} &middot; hard ${num(D.fd_hard)} &middot; nr_open ${num(D.nr_open)}`],
   ["Ephemeral ports",D.port_range?`<code>${esc(D.port_range)}</code>`:"&ndash;"],
   ["Listen backlog (somaxconn)",num(D.somaxconn)],
   ["Network links",Array.isArray(D.net_links)&&D.net_links.length?D.net_links.map(l=>`<span class="tag">${esc(l?.name)} ${spd(l?.speed_mbps)}</span>`).join(""):`<span class="faint">none detected</span>`],
   ["Pressure stall (avg10)",psi?`cpu ${pct(psi.cpu,2)} &middot; memory ${pct(psi.memory,2)} &middot; io ${pct(psi.io,2)}`:`<span class="faint">not available</span>`]])}
function rsUsage(){const U=rsU(),P=rsP(),L=RS.res?.limits||{};
  if(!Object.keys(U).length)return rsErr(RS.err.mt||RS.err.res,"/api/v1/metrics/resources");
  return useRow("Connections",U.connections_pct,P.connections,`${num(U.connections)} of ${limFmt("connections",L.connections?.value)}`)+
   useRow("Memory",U.memory_pct,P.memory,`RSS ${bytes(U.rss_bytes)} of ${limFmt("memory",L.memory?.value)}`+(U.cache_bytes?` <span class="faint">(${bytes(U.cache_bytes)} of it is the cache, which has its own limit)</span>`:""))+
   useRow("File descriptors",U.fds_pct,P.fds,`${num(U.fds_used)} open`)+
   useRow("Pending tasks",U.tasks_pct,undefined,`${num(U.tasks_pending)} of ${limFmt("tasks",L.tasks?.value)}`)+
   useRow("CPU",U.cpu_pct,P.cpu,`cores limit ${limFmt("cores",L.cores?.value)}`)+
   useRow("Disk used",U.disk_used_pct,P.disk,"")+
   `<h3 style="margin:12px 0 6px">Throughput</h3>`+kv(null,[["Network",`in ${bps(U.net_in_bps)} &middot; out ${bps(U.net_out_bps)}`],["Disk",`read ${bps(U.disk_read_bps)} &middot; write ${bps(U.disk_write_bps)}`],["Workers",num(U.workers)]])}
function rsAutoCtl(){const a=rsAutoOn();if(a===null)return "";
  return `<span class="small muted" style="font-weight:400">Automatic scaling</span> ${pill(a?"enabled":"disabled",a?"ok":"warn")}${can("config.write")?" "+btn(a?"Disable":"Enable","rsAutoScale",{v:a?"false":"true"},a?"danger":"primary"):""}`}
function rsLimits(){if(!RS.res)return rsErr(RS.err.res,"/api/v1/resources");
  const L=RS.res.limits&&typeof RS.res.limits==="object"?RS.res.limits:{},W=can("config.write");
  const names=[...Object.keys(RS_KEYS).filter(n=>n in L),...Object.keys(L).filter(n=>!(n in RS_KEYS))];
  const dash=`<span class="faint">&ndash;</span>`;
  return table([["Limit",n=>`<b>${esc(RS_LABEL[n]||n)}</b>${RS_KEYS[n]?`<div class="faint small mono">${esc(RS_KEYS[n])}</div>`:""}`],
    ["Effective",n=>limFmt(n,L[n]?.value),"n nw"],
    ["Configured",n=>L[n]?.configured==null?dash:limFmt(n,L[n].configured),"n nw"],
    ["Source",n=>L[n]?.source?pill(L[n].source,srcCls(L[n].source)):dash],
    ["Reason",n=>L[n]?.reason?esc(L[n].reason):dash],
    ["Warning",n=>L[n]?.warning?`<span class="vwarn">${esc(L[n].warning)}</span>`:dash],
    ...(W?[["Change",n=>RS_KEYS[n]?rsEditor(n):"","acts"]]:[])],names,{row:n=>L[n]?.warning?' class="wl"':"",empty:"The node reported no limits."})}
function rsEditor(n){const k=RS_KEYS[n];
  return `<span class="limed"><input data-rsk="${k}" value="${esc(RS.draft[k]??"")}" placeholder="${n==="memory"?"e.g. 4GB":"e.g. 1000"}" title="A value, auto or unlimited" aria-label="New value for ${esc(k)}" spellcheck="false" autocomplete="off">${btn("Apply","rsApply",{k},"primary")}${btn("Auto","rsAuto",{k})}</span>`}
async function rsApply(k,v){v=String(v??"").trim();if(!v){toast("Enter a value, auto or unlimited first");return}
  try{await put("/api/v1/config/"+enc(k),{value:v});delete RS.draft[k];
    const i=document.querySelector(`input[data-rsk="${k}"]`);if(i){i.value="";i.blur()}
    toast(`${k} set to ${v}`);RS.full=0;refreshNow()}
  catch(e){if(e.status!==401)info("Change rejected",errHtml(e))}}
ACT.rsApply=d=>{const i=document.querySelector(`input[data-rsk="${d.k}"]`);rsApply(d.k,i?i.value:RS.draft[d.k])};
ACT.rsAuto=d=>rsApply(d.k,"auto");
ACT.rsAutoScale=async d=>{const on=d.v==="true";
  if(!await confirmDo(on?"Enable automatic scaling":"Disable automatic scaling",on?"Let this node derive its limits, execution pools and consumer counts from the detected capacity and adjust them at runtime?":"Stop adjusting limits, execution pools and consumer counts automatically on this node?",on?"Enable":"Disable",!on))return;
  rsApply("resources_auto_scaling",d.v)};
function rsProt(){const p=RS.pr;if(!p)return rsErr(RS.err.pr,"/api/v1/protection");
  const D=Object.entries(p.dimensions&&typeof p.dimensions==="object"?p.dimensions:{}),A=p.actions||{},C=p.counters||{};
  return `<div class="grid g3"><div>${kv(null,[["State",lvPill(p.state)],["Policy",p.policy?pill(p.policy,"plain"):"&ndash;"],...Object.entries(A).map(([k,v])=>[k.replace(/_/g," "),lvPill(v)])])}</div>
   <div>${kv(null,Object.entries(C).map(([k,v])=>[k.replace(/_/g," "),`<span class="${isNum(v)&&v>0?"vwarn":""}">${num(v)}</span>`]))}</div></div>
   <div style="margin-top:12px">${table([["Dimension",([k])=>esc(k)],["Level",([,d])=>lvPill(d?.level)],["Value",([,d])=>mcell(d?.value_pct,lvMeter(d?.level))],
     ["Elevated at",([,d])=>pct(d?.high_pct,0),"n"],["Critical at",([,d])=>pct(d?.critical_pct,0),"n"]],D,{empty:"No protection dimensions reported."})}</div>`}
function rsPools(){const s=RS.sc;if(!s)return rsErr(RS.err.sc,"/api/v1/scaling");
  const P=Object.entries(s.pools&&typeof s.pools==="object"?s.pools:{}),T=Object.entries(s.thresholds&&typeof s.thresholds==="object"?s.thresholds:{});
  return kv(null,[["Automatic scaling",typeof s.auto_scaling==="boolean"?pill(s.auto_scaling?"enabled":"disabled",s.auto_scaling?"ok":"warn"):"&ndash;"],
    ["Evaluation interval",durMs(s.interval_ms)],["Cooldown",durMs(s.cooldown_ms)],["Hysteresis",pct(s.hysteresis_pct,0)],
    ["Thresholds",T.length?T.map(([k,v])=>`<span class="tag">${esc(k.replace(/_/g," "))} ${isNum(v)?num(v,2):esc(v)}</span>`).join(""):`<span class="faint">&ndash;</span>`]])+
   `<div style="margin-top:12px">${table([["Pool",([k])=>`<b>${esc(k)}</b>`],["Threads",([,p])=>num(p?.threads),"n"],["Min",([,p])=>num(p?.min_threads),"n"],["Max",([,p])=>num(p?.max_threads),"n"],
     ["Queued",([,p])=>num(p?.queued),"n"],["Running",([,p])=>num(p?.running),"n"],["Completed",([,p])=>num(p?.completed),"n"],["Rejected",([,p])=>`<span class="${bad(p?.rejected)}">${num(p?.rejected)}</span>`,"n"]],P,{empty:"No execution pools reported."})}</div>`}
function rsConsTable(c){return table([["Queue",x=>`<code>${esc(x?.queue)}</code>`],
    ["Consumers",x=>`${num(x?.consumers)}${isNum(x?.desired)?` &rarr; <b class="${x.desired!==x?.consumers?"vwarn":""}">${num(x.desired)}</b>`:""}`,"n nw"],
    ["Min / max",x=>`${num(x?.min)} / ${num(x?.max)}`,"n nw"],["Backlog",x=>num(x?.backlog),"n"],["Arrival/s",x=>rate(x?.arrival_ps),"n"],["Ack/s",x=>rate(x?.ack_ps),"n"],
    ["Avg processing",x=>ms(x?.avg_processing_ms),"n nw"],["Utilization",x=>mcell(x?.utilization_pct)],["Reason",x=>x?.reason?esc(x.reason):`<span class="faint">&ndash;</span>`]],
    c,{max:480,empty:"No queues with automatically scaled consumers."})}
function rsCons(){const c=Array.isArray(RS.sc?.consumers)?RS.sc.consumers:Array.isArray(RS.di?.consumers)?RS.di.consumers:null;
  if(c)return rsConsTable(c);return RS.sc?rsConsTable([]):rsErr(RS.err.sc,"/api/v1/scaling")}
function rsDist(){const d=RS.di;if(!d)return rsErr(RS.err.di,"/api/v1/distribution");
  const sc=s=>!isNum(s)?undefined:s<.2?"bad":s<.4?"warn":"";
  return table([["Node",n=>`<b>${esc(n?.node_id)}</b>${n?.self?` <span class="tag">this node</span>`:""}`],["State",n=>n?.state?pill(n.state):"&ndash;"],
    ["Capacity score",n=>mcell(isNum(n?.capacity_score)?n.capacity_score*100:null,sc(n?.capacity_score),isNum(n?.capacity_score)?num(n.capacity_score,2):"&ndash;")],
    ["Connections",n=>`${num(n?.connections)} / ${n?.max_connections==null?"&ndash;":num(n.max_connections)}`,"n nw"],
    ["CPU",n=>pct(n?.cpu_pct),"n"],["Memory",n=>pct(n?.memory_pct),"n"],["Pressure",n=>lvPill(n?.pressure)]],
    Array.isArray(d.nodes)?d.nodes:[],{empty:"No nodes reported."})}
function rsHist(){if(!RS.res&&!RS.sc)return rsErr(RS.err.res||RS.err.sc,"/api/v1/resources");
  const a=[...(Array.isArray(RS.res?.history)?RS.res.history:[]),...(Array.isArray(RS.sc?.decisions)?RS.sc.decisions:[])].filter(x=>x&&typeof x==="object");
  a.sort((x,y)=>(y.ts_ms||0)-(x.ts_ms||0));const seen=new Set(),out=[];
  for(const x of a){const k=x.ts_ms+"|"+x.kind+"|"+x.message;if(seen.has(k))continue;seen.add(k);out.push(x);if(out.length>=50)break}
  return table([["Time",x=>ts(x.ts_ms),"nw"],["Kind",x=>pill(x.kind||"event",{pressure:"warn",protection:"bad",scaling:"ok",limit:""}[x.kind]??"")],["Message",x=>esc(x.message)]],
    out,{max:420,empty:"No resource events recorded since this node started."})}

boot();
</script></body></html>
)HTML";
  return html;
}

}  // namespace rstratix::http
