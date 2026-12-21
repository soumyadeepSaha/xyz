export const DASHBOARD_HTML = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Blinkut flash sale · live ops</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/chartjs-adapter-date-fns@3.0.0/dist/chartjs-adapter-date-fns.bundle.min.js"></script>
<style>
:root{--bg:#0f1115;--panel:#171a21;--ink:#e6e8ee;--mute:#8b93a7;--line:#262b36;--accent:#f5c542;--bad:#ef5b5b;--ok:#4cc38a}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.45 ui-sans-serif,system-ui,-apple-system,Segoe UI,Roboto}
header{display:flex;align-items:baseline;gap:16px;padding:18px 24px;border-bottom:1px solid var(--line)}
h1{font-size:18px;margin:0}h1 b{color:var(--accent)}.mute{color:var(--mute)}
main{display:grid;grid-template-columns:repeat(auto-fit,minmax(420px,1fr));gap:16px;padding:16px 24px}
.card{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:14px}
.card h2{font-size:13px;margin:0 0 8px;color:var(--mute);font-weight:600;text-transform:uppercase;letter-spacing:.04em}
canvas{width:100%!important;height:220px!important}
#ask{grid-column:1/-1}#q{width:100%;padding:10px 12px;border-radius:8px;border:1px solid var(--line);background:#0c0e12;color:var(--ink);font-size:14px}
#a{white-space:pre-wrap;margin-top:10px;font-size:13px}button{background:var(--accent);border:0;border-radius:8px;padding:9px 14px;font-weight:700;cursor:pointer;margin-top:8px}
table{width:100%;border-collapse:collapse;font-size:13px}td{padding:4px 6px;border-bottom:1px solid var(--line)}
</style></head><body>
<header><h1><b>Blinkut</b> flash sale · live ops</h1><span class="mute" id="ts">loading…</span>
<span class="mute">window <select id="win"><option>15</option><option>5</option><option>60</option><option>240</option></select> min</span></header>
<main>
<section class="card" id="ask"><h2>AI ops copilot</h2>
<input id="q" value="why did checkout errors spike at 20:03?"><button onclick="ask()">Ask</button><div id="a" class="mute"></div></section>
<section class="card"><h2>Rate · requests/s by service</h2><canvas id="c_req"></canvas></section>
<section class="card"><h2>Errors · 5xx/s by service</h2><canvas id="c_err"></canvas></section>
<section class="card"><h2>Shed · 429/s by service (protective)</h2><canvas id="c_shed"></canvas></section>
<section class="card"><h2>Duration · p95 ms by service</h2><canvas id="c_p95"></canvas></section>
<section class="card"><h2>Orders/s by status</h2><canvas id="c_orders"></canvas></section>
<section class="card"><h2>Event pipeline</h2><div id="pipe"></div></section>
</main>
<script>
const colors=['#f5c542','#4cc38a','#5b9cef','#ef5b5b','#b07cf2','#f28c3b','#3bc4c4'];
const charts={};
function series(rows,keyFn){const m={};for(const r of rows){const k=keyFn(r);(m[k]??=[]).push({x:new Date(r.t),y:r.v})}return Object.entries(m).map(([k,d],i)=>({label:k,data:d,borderColor:colors[i%colors.length],backgroundColor:colors[i%colors.length]+'33',pointRadius:0,tension:.25,borderWidth:2}))}
function draw(id,datasets){const opt={animation:false,responsive:true,maintainAspectRatio:false,scales:{x:{type:'time',ticks:{color:'#8b93a7'},grid:{color:'#262b36'}},y:{beginAtZero:true,ticks:{color:'#8b93a7'},grid:{color:'#262b36'}}},plugins:{legend:{labels:{color:'#e6e8ee',boxWidth:10}}}};
 if(charts[id]){charts[id].data.datasets=datasets;charts[id].update();return}charts[id]=new Chart(document.getElementById(id),{type:'line',data:{datasets},options:opt})}
const tok=new URLSearchParams(location.search).get('token');const q=tok?'&token='+tok:'';
async function refresh(){const m=document.getElementById('win').value;const s=await (await fetch('summary?minutes='+m+q)).json();
 draw('c_req',series(s.req_rate,r=>r.service));draw('c_err',series(s.err5xx_rate,r=>r.service));draw('c_shed',series(s.shed429_rate,r=>r.service));
 draw('c_p95',series(s.p95_ms,r=>r.service));draw('c_orders',series(s.orders,r=>r.labels.replace('status=','')));
 const p=s.pipeline;document.getElementById('pipe').innerHTML='<table>'+Object.entries(p.consumer_groups).map(([k,v])=>'<tr><td>'+k+'</td><td>pending '+v.pending+'</td><td>lag '+v.lag+'</td></tr>').join('')+Object.entries(p.dlq).map(([k,v])=>'<tr><td>dlq:'+k+'</td><td colspan=2 style="color:'+(v?'#ef5b5b':'#4cc38a')+'">'+v+'</td></tr>').join('')+'</table>';
 document.getElementById('ts').textContent='updated '+new Date().toLocaleTimeString()}
async function ask(){const a=document.getElementById('a');a.textContent='thinking…';
 const r=await (await fetch('ask'+(tok?'?token='+tok:''),{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({question:document.getElementById('q').value})})).json();
 a.textContent=(r.mode==='llm'?'[Claude] ':'[rules engine] ')+(r.answer||JSON.stringify(r))}
refresh();setInterval(refresh,5000);
</script></body></html>`;
