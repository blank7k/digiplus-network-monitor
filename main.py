"""Local console. Run python pipeline.py 4 first, then python main.py."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sqlite3
from urllib.parse import urlsplit
from pipeline import DATA, DAY2, DAY, STEP, read_csv, utc, analyze, RATIO_VENDOR

START = DAY2 - DAY

def snapshot():
    meta = {r['cell_id']: r for r in read_csv('cells.csv')}
    states = {cell: ['m'] * 576 for cell in meta}
    for cell, info in meta.items():
        if info['decommissioned_at']:
            index = (utc(info['decommissioned_at']) - START) // STEP
            for i in range(max(0,index),576):
                states[cell][i] = 'r'
    with sqlite3.connect((DATA/'network.db').resolve().as_uri()+'?mode=ro',uri=True) as db:
        events, suspects = analyze(db)
        # Keep only hourly aggregates and one previous counter per cell.
        hourly = [0] * 48
        counts = [0] * 48
        previous = {}
        prb_total = prb_count = 0
        query = 'SELECT cell,ts,avail,total,prb FROM readings ORDER BY cell,ts'
        for cell, stamp, avail, total, prb in db.execute(query):
            index = (utc(stamp)-START)//STEP
            if 0 <= index < 576:
                hour = index // 12
                counts[hour] += 1
                prior = previous.get(cell, total)
                hourly[hour] += total if total < prior else total - prior
                previous[cell] = total
                if prb is not None:
                    scale = 100 if meta[cell]['vendor'] == RATIO_VENDOR else 1
                    prb_total += prb * scale
                    prb_count += 1
                states[cell][index] = 'd' if avail == 0 else 'a'
    for cell, start, end, volume in suspects:
        for i in range((start-START)//STEP,(end-START)//STEP):
            states[cell][i] = 's'
    return dict(handover_ref='NOC-3880', start=START.isoformat()+'Z',
                cells={k: ''.join(states[k]) for k in sorted(states)},
                hourly=[v / 1e9 for v in hourly], counts=counts,
                mean_prb=prb_total / prb_count if prb_count else None,
                incidents=events, suspects=suspects)

PAGE = """<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>PULSE | Network overview</title>
<link rel="icon" href="data:,">
<style>
*{box-sizing:border-box;scrollbar-color:#55545a #202024;scrollbar-width:thin}
:root{color-scheme:dark;--orange:#ff825e;--muted:#b3b1b6;--edge:#303034}
body{margin:auto;padding:0 4% 60px;max-width:1510px;background:#101012;color:#faf8f4;font:14px/1.5 system-ui,sans-serif;font-variant-numeric:tabular-nums}
header,nav,.row,.brand,.keys{display:flex;align-items:center;gap:14px;flex-wrap:wrap}
header,.row{justify-content:space-between}header{padding:22px 0;border-bottom:1px solid var(--edge)}
.brand{font-weight:850;letter-spacing:2px;gap:8px}.brand svg{width:34px}
nav{gap:4px}a{color:inherit;text-decoration:none}nav a,.pill,select,input{font:inherit;font-size:13px;border-radius:24px;padding:8px 14px;color:var(--muted)}
nav a:hover,.pill:hover,nav a.active{background:#f8f5ef;color:#151517}
.pill,select,input{background:#222225;border:1px solid #39393e;color:#f3efea}
small,.keys,output{color:var(--muted);font-size:13px}h1,h2,p{margin:0}
h1{font-size:clamp(30px,4vw,46px);font-weight:550;letter-spacing:-2px}h1 em{font:italic 1.12em Georgia;color:var(--orange)}
h2{font-size:18px;font-weight:550;letter-spacing:-.5px}
#overview{margin:28px 0 20px}.cards,.plots{display:grid;gap:16px;margin-bottom:16px;grid-template-columns:1.45fr 1fr 1fr}
.plots{grid-template-columns:1.95fr 1fr}
section,article{min-width:0;background:#1b1b1f;border:1px solid var(--edge);border-radius:20px;padding:22px;scroll-margin-top:16px}
body>section{margin-bottom:16px}article{display:flex;flex-direction:column;gap:6px;font-weight:500}
article strong{font-size:clamp(31px,3.3vw,50px);line-height:1.25;letter-spacing:-2px;font-weight:550}
article small{color:inherit;opacity:.83}article svg{height:48px;width:100%;margin-top:auto}
#traffic{background:linear-gradient(115deg,#ff9975,#ff714f);color:#241614}
#prb{background:#f6f2eb;color:#1c1919}.keys i{display:inline-block;width:9px;height:9px;border-radius:3px;margin-right:5px}
#chart{width:100%;display:block;margin:12px 0 4px;cursor:crosshair}
#bar{display:flex;height:12px;border-radius:6px;overflow:hidden;margin:20px 0}
#split .row{padding:10px 0;border-bottom:1px solid var(--edge)}
#split b{font-size:17px}.accent{color:var(--orange)}#jump{display:block;margin-top:16px}
.scroll{overflow:auto;max-height:390px;margin-top:14px}
table{width:100%;border-collapse:collapse;text-align:left;font-size:14px;white-space:nowrap}
th,td{padding:12px;border-bottom:1px solid var(--edge)}
th{position:sticky;top:0;background:#222226;font-size:12px;color:#bdbbc1;font-weight:500}
td:first-child{color:#ffa586;font-weight:600;cursor:pointer}td:first-child:hover{text-decoration:underline}
tr:hover{background:#242429}canvas{display:block;cursor:crosshair}
#axis{position:sticky;top:0;background:#1b1b1f}output{display:block;margin-top:8px}
#legend{display:inline-block;margin-top:10px}input{width:205px}
@media(max-width:900px){.plots{grid-template-columns:1fr}nav{order:3;width:100%;overflow:auto;flex-wrap:nowrap}nav a{white-space:nowrap}.cards{grid-template-columns:1fr 1fr}#traffic{grid-column:1/-1}}
@media(max-width:570px){.cards{grid-template-columns:1fr}section,article{padding:15px}header small{display:none}.pill{font-size:12px}#chart{min-width:540px}.chartbox{overflow:auto}}
</style>
<header><a class="brand" href="#overview"><svg viewBox="0 0 36 28" fill="none" stroke="#ff825e" stroke-width="4" stroke-linecap="round"><path d="M3 16h6l5-12 7 20 5-12h7"/></svg>PULSE</a>
<nav><a href="#overview">Overview</a><a href="#timeline">Cell timeline</a><a href="#incidents">Incidents</a><a href="#evidence">Sleeping cells</a></nav>
<small>NOC-3880</small><a class="pill" href="/api/report" download="handover.json">Export JSON ↓</a></header>
<div class="row" id="overview"><div><h1>Network <em>overview</em></h1><small id="stats">Loading network snapshot…</small></div><span class="pill">7 – 8 Dec 2026 &nbsp; / &nbsp; UTC</span></div>
<div class="cards">
<article id="traffic">Downlink traffic<strong id="gb">—</strong><small>GB across 48 hours</small><svg id="spark" aria-hidden="true"></svg></article>
<article>Clean readings<strong id="count">—</strong><small>After deduplication</small><svg id="bars" aria-hidden="true"></svg></article>
<article id="prb">Mean PRB utilisation<strong id="mean">—</strong><small>Excludes empty readings</small><svg id="dots" aria-hidden="true"></svg></article>
</div>
<div class="plots">
<section><div class="row"><h2>Hourly traffic · GB</h2><div class="keys"><span><i style="background:#ff825e"></i>8 Dec</span><span><i style="background:#aeabb8"></i>7 Dec</span></div></div>
<div class="chartbox"><svg id="chart" viewBox="0 0 680 212" role="img" aria-label="Downlink traffic by hour for both days"></svg></div><output id="hour"></output></section>
<section><div class="row"><h2>Site incidents</h2><b id="total"></b></div><div id="bar"></div><div id="split"></div><a class="accent" id="jump" href="#incidents">Review incidents ↓</a></section>
</div>
<section id="timeline"><div class="row"><h2>Cell timeline</h2><input type="search" id="query" placeholder="Search site or cell" aria-label="Filter cells"></div><span id="legend"></span>
<output id="detail"></output><div class="scroll"><canvas id="axis" width="1248" height="26"></canvas><canvas id="grid" width="1248"></canvas></div></section>
<section id="incidents"><div class="row"><h2>Site incidents</h2><select id="filter" aria-label="Incident type"><option>All</option><option>Unplanned</option><option>Planned</option></select></div><small>Select a site to inspect it on the timeline. Times in UTC.</small><div class="scroll"><table id="events"></table></div></section>
<section id="evidence"><h2>Sleeping cell evidence</h2><small>Longest continuous period with full availability and no traffic on 8 Dec despite traffic at the same time on 7 Dec. Select a cell to inspect its timeline.</small>
<div class="scroll"><table id="sleep"></table></div></section>
<script>
const el=id=>document.getElementById(id);
function active(){
 document.querySelectorAll('nav a').forEach(a=>a.classList.toggle('active',a.hash===(location.hash||'#overview')))
}
window.addEventListener('hashchange',active);active();
const number=n=>n.toLocaleString('en-US',{maximumFractionDigits:2});
function overview(data){
 const {hourly,counts,mean_prb,incidents,suspects,cells}=data;
 const total=incidents.length,p=incidents.filter(r=>r[4]).length,u=total-p;
 el('stats').textContent=Object.keys(cells).length+' cells  ·  5-minute readings  ·  Night shift handover';
 el('gb').textContent=hourly.reduce((a,b)=>a+b,0).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
 el('count').textContent=number(counts.reduce((a,b)=>a+b,0));
 el('mean').textContent=mean_prb===null?'—':mean_prb.toFixed(2)+'%';
 el('total').textContent=total+' total';
 el('bar').innerHTML='<div style="background:#ff825e;flex:'+u+'"></div><div style="background:#ede7dd;flex:'+p+'"></div>';
 el('split').innerHTML=[['Unplanned',u,'incidents'],['Planned',p,'incidents'],['Sleeping cell suspects',suspects.length,'evidence']].map(([label,n,id])=>'<a class="row" href="#'+id+'"><span>'+label+'</span><b>'+n+'</b></a>').join('');
 el('split').querySelectorAll('a').forEach((a,i)=>a.onclick=()=>{if(i<2){el('filter').value=i?'Planned':'Unplanned';el('filter').onchange()}});
 const peak=Math.max(1,...hourly);
 for(const id of ['spark','bars','dots']){
   el(id).setAttribute('viewBox','0 0 300 48');el(id).setAttribute('preserveAspectRatio','none')
 }
 el('spark').innerHTML='<polyline fill="none" stroke="#752e1d" stroke-width="1.6" points="'+hourly.map((v,i)=>[i*300/47,46-43*v/peak].join(',')).join(' ')+'"/>';
 el('bars').innerHTML=counts.map((n,i)=>{const h=n/Math.max(...counts,1)*44;return '<rect x="'+i*6.25+'" y="'+(48-h)+'" width="4" height="'+h+'" rx="2" fill="'+(i<24?'#56545c':'#ff9879')+'"/>'}).join('');
 el('dots').innerHTML=Array.from({length:100},(_,i)=>'<circle cx="'+(6+12*(i%25))+'" cy="'+(6+12*Math.floor(i/25))+'" r="3.6" fill="'+(i<Math.round(mean_prb)?'#332e2c':'#d9d3cb')+'"/>').join('');
 const chart=el('chart'),max=Math.ceil(peak/400)*400;
 const x=i=>52+i*606/23,y=v=>180-v*164/max;
 let html='<defs><linearGradient id="fade" x2="0%" y2="100%"><stop stop-color="#ff8058" stop-opacity=".32"/><stop offset="1" stop-color="#ff8058" stop-opacity="0"/></linearGradient></defs>';
 for(let j=0;j<=4;j++){
   const v=max*j/4;
   html+='<path d="M52 '+y(v)+'H658" stroke="#38373d"/><text x="1" y="'+(y(v)+4)+'" fill="#b3b1b6" font-size="12">'+number(v)+'</text>'
 }
 for(const i of [0,4,8,12,16,20,23])html+='<text text-anchor="middle" x="'+x(i)+'" y="204" fill="#b3b1b6" font-size="12">'+String(i).padStart(2,'0')+':00</text>';
 for(let d=0;d<2;d++){
   const path=hourly.slice(d*24,d*24+24).map((v,i)=>(i?'L':'M')+x(i)+' '+y(v)).join(' ');
   if(d)html+='<path d="'+path+' L658 180 H52 Z" fill="url(#fade)"/>';
   html+='<path d="'+path+'" fill="none" stroke="'+(d?'#ff825e':'#aeabb8')+'" stroke-width="2.4" '+(d?'':'stroke-dasharray="5 4"')+'/>';
 }
 chart.innerHTML=html+'<path id="cursor" stroke="#fff9" stroke-dasharray="3 4"/>';
 function show(i){
    el('cursor').setAttribute('d','M'+x(i)+' 14V180');
    el('hour').textContent=String(i).padStart(2,'0')+':00 UTC   ·   8 Dec  '+number(hourly[i+24])+' GB    /    7 Dec  '+number(hourly[i])+' GB'
 }
 show(hourly.indexOf(Math.max(...hourly))%24);
 chart.onpointermove=e=>show(Math.max(0,Math.min(23,Math.round(((e.clientX-chart.getBoundingClientRect().left)*680/chart.clientWidth-52)*23/606))));
}
function table(id,heads,rows){
 const t=el(id); t.replaceChildren(); const header=t.createTHead().insertRow();
 for(const name of heads){const th=document.createElement('th');th.textContent=name;header.append(th)}
 const body=t.createTBody();
 for(const row of rows){const tr=body.insertRow();for(const v of row)tr.insertCell().textContent=v}
}
const fmt=t=>t.slice(8,10)+' Dec '+t.slice(11,16);
const minutes=(a,b)=>(Date.parse(b+'Z')-Date.parse(a+'Z'))/60000;
async function render(){
 const res=await fetch('/api/report');if(!res.ok)throw Error('Run pipeline.py and restart main.py');
 const data=await res.json();
 const {cells,incidents,suspects,start}=data;
 overview(data);
 table('sleep',['Cell','Start','End','Minutes','Day 1 GB','Day 2 GB'],suspects.map(([c,a,b,v])=>[c,fmt(a),fmt(b),minutes(a,b),(v/1e9).toFixed(3),'0.000']));
 function list(){
 const rows=incidents.map(([site,a,b,ids,p])=>[site,fmt(a),fmt(b),minutes(a,b),p?'Planned':'Unplanned',ids.join(', ')]);
 table('events',['Site','Start','End','Minutes','Type','Cells'],rows.filter(r=>el('filter').value==='All'||r[4]===el('filter').value))}
 el('filter').onchange=list;list();
 const colors={a:'#43746b',d:'#ff714d',s:'#ffc453',m:'#8597ae',r:'#47434e'};
 const names={a:'Available',d:'Down',s:'Sleep suspect',m:'Missing',r:'Retired'};
 el('legend').innerHTML=Object.keys(names).map(k=>'<span style="color:'+colors[k]+'">■</span> '+names[k]).join(' &nbsp; ');
 const grid=el('grid'), axis=el('axis').getContext('2d');
 axis.fillStyle='#c7deed';axis.font='12px system-ui';
 for(let h=0;h<48;h+=4)axis.fillText((h===0||h===24?(7+h/24)+' Dec ':'')+String(h%24).padStart(2,'0')+':00',96+h*24,18);
 let ids=[];
 function draw(){
 ids=Object.keys(cells).filter(c=>c.includes(el('query').value.trim().toUpperCase()));
 grid.height=Math.max(1,ids.length*18);const ctx=grid.getContext('2d');ctx.font='12px monospace';
 ids.forEach((id,y)=>{ctx.fillStyle='#e8e4e2';ctx.fillText(id,2,y*18+13);
 for(let i=0;i<576;i++){ctx.fillStyle=colors[cells[id][i]];ctx.fillRect(96+i*2,y*18,2,16)}});
 el('detail').textContent=ids.length+' cells · Point at a slot for details';
 }
 el('query').oninput=draw;draw();
 for(const id of ['sleep','events']){
    el(id).onclick=e=>{
       const cell=e.target.closest('td:first-child');
       if(!cell)return;
       el('query').value=cell.textContent;
       draw();
       grid.parentElement.scrollTo(0,0);
       location.hash='timeline';
       el('timeline').scrollIntoView();
    }
 }
 grid.onpointermove=e=>{const id=ids[Math.floor(e.offsetY/18)],i=Math.floor((e.offsetX-96)/2);
 if(id&&i>=0&&i<576)el('detail').textContent=id+' · '+fmt(new Date(Date.parse(start)+i*300000).toISOString())+' UTC · '+names[cells[id][i]]}
}
render().catch(e=>el('stats').textContent=e.message);
</script></html>"""

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = urlsplit(self.path).path
        if path == '/':
            body, kind = PAGE.encode(), 'text/html'
        elif path == '/api/report':
            body, kind = report, 'application/json'
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Type', kind+'; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=8000)
    port = parser.parse_args().port
    with ThreadingHTTPServer(('127.0.0.1', port), Handler) as server:
        report = json.dumps(snapshot(), default=str).encode()
        print(f'PULSE dashboard ready at http://127.0.0.1:{port}  |  Ctrl+C to stop', flush=True)
        server.serve_forever()
