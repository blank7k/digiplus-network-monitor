"""Local console. Run python pipeline.py 4 first, then python main.py."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sqlite3
from urllib.parse import urlsplit
from pipeline import DATA, DAY2, DAY, STEP, read_csv, utc, analyze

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
        for cell, stamp, avail in db.execute('SELECT cell,ts,avail FROM readings'):
            index = (utc(stamp)-START)//STEP
            if 0 <= index < 576:
                states[cell][index] = 'd' if avail == 0 else 'a'
    for cell, start, end, volume in suspects:
        for i in range((start-START)//STEP,(end-START)//STEP):
            states[cell][i] = 's'
    return dict(handover_ref='NOC-3880', start=START.isoformat()+'Z',
                cells={k: ''.join(states[k]) for k in sorted(states)},
                incidents=events, suspects=suspects)

PAGE = """<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Night shift | Operations</title>
<style>
*{box-sizing:border-box}body{background:#0b1722;color:#edf5fc;font:15px system-ui;margin:0 auto;padding:3vw;max-width:1400px}
header,section{margin-bottom:26px}header{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap}
h1{font-size:34px;letter-spacing:-1px;margin:5px 0}h2{font-size:19px;margin:0 0 12px}
small,th{color:#9ab3c9}b{color:#62e3cd}section,article{background:#112536;padding:18px;border:1px solid #254055;border-radius:12px}
#stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(138px,1fr));gap:12px;margin-bottom:24px}
strong{display:block;font-size:29px;margin-top:6px}input,select{background:#0b1722;border:1px solid #426075;border-radius:6px;color:white;padding:9px;margin:5px 8px 8px 0}
.scroll{overflow:auto;max-height:390px}table{border-collapse:collapse;width:100%;white-space:nowrap;font-size:14px}
td,th{text-align:left;padding:10px;border-bottom:1px solid #243f53}th{background:#112536;position:sticky;top:0}
#legend{line-height:2}#detail{display:block;margin:6px 0 12px;color:#b6cfe5}
canvas{display:block;cursor:crosshair}#axis{position:sticky;top:0;background:#112536}
</style>
<header><div><b>NETWORK OPERATIONS &nbsp; / &nbsp; NOC-3880</b><h1>Night shift handover</h1>
<small>7–8 December 2026 · All times UTC · 5-minute intervals</small></div>
<small>Snapshot at server startup</small></header>
<div id="stats">Loading readings…</div>
<section><h2>Sleeping cell evidence</h2><small>Longest qualifying stretch per cell. Each slot had 300 seconds available, zero traffic and positive traffic a day earlier.</small>
<div class="scroll"><table id="sleep"></table></div></section>
<section><h2>Cell timeline</h2><input id="query" placeholder="Filter by site or cell" aria-label="Filter cells"><span id="legend"></span>
<output id="detail">Point at a slot to see the exact cell and time. Scroll for all cells.</output>
<div class="scroll"><canvas id="axis" width="1248" height="26"></canvas><canvas id="grid" width="1248"></canvas></div></section>
<section><h2>Site incidents</h2><select id="filter" aria-label="Incident type"><option>All</option><option>Unplanned</option><option>Planned</option></select>
<div class="scroll"><table id="events"></table></div></section>
<script>
const el=id=>document.getElementById(id);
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
 const {cells,incidents,suspects,start}=await res.json();
 const planned=incidents.filter(r=>r[4]).length;
 el('stats').innerHTML=[['Cells',Object.keys(cells).length],['Unplanned',incidents.length-planned],['Planned',planned],['Sleep suspects',suspects.length]].map(([k,v])=>'<article><small>'+k+'</small><strong>'+v+'</strong></article>').join('');
 table('sleep',['Cell','Start','End','Minutes','Day 1 GB','Day 2 GB'],suspects.map(([c,a,b,v])=>[c,fmt(a),fmt(b),minutes(a,b),(v/1e9).toFixed(3),'0.000']));
 function list(){
 const rows=incidents.map(([site,a,b,ids,p])=>[site,fmt(a),fmt(b),minutes(a,b),p?'Planned':'Unplanned',ids.join(', ')]);
 table('events',['Site','Start','End','Minutes','Type','Cells'],rows.filter(r=>el('filter').value==='All'||r[4]===el('filter').value))}
 el('filter').onchange=list;list();
 const colors={a:'#21887f',d:'#ff606d',s:'#ffc453',m:'#8597ae',r:'#344053'};
 const names={a:'Available',d:'Down',s:'Sleep suspect',m:'Missing',r:'Retired'};
 el('legend').innerHTML=Object.keys(names).map(k=>'<span style="color:'+colors[k]+'">■</span> '+names[k]).join(' &nbsp; ');
 const grid=el('grid'), axis=el('axis').getContext('2d');
 axis.fillStyle='#c7deed';axis.font='12px system-ui';
 for(let h=0;h<48;h+=4)axis.fillText((h===0||h===24?(7+h/24)+' Dec ':'')+String(h%24).padStart(2,'0')+':00',96+h*24,18);
 let ids=[];
 function draw(){
 ids=Object.keys(cells).filter(c=>c.includes(el('query').value.trim().toUpperCase()));
 grid.height=Math.max(1,ids.length*18);const ctx=grid.getContext('2d');ctx.font='12px monospace';
 ids.forEach((id,y)=>{ctx.fillStyle='#d5e6f5';ctx.fillText(id,2,y*18+13);
 for(let i=0;i<576;i++){ctx.fillStyle=colors[cells[id][i]];ctx.fillRect(96+i*2,y*18,2,16)}});
 el('detail').textContent=ids.length+' cells · Point at a slot for details';
 }
 el('query').oninput=draw;draw();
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
        self.send_header('Content-Type', kind+'; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

if __name__ == '__main__':
    report = json.dumps(snapshot(), default=str).encode()
    print('Open http://127.0.0.1:8000  |  Ctrl+C to stop', flush=True)
    ThreadingHTTPServer(('127.0.0.1',8000),Handler).serve_forever()
