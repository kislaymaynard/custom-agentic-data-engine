"""Render a self-contained comparison of committed backlog and sampled reader RSS."""

import argparse
import gzip
import json
from pathlib import Path


def extract(metrics):
    run = json.loads((metrics / "run.json").read_text())
    plan = run["plan"]
    size = run["block_bytes"] / 1e9
    data = {"cut": plan["pressure_start"] * size, "restore": plan["pressure_end"] * size,
            "fault": plan["failure"] * size, "step": plan["publish_every"] * size,
            "rate": round(size * 1e12 / plan["interval_ns"])}
    for kind in ("json", "txt"):
        result = json.loads((metrics / kind / "result.json").read_text())
        with gzip.open(metrics / kind / "timings.json.gz", "rt") as source:
            details = json.load(source)
        points = []
        for commit in details["commits"]:
            arrived = min(len(details["blocks"]), commit["published_ns"] // plan["interval_ns"] + 1)
            backlog = arrived - commit["end_exclusive"]
            points.append([round(backlog * size, 3), round(commit["readers_bytes"] / 2**20, 1)])
        data[kind] = {"points": points, "retry": round(result["worker_loss_ms"]["append"]),
                      "speed": round(result["decimal_MB_per_s"], 1)}
    return data


HTML = """<!doctype html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>100 GB weather replay</title>
<style>
*{box-sizing:border-box}body{background:#f4f5f2;color:#182f37;margin:0;font:16px/1.45 system-ui,sans-serif}
main{max-width:970px;margin:0 auto;padding:30px 20px;font-variant-numeric:tabular-nums}
header{display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap}
h1{font-size:clamp(23px,4vw,34px);letter-spacing:-.035em;margin:0;font-weight:670}
p{margin:.6em 0;color:#465e65}section{margin:12px 0 0;background:white;border:1px solid #d8dedb;padding:15px 18px;border-radius:10px}
small{display:block;color:#4b6269;font-size:13px}b{font-weight:660}svg{display:block;margin-top:5px;overflow:visible;touch-action:pan-y;cursor:crosshair}
button{background:#fff;border:1px solid #b4c2c1;border-radius:6px;padding:7px 12px;color:inherit;cursor:pointer;font:inherit;font-size:14px}
button:hover,button:focus-visible{border-color:#085557;background:#e1f1ef}
nav{display:flex;gap:7px;flex-wrap:wrap}input{accent-color:#273e48;width:100%;margin:10px 0}
.values{font-weight:650;display:flex;gap:16px}.j{color:#006c70}.t{color:#9f426f}
footer{font-size:14px;color:#465e65;margin:14px 0}.key{display:inline-block;background:#fff0cc;padding:0 4px;color:#614f2c}
@media(max-width:560px){main{padding:16px 10px}section{padding:10px 10px}body{font-size:14px}.values{gap:10px}button{padding:6px 9px}}
</style></head><body><main>
<header><h1>100 GB weather replay</h1><b id="rate"></b></header>
<p>Each format replays ten cycles of the same 10 GB NOAA sample. The shaded interval uses
<span class="key">one reader from 20 to 25.2 GB</span> instead of four. The dashed line marks a worker exit at 72 GB.</p>
<header><nav><button id="peak">Peak backlog</button><button id="exit">Worker exit</button><button id="end">Finish</button></nav>
<b id="position"></b></header>
<input id="scrub" aria-label="Published input in gigabytes" type="range" min="0" step="1">
<section><header><b>Backlog after publication</b><div class="values" id="debt"></div></header>
<small>Scheduled input awaiting a Delta commit, in GB</small>
<svg id="a" width="100%" height="172" role="img" aria-label="Unpublished gigabytes by progress"></svg></section>
<section><header><b>Reader memory</b><div class="values" id="mem"></div></header>
<small>Sum of resident memory sampled across active readers after each checkpoint, in MiB</small>
<svg id="b" width="100%" height="172" role="img" aria-label="Sampled reader memory by progress"></svg></section>
<footer>Both horizontal axes show GB processed. Move over a chart or use the slider to inspect a 400 MB commit.
Reader memory can include shared pages. Samples omit the writer and can miss short peaks.</footer>
<p id="summary"></p>
</main>
<script>
const data = __DATA__;
const el=id=>document.getElementById(id), kinds=['json','txt'], colors=['#007b80','#aa4978'];
const n=data.json.points.length, slider=el('scrub'), total=data.step*n;
const peak=data.json.points.map((p,i)=>Math.max(p[0],data.txt.points[i][0]));
slider.max=n-1;
el('rate').textContent=data.rate+' MB/s offered';
el('summary').textContent=kinds.map(k=>k.toUpperCase()+' averaged '+data[k].speed+' MB/s and took '+data[k].retry+' ms to append the lost block after the exit marker.').join(' ');
let selected=peak.indexOf(Math.max(...peak));
function plot(id,field){
 const svg=el(id), w=svg.getBoundingClientRect().width, left=38, right=w-18, top=13, floor=146;
 const cap=Math.max(...kinds.flatMap(k=>data[k].points.map(p=>p[field])));
 const inc=field===0?Math.max(0.5,Math.ceil(cap/2)/2):Math.max(50,Math.ceil(cap/200)*50);
 const x=gb=>left+(right-left)*gb/total, y=v=>floor-(floor-top)*v/(4*inc);
 const text=(a,b,t,align)=>'<text x="'+a+'" y="'+b+'" fill="#465e65" font-size="12" text-anchor="'+align+'">'+t+'</text>';
 const line=(x1,y1,x2,y2,color,pat='')=>'<line x1="'+x1+'" x2="'+x2+'" y1="'+y1+'" y2="'+y2+'" stroke="'+color+'" stroke-dasharray="'+pat+'"/>';
 let out='<rect x="'+x(data.cut)+'" y="'+top+'" width="'+(x(data.restore)-x(data.cut))+'" height="'+(floor-top)+'" fill="#fff0cc"/>';
 for(let i=0;i<=4;i++){
   out+=line(left,y(i*inc),right,y(i*inc),'#dce4e3')+text(left-7,y(i*inc)+4,i*inc,'end');
 }
 for(let i=0;i<=5;i++)out+=text(x(total*i/5),floor+18,Math.round(total*i/5),'middle');
 out+=line(x(data.fault),top,x(data.fault),floor,'#7c6850','5 4');
 const focus=x((selected+1)*data.step);
 out+=line(focus,top,focus,floor,'#253b41');
 kinds.forEach((k,i)=>{
   const points=data[k].points.map((p,j)=>x((j+1)*data.step).toFixed(1)+','+y(p[field]).toFixed(1)).join(' ');
   out+='<polyline points="'+points+'" stroke="'+colors[i]+'" fill="none" stroke-width="2" stroke-linejoin="round"/>';
   out+='<circle cx="'+focus+'" cy="'+y(data[k].points[selected][field])+'" r="4" fill="'+colors[i]+'" stroke="#fff"/>';
 });
 svg.innerHTML=out;
 svg.onpointermove=e=>choose(Math.round((e.clientX-svg.getBoundingClientRect().left-left)*n/(right-left))-1);
 svg.onpointerdown=svg.onpointermove;
}
function choose(i){
 selected=Math.min(n-1,Math.max(0,i));slider.value=selected;
 const value=((selected+1)*data.step).toFixed(1)+' GB processed';
 el('position').textContent=value;slider.setAttribute('aria-valuetext',value);
 ['debt','mem'].forEach((id,f)=>{
  el(id).innerHTML=kinds.map(k=>'<span class="'+k[0]+'">'+k.toUpperCase()+' '+data[k].points[selected][f].toFixed(f?1:3)+'</span>').join('');
 });
 plot('a',0);plot('b',1);
}
slider.oninput=()=>choose(+slider.value);
el('peak').onclick=()=>choose(peak.indexOf(Math.max(...peak)));
el('exit').onclick=()=>choose(Math.floor(data.fault/data.step));
el('end').onclick=()=>choose(n-1);
window.onresize=()=>choose(selected);choose(selected);
</script></body></html>
"""


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metrics", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.output.open("x") as target:
        target.write(HTML.replace("__DATA__", json.dumps(extract(args.metrics), separators=(",", ":"))))
