# Sinh arch.html cho sơ đồ kiến trúc (slide 5 và hình fig:arch). Xuất PDF: Chrome headless --print-to-pdf với @page 2335x780px.
W,H=2335,780
cards=[]; edges=[]; labels=[]
ICON={
'file':'<path d="M7 3h7l5 5v13H7z" fill="none" stroke="#fff" stroke-width="1.8"/><path d="M14 3v5h5" fill="none" stroke="#fff" stroke-width="1.8"/><path d="M9.5 13h7M9.5 16.5h7" stroke="#fff" stroke-width="1.6"/>',
'bolt':'<path d="M13 2 5 14h6l-1 8 8-12h-6z" fill="#fff"/>',
'play':'<circle cx="12" cy="12" r="9" fill="none" stroke="#fff" stroke-width="1.8"/><path d="M10 8l6 4-6 4z" fill="#fff"/>',
'kafka':'<circle cx="8" cy="5" r="2.4" fill="none" stroke="#fff" stroke-width="1.7"/><circle cx="8" cy="12" r="2.4" fill="none" stroke="#fff" stroke-width="1.7"/><circle cx="8" cy="19" r="2.4" fill="none" stroke="#fff" stroke-width="1.7"/><circle cx="16.5" cy="8" r="2.4" fill="none" stroke="#fff" stroke-width="1.7"/><circle cx="16.5" cy="16" r="2.4" fill="none" stroke="#fff" stroke-width="1.7"/><path d="M8 7.4v2.2M8 14.4v2.2M10.2 11l4-2M10.2 13l4 2" stroke="#fff" stroke-width="1.5"/>',
'spark':'<path d="M12 2l2.6 6.4L21 9.5l-5 4.3 1.6 6.7L12 17l-5.6 3.5L8 13.8 3 9.5l6.4-1.1z" fill="#fff"/>',
'db':'<ellipse cx="12" cy="6" rx="7" ry="2.8" fill="none" stroke="#fff" stroke-width="1.8"/><path d="M5 6v12c0 1.5 3.1 2.8 7 2.8s7-1.3 7-2.8V6M5 12c0 1.5 3.1 2.8 7 2.8s7-1.3 7-2.8" fill="none" stroke="#fff" stroke-width="1.8"/>',
'lake':'<path d="M3 15c2.5-2 4-2 6 0s4 2 6 0 4-2 6 0M3 19c2.5-2 4-2 6 0s4 2 6 0 4-2 6 0" fill="none" stroke="#fff" stroke-width="1.8"/><path d="M8 4h8l2 6H6z" fill="none" stroke="#fff" stroke-width="1.7"/>',
'export':'<path d="M4 13v6h16v-6" fill="none" stroke="#fff" stroke-width="1.8"/><path d="M12 15V4M7.5 8.5 12 4l4.5 4.5" fill="none" stroke="#fff" stroke-width="1.8"/>',
'search':'<circle cx="10.5" cy="10.5" r="6" fill="none" stroke="#fff" stroke-width="1.9"/><path d="M15 15l5 5" stroke="#fff" stroke-width="2.2"/>',
'cluster':'<circle cx="7" cy="8" r="2" fill="#fff"/><circle cx="10" cy="5.5" r="1.6" fill="#fff"/><circle cx="5" cy="5" r="1.4" fill="#fff"/><circle cx="17" cy="16" r="2" fill="#fff"/><circle cx="19.5" cy="12.5" r="1.5" fill="#fff"/><circle cx="14.5" cy="19" r="1.5" fill="#fff"/><circle cx="16" cy="6" r="1.7" fill="#fff"/><circle cx="6.5" cy="17" r="1.7" fill="#fff"/>',
'steps':'<path d="M3 20h18" stroke="#fff" stroke-width="1.8"/><rect x="4" y="6" width="4" height="13" fill="#fff"/><rect x="10" y="10" width="4" height="9" fill="#fff"/><rect x="16" y="15" width="4" height="4" fill="#fff"/>',
'chart':'<rect x="4" y="12" width="4" height="8" rx="1" fill="#fff"/><rect x="10" y="6" width="4" height="14" rx="1" fill="#fff"/><rect x="16" y="9" width="4" height="11" rx="1" fill="#fff"/>',
'users':'<circle cx="8" cy="8" r="3" fill="#fff"/><circle cx="16.5" cy="9" r="2.5" fill="#fff"/><path d="M2.5 19c.5-4 3-6 5.5-6s5 2 5.5 6zM12.5 19c.3-3 2-4.8 4-4.8s3.8 1.8 4.3 4.8z" fill="#fff"/>',
'log':'<rect x="3" y="4" width="4" height="4" fill="#fff"/><rect x="9" y="4.5" width="12" height="3" fill="#fff"/><rect x="6" y="10.5" width="4" height="4" fill="#fff"/><rect x="12" y="11" width="9" height="3" fill="#fff"/><rect x="6" y="17" width="4" height="4" fill="#fff"/><rect x="12" y="17.5" width="9" height="3" fill="#fff"/>',
}
def card(x,y,w,h,icon,col,title,sub,code=None,stack=False):
    cards.append(dict(x=x,y=y,w=w,h=h,icon=icon,col=col,title=title,sub=sub,code=code,stack=stack))
def edge(pts,label=None,lp=None,col='#475569',dash=False,both=False,anchor='middle'):
    edges.append(dict(pts=pts,col=col,dash=dash,both=both))
    if label: labels.append((lp,label,anchor))
BL,OR,GR,YL,PU,TE,GY='#4f9dff','#ff8a3d','#2fbf87','#e0b232','#a78bfa','#22b8cf','#8b95a5'
# ---- sources
card(50,210,235,84,'file',BL,'Master data','products, users · CSV',stack=True)
card(50,400,235,84,'bolt',OR,'Transaction events','web events, orders')
card(352,400,202,84,'play',OR,'Kafka Producer','event replay')
card(575,400,190,84,'kafka',OR,'Apache Kafka','message broker')
card(800,210,220,84,'spark',BL,'Spark Batch ETL','batch processing')
card(800,400,220,84,'spark',OR,'Spark Streaming','stream processing')
card(1100,210,190,84,'db',GR,'Data Mart','PostgreSQL')
card(1100,400,190,84,'lake',YL,'Data Lake','Parquet')
card(1400,322,212,84,'cluster',TE,'Segmentation','Spark MLlib')
card(1400,430,212,84,'steps',TE,'Conversion & DQ','Spark SQL')
card(1670,210,210,84,'search',PU,'Elasticsearch','search & analytics')
card(875,632,260,80,'log',GY,'Lag & Benchmark','latency · throughput')
edge([(285,252),(800,252)],'batch load',(542,272))
edge([(285,442),(352,442)])
edge([(554,442),(575,442)])
edge([(765,442),(800,442)])
edge([(1020,240),(1100,240)],'load',(1060,230))
edge([(1020,420),(1060,420),(1060,272),(1100,272)],'upsert',(1060,350))
edge([(1020,464),(1100,464)],'append',(1060,484))
edge([(1290,240),(1670,240)],'export',(1500,230))
edge([(1290,276),(1345,276),(1345,364),(1400,364)],'results',(1338,332),both=True,anchor='end')
edge([(1400,450),(1345,450),(1345,276),(1290,276)])   # kết quả chuyển đổi & đối soát ghi về Data Mart
edge([(1290,470),(1400,470)],'read raw',(1345,490))
edge([(1880,252),(1935,252)],'query',(1907,242))
edge([(2095,252),(2135,252)],'HTTP',(2115,242))
edge([(355,606),(1880,606)])
html=[]
for c in cards:
    st=''
    if c['stack']:
        html.append(f'<div class="card ghost" style="left:{c["x"]-10}px;top:{c["y"]-10}px;width:{c["w"]}px;height:{c["h"]}px"></div>')
    code=f'<div class="code">{c["code"]}</div>' if c['code'] else ''
    html.append(f'''<div class="card" style="left:{c['x']}px;top:{c['y']}px;width:{c['w']}px;height:{c['h']}px;border-left:4px solid {c['col']}">
<div class="ic" style="background:{c['col']}"><svg viewBox="0 0 24 24" width="24" height="24">{ICON[c['icon']]}</svg></div>
<div class="tx"><div class="t">{c['title']}</div><div class="s">{c['sub']}</div>{code}</div></div>''')
svg=[]
for e in edges:
    p=' '.join(f'{x},{y}' for x,y in e['pts'])
    da='stroke-dasharray="7 6"' if e['dash'] else ''
    ms='marker-start="url(#a)"' if e['both'] else ''
    svg.append(f'<polyline points="{p}" fill="none" stroke="{e["col"]}" stroke-width="2.2" {da} marker-end="url(#a)" {ms}/>')
for (x,y),t,a in labels:
    cls='el2' if x>1700 else 'el'
    svg.append(f'<text x="{x}" y="{y}" text-anchor="{a}" class="{cls}">{t}</text>')
out=f'''<!doctype html><html><head><meta charset="utf-8"><style>
body{{margin:0;width:{W}px;height:{H}px;background:#fff;font-family:"Helvetica Neue",Helvetica,Arial,sans-serif;position:relative;overflow:hidden}}
.abs{{position:absolute}}
.phase{{position:absolute;top:14px;color:#2f7de1;font-size:21px;text-align:center}}
.phase:after{{content:"";position:absolute;left:0;right:0;top:36px;height:2px;background:#5b7fb5}}
.panel{{position:absolute;background:#f7f8fa;border:1.5px solid #d5dbe3;border-radius:6px;box-sizing:border-box}}
.plat{{position:absolute;background:#fbfcfd;border:1.5px solid #c9d2de;border-radius:8px;box-sizing:border-box}}
.region{{position:absolute;border:1.6px dashed #8fa8d0;background:#f1f6fd;border-radius:3px}}
.region .lb,.plat .lb{{position:absolute;left:12px;top:8px;color:#334155;font-weight:600;font-size:16px}}
.card{{position:absolute;background:#fff;border:1px solid #dbe1ea;border-radius:6px;box-shadow:0 2px 6px rgba(15,23,42,.10);display:flex;align-items:center;gap:12px;padding:0 12px;box-sizing:border-box;z-index:3}}
.ghost{{background:#f3f5f8;border:1px solid #d5dbe3;box-shadow:none;z-index:2}}
.ic{{flex:0 0 36px;height:36px;border-radius:9px;display:flex;align-items:center;justify-content:center}}
.t{{color:#0f172a;font-size:16.5px;font-weight:600;white-space:nowrap}}
.s{{color:#475569;font-size:13px;margin-top:3px;white-space:nowrap}}
.code{{color:#64748b;font-size:12.5px;margin-top:2px;white-space:nowrap}}
.flow{{position:absolute;color:#4f9dff;font-size:21px}}
svg.edges{{position:absolute;left:0;top:0;z-index:2}}
.el2{{fill:#475467;font-size:13px;font-style:italic}}
.el{{fill:#334155;font-size:13px;font-style:italic;paint-order:stroke;stroke:#fbfcfd;stroke-width:5px}}
.out{{position:absolute;background:#f1f6fd;border:1.5px solid #8fa8d0;border-radius:6px;color:#0f172a;text-align:center;box-sizing:border-box;padding-top:14px;z-index:3}}
.out .h{{font-size:17px;color:#334155;font-weight:600}} .out .b{{font-size:22px;margin-top:8px;font-weight:600}} .out .s2{{font-size:14px;color:#475569;margin-top:4px}}
</style></head><body>
<div class="phase" style="left:20px;width:280px">Prepare</div>
<div class="phase" style="left:325px;width:455px">Ingest</div>
<div class="phase" style="left:800px;width:505px">Process &amp; Store</div>
<div class="phase" style="left:1385px;width:242px">Analyze</div>
<div class="phase" style="left:1655px;width:660px">Serve &amp; Visualize</div>
<div class="panel" style="left:20px;top:150px;width:280px;height:400px"><div style="position:absolute;left:14px;top:12px;color:#334155;font-weight:600;font-size:16px">Data sources</div></div>
<div class="plat" style="left:325px;top:72px;width:1585px;height:672px">
  <div style="position:absolute;right:24px;top:14px;text-align:right;color:#0f172a;font-size:21px;font-weight:700;line-height:1.3">Docker Compose Platform<br><span style="font-weight:400;font-size:16px;color:#475569">Single host · Spark Standalone: 1 master, 2 workers</span></div>
</div>
<div class="region" style="left:340px;top:160px;width:695px;height:385px"><div class="lb">Ingest &amp; Processing</div></div>
<div class="region" style="left:1085px;top:160px;width:220px;height:385px"><div class="lb">Storage</div></div>
<div class="region" style="left:1655px;top:160px;width:240px;height:175px"><div class="lb">Serving</div></div>
<div class="region" style="left:1385px;top:292px;width:242px;height:253px"><div class="lb">Analyze (Spark)</div></div>
<div class="flow" style="left:460px;top:202px">Batching</div>
<div class="flow" style="left:288px;top:412px;font-size:14px">Streaming</div>
<div class="abs" style="left:355px;top:570px;width:1525px;text-align:center;color:#0f172a;font-size:21px;z-index:3">Monitoring</div>
<div class="out" style="left:1935px;top:172px;width:160px;height:160px"><div class="h">Dashboards</div>
 <svg viewBox="0 0 24 24" width="52" height="52" style="position:static;margin-top:8px"><rect x="3" y="12" width="5" height="9" rx="1" fill="#f5b83d"/><rect x="9.5" y="5" width="5" height="16" rx="1" fill="#ffd76a"/><rect x="16" y="9" width="5" height="12" rx="1" fill="#e89c1c"/></svg>
 <div class="b">Kibana</div><div class="s2">BI · Data quality · Ops</div></div>
<div class="out" style="left:2135px;top:187px;width:180px;height:130px"><div class="h">Consumers</div>
 <svg viewBox="0 0 24 24" width="44" height="44" style="position:static;margin-top:6px">{ICON['users'].replace('#fff','#334155')}</svg>
 <div class="s2">Business &amp; data analysts</div></div>
<svg class="edges" width="{W}" height="{H}"><defs><marker id="a" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0L10 5L0 10z" fill="context-stroke"/></marker></defs>{''.join(svg)}</svg>
{''.join(html)}
<div class="abs" style="left:350px;top:750px;color:#2f7de1;font-size:14px">TheLook e-commerce · big data pipeline</div>
</body></html>'''
open('arch.html','w').write(out)
