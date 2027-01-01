"""주간 리포트: data.json(지표) + content.json(글) → 검사 → HTML.

python weekly/report.py build 2026-12-29 out.html   # 한 편을 검사하고 만든다. 어긋나면 종료 코드 1
python weekly/report.py look out.html 폴더          # PC·휴대폰 화면을 찍고 가로 넘침·오류를 검사한다
python weekly/report.py site site                 # 모든 리포트와 목록을 site/weekly/에 만든다 (Pages 배포용)
python weekly/report.py --test

글 속 대시보드 숫자는 손으로 적지 않고 {{키}} 토큰으로 넣는다.
  {{DGS10}} 현재값 · {{DGS10:prev}} 비교한 값 · {{DGS10:date}} 기준일 · {{DGS10:pct5}} 5년 내 위치
  {{DGS10:chg}} 변화(일간·주간=1주, 월간 이상=직전 발표 대비) · :m1 :m3 :y1 · 뒤에 :abs를 붙이면 부호 없이
웹에서 찾은 사실 뒤에는 [[출처id]]를 단다.
"""
import html, json, os, re, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
GROUPS = ["유동성", "투자", "물가", "경기침체"]
TOKEN = re.compile(r"\{\{(\w+)(?::(\w+))?(?::(abs))?\}\}")
CITE = re.compile(r"\[\[(\w+)\]\]")
MARK = re.compile(r"\[([+-])(.+?)\1\]")   # [+버팀목이 되는 쪽+] [-부담이 되는 쪽-]
# 값이 오를 때 시장과 경기에 버팀목(+)인지 부담(-)인지. 해석이 갈리는 지표(버핏 지표, 마진부채, 임금, 단기채 보유, 금)는 일부러 뺐다
TONE = {k: 1 for k in "BS NET_LIQ RESERVES M2 M2_YOY GM2_TOTAL RSAFS INDPRO UMCSENT DGORDER PAYEMS JOLTS QUITS".split()} | {k: -1 for k in
        "RRP TGA SRF DISC_WIN SOFR_SPR HY_OAS BBB_OAS IG_OAS NFCI VIX FEDFUNDS DGS3MO SOFR DGS2 DGS10 DFII10 TERM_PREMIUM CCDELQ ICSA_R CCSA CPI_ALL CPI_CORE STICKY SHELTER PCE_ALL PCE_CORE PPI OIL INTEREST_GDP INTEREST_GDP_EST".split()}
NUMBER = re.compile(r"\d[\d,.]*\s*(?:%|bp|달러|조|억|만|배럴|천 명|천 건)")
BANNED = re.compile(r"(?<!순)매[수도](?!자)|진입|청산|손절|익절|목표가|손익비|비중(?:을|은)? ?(?:늘|줄|확대|축소)")
SECRET = re.compile(r"sk-ant-[\w-]{8,}|gh[pousr]_\w{20,}|github_pat_\w{20,}")
UP, DOWN = re.compile(r"올랐|올라|오르|늘었|늘어|상승|증가|확대|커졌|높아"), re.compile(r"내렸|내려|내리|줄었|줄어|하락|감소|축소|작아|낮아|떨어")


def people(n):
    n = round(n / 1000) * 1000
    man, cheon = n // 10000, n % 10000 // 1000
    if man >= 10000: return f"{man // 10000}억 {man % 10000:,}만"
    return " ".join(x for x in (f"{man:,}만" if man else "", f"{cheon}천" if cheon else "") if x) or "0"


def fmt(v, unit, change=False):
    a, s = abs(v), "-" if v < 0 else ""
    if unit == "$B": return s + (f"{a / 1000:,.2f}조 달러" if a >= 1000 else f"{a * 10:,.0f}억 달러")
    if unit in ("천 건", "천 명"): return s + people(a * 1000) + " " + unit[-1]
    if unit == "%": return f"{s}{a:.2f}%" + ("p" if change else "")
    if unit == "%p": return f"{s}{a:.2f}%p"
    if unit == "%GDP": return f"{s}{a:.1f}%" + ("p" if change else "")
    if unit == "bps": return f"{s}{a:.0f}bp"
    if unit == "$/배럴": return f"{s}{a:.2f}달러"
    if unit in ("t", "계약"): return f"{s}{a:,.0f}{unit}"
    return f"{s}{a:,.2f}{unit}" if unit != "일" else f"{s}{a:.0f}일"


def day(d, freq):
    y, m, dd = d.split("-")
    return f"{int(y)}년 {int(m)}월" if freq == "월간" else f"{int(y)}년 {(int(m) + 2) // 3}분기" if freq == "분기" else f"{y}년" if freq == "연간" else f"{int(m)}월 {int(dd)}일"


def value(ind, key, field, absolute):
    r = ind[key]
    if not field: return fmt(r["value"], r["unit"])
    if field == "prev": return fmt(r["prev"], r["unit"])
    if field == "date": return day(r["date"], r["freq"])
    if field == "pct5": return str(r["pct5"])
    v = r[field]
    return fmt(abs(v), r["unit"], True) if absolute else ("+" if v > 0 else "") + fmt(v, r["unit"], True)


def tone(key, r):
    """(색 이름, 낱말). 평소 움직임의 1/4도 안 되는 변화는 제자리로 보고 색을 넣지 않는다."""
    t = TONE.get(key, 0) * r["chg"] if (r["times"] or 0) >= .25 else 0
    return ("good", "버팀목") if t > 0 else ("bad", "부담") if t < 0 else ("", "")


def ago(r): return "1주 전보다" if r["freq"] in ("일간", "주간") else "직전 발표보다"


def strings(x):
    if isinstance(x, str): yield x
    elif isinstance(x, dict):
        for v in x.values(): yield from strings(v)
    elif isinstance(x, list):
        for v in x: yield from strings(v)


def check(c, data):
    ind, bad, ids = data["indicators"], [], {s["id"] for s in c["sources"]}
    prose = {k: v for k, v in c.items() if k not in ("sources", "date")}
    used = set()
    for t in strings(prose):
        for m in TOKEN.finditer(t):
            try: value(ind, *m.groups())
            except (KeyError, TypeError, AttributeError): bad.append(f"없는 지표나 값: {m.group()}"); continue
            if m[3]:
                v, after = ind[m[1]][m[2]], t[m.end():m.end() + 14]
                if (v < 0 and UP.search(after)) or (v > 0 and DOWN.search(after)): bad.append(f"방향이 반대: {m.group()}{after} (실제 {v:+.3g})")
        used |= set(CITE.findall(t))
        if re.search(r"\[[+-]|[+-]\]", MARK.sub("", t)): bad.append(f"색 표시의 짝이 안 맞는다: {t[:60]}")
        plain = TOKEN.sub("", t)
        if NUMBER.search(plain) and not CITE.search(t): bad.append(f"출처도 토큰도 없는 숫자: {plain[:60]}")
        bad += [f"금지 표현 '{m.group()}': {t[:60]}" for m in BANNED.finditer(t)]
    bad += [f"목록에 없는 출처: {i}" for i in used - ids] + [f"본문에서 쓰지 않은 출처: {i}" for i in ids - used]
    bad += [f"https가 아닌 링크: {s['url']}" for s in c["sources"] if not s["url"].startswith("https://")]
    bad += [f"출처 없는 뉴스: {n['title']}" for n in c["news"] if not CITE.search(n["body"])]
    bad += [f"없는 차트 지표: {g['key']}" for s in c["sections"] for g in s["charts"] if g["key"] not in ind]
    bad += [f"제목에는 색 표시를 쓰지 않는다: {c[k]}" for k in ("headline",) if MARK.search(c.get(k, ""))]
    raw = json.dumps(c, ensure_ascii=False)
    if SECRET.search(raw) or any(len(v) > 12 and v in raw for k, v in os.environ.items() if k.endswith(("_TOKEN", "_KEY"))): bad.append("열쇠로 보이는 글자가 들어 있다")
    if [s["group"] for s in c["sections"]] != GROUPS: bad.append(f"sections 순서는 {GROUPS}여야 한다")
    return bad


def movers(ind, since):
    """이번 주 새로 나온 값 가운데 평소보다 크게 움직인 지표 (평소 = 최근 약 5년의 평균 움직임)."""
    skip = ("SOV_", "CB_GOLD", "GM2")   # 연간·국가별 통계는 '이번 주 변화'로 읽히지 않는다
    rows = [(k, r) for k, r in ind.items() if r["times"] and r["times"] >= 1.5 and r["released"] >= since and not k.startswith(skip)]
    return sorted(rows, key=lambda x: -x[1]["times"])[:10]


def chart(g, ind):
    r = ind[g["key"]]; cls, word = tone(g["key"], r); move = value(ind, g["key"], "chg", False)
    move = f"{ago(r)} {move}" if re.search("[1-9]", move) else ago(r).replace("보다", "와 같은 수준")
    pts = r["pts"]; W, H, L, R, T, B = 360, 190, 8, 52, 14, 24
    ref = g.get("ref"); vs = [p[1] for p in pts] + ([ref["value"]] if ref else [])
    lo, hi = min(vs), max(vs); pad = (hi - lo or 1) * .08; lo, hi = lo - pad, hi + pad
    x = lambda i: L + i / max(1, len(pts) - 1) * (W - L - R); y = lambda v: T + (hi - v) / (hi - lo) * (H - T - B)
    short = lambda v: f"{v / 1000:,.1f}조" if r["unit"] == "$B" and hi >= 1000 else f"{v * 10:,.0f}억" if r["unit"] == "$B" else f"{v / 1e5:.2f}억" if r["unit"].startswith("천") and hi >= 1e5 else f"{v / 10:,.0f}만" if r["unit"].startswith("천") else f"{v:,.0f}" if hi - lo > 12 else f"{v:.1f}" if hi - lo > 1 else f"{v:.2f}"
    ys = [lo + (hi - lo) * f for f in (.12, .5, .88)]
    if ref: ys = [v for v in ys if abs(y(v) - y(ref["value"])) > 16]   # 기준선 글자와 겹치는 눈금은 뺀다
    grid = "".join(f'<line x1="{L}" x2="{W - R}" y1="{y(v):.1f}" y2="{y(v):.1f}" class="grid"/><text x="{W - R + 7}" y="{y(v) + 4:.1f}" class="tick">{short(v)}</text>' for v in ys)
    years = [(i, p[0][:4]) for i, p in enumerate(pts) if i and p[0][:4] != pts[i - 1][0][:4]]
    grid += "".join(f'<line x1="{x(i):.1f}" x2="{x(i):.1f}" y1="{T}" y2="{H - B}" class="grid"/><text x="{x(i) + 4:.1f}" y="{H - 7}" class="tick">{t}</text>' for i, t in years)
    if ref: grid += f'<line x1="{L}" x2="{W - R}" y1="{y(ref["value"]):.1f}" y2="{y(ref["value"]):.1f}" class="ref"/><text x="{L + 2}" y="{y(ref["value"]) - 5:.1f}" class="tick">{html.escape(ref["label"])}</text>'
    path = "M" + "L".join(f"{x(i):.1f} {y(p[1]):.1f}" for i, p in enumerate(pts))
    tip = json.dumps([[round(x(i), 1), round(y(p[1]), 1), day(p[0], r["freq"]) if r["freq"] in ("월간", "분기") else p[0], fmt(p[1], r["unit"])] for i, p in enumerate(pts)], ensure_ascii=False)
    label = f"{g['title']}, 최근 {pts[0][0][:7]}부터 {day(r['date'], r['freq'])}까지. 현재 {fmt(r['value'], r['unit'])}"
    return (f'<figure class="chart"><figcaption><b>{html.escape(g["title"])}</b><span class="now" data-now="{fmt(r["value"], r["unit"])}">{fmt(r["value"], r["unit"])}</span></figcaption>'
            f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="{html.escape(label, quote=True)}" data-p="{html.escape(tip, quote=True)}"><path d="{path}L{x(len(pts) - 1):.1f} {H - B}L{L} {H - B}Z" class="area"/>{grid}<path d="{path}" class="line"/>'
            f'<line class="cross" y1="{T}" y2="{H - B}" x1="0" x2="0"/><circle class="dot" cx="{x(len(pts) - 1):.1f}" cy="{y(pts[-1][1]):.1f}" r="4"/></svg><div class="foot"><p class="when">{day(r["date"], r["freq"])} 기준</p><p class="{cls}">{move}{" " + word if word else ""}</p></div></figure>')


CSS = """
/* stock-etf-trading 심리 리포트와 같은 테마: 남색 첫 화면, 명조 제목, 청회색 바탕에 흰 판, 강조는 파랑 하나. 어두운 화면 설정도 그대로 따른다 */
:root{--bg:#eef1f5;--panel:#fff;--sunk:#e4e9f0;--ink:#0f1a2a;--muted:#536075;--line:#d3dae4;--accent:#1f4f8a;--bull:#137044;--bear:#b8352a;--tint:rgba(31,79,138,.1);--h-bg:#0c1522;--h-bg2:#13233a;
--display:"Nanum Myeongjo","Batang",serif;--sans:"IBM Plex Sans KR","Malgun Gothic",system-ui,sans-serif;--mono:"IBM Plex Mono","IBM Plex Sans KR",Consolas,monospace;color-scheme:light}
@media(prefers-color-scheme:dark){:root{--bg:#0a0f17;--panel:#111a26;--sunk:#0d1520;--ink:#e7ecf3;--muted:#95a2b6;--line:#223042;--accent:#86b2ee;--bull:#55c98d;--bear:#f2806f;--tint:rgba(134,178,238,.12);--h-bg:#070c14;--h-bg2:#0f1c2f;color-scheme:dark}}
*{box-sizing:border-box;margin:0;padding:0}html,body{overflow-x:clip}html{scroll-behavior:smooth}
body{background:var(--bg);color:var(--ink);font:400 16px/1.7 var(--sans);word-break:keep-all;overflow-wrap:anywhere}
a{color:var(--accent);text-underline-offset:3px}:focus-visible{outline:2px solid var(--accent);outline-offset:3px}
.in{max-width:1080px;margin:0 auto;padding:0 16px}p{max-width:52em}
h1,h2,.regime h3{font-family:var(--display);font-weight:800;text-wrap:balance}h1{font-size:clamp(1.8rem,4.2vw,3.1rem);line-height:1.22;letter-spacing:-.01em}h2{font-size:clamp(1.4rem,2.6vw,1.85rem);line-height:1.3;margin-bottom:16px}h3{font-size:1rem;line-height:1.6;font-weight:600;margin-bottom:3px}
.hero{--ink:#eef2f8;--muted:#9aa8bd;--line:rgba(154,168,189,.18);--accent:#86b2ee;--bull:#5fd39a;--bear:#ff8b7b;--tint:rgba(134,178,238,.12);--panel:#0c1522;background:radial-gradient(120% 90% at 85% 0%,var(--h-bg2),var(--h-bg) 60%);color:var(--ink)}
.hero .in{padding-top:22px;padding-bottom:28px}.top{display:flex;justify-content:space-between;gap:16px;font-size:.88rem;margin-bottom:38px}.top a{color:var(--muted);text-decoration:none}.top a:hover{color:var(--ink);text-decoration:underline}
.lead{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,480px);gap:24px 48px;align-items:start}.meta{color:var(--muted);font-size:.9rem;margin-top:14px}.lede{font-size:1.04rem;margin-top:22px}
#copy{margin-top:22px;min-width:11.5em;min-height:44px;padding:0 20px;font:600 .95rem var(--sans);color:#0c1522;background:var(--ink);border:0;border-radius:8px;cursor:pointer}#copy:hover{background:#fff}#copy:active{background:var(--muted)}
.hero .chart{background:none;border:0;padding:0}.hero .chart figcaption{display:grid;justify-content:stretch;gap:4px;text-align:right}.hero .chart b{font-weight:400;font-size:.95rem;color:var(--muted)}.hero .now{order:-1;font-size:clamp(2.4rem,5.5vw,4rem);font-weight:500;line-height:1.05;letter-spacing:-.03em}
.areas{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));border-top:1px solid var(--line);margin-top:32px}.areas a{padding:18px 20px 4px;color:var(--muted);font-size:.85rem;line-height:1.65;text-decoration:none;border-left:1px solid var(--line)}.areas a:first-child{padding-left:0;border-left:0}
.areas b{display:block;font-size:1.1rem;font-weight:600;color:var(--ink);margin-bottom:4px}.areas a:hover b{text-decoration:underline;text-underline-offset:4px}
.band{padding-top:60px}.band:last-child{padding-bottom:72px}.sub{color:var(--muted);margin:-10px 0 18px}
.points{list-style:none}.points,.items{border-top:1px solid var(--line)}.points li,.item{padding:15px 0;border-bottom:1px solid var(--line)}.points p,.item p{font-size:.95rem;color:var(--muted)}
.body p+p{margin-top:12px}.body .state{font-size:1.06rem;font-weight:600}
.regime{margin-top:28px;background:var(--tint);border-radius:12px;padding:22px 24px}.regime h3{font-size:1.25rem;color:var(--accent);margin-bottom:10px}
.chart,.fig{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:14px 16px}.charts{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px;margin-top:24px}
.chart figcaption{display:flex;justify-content:space-between;gap:10px;align-items:baseline}.chart b{font-size:.95rem;font-weight:600}.now{font-family:var(--mono);font-size:1.1rem;white-space:nowrap;word-spacing:-.3em}.chart svg{width:100%;height:auto;display:block;touch-action:pan-y;margin-top:8px}.foot{display:flex;justify-content:space-between;gap:10px;font-size:.8rem;color:var(--muted)}p.good,p.bad{font-weight:600}span.good,p.good,.good td:nth-child(3){color:var(--bull)}span.bad,p.bad,.bad td:nth-child(3){color:var(--bear)}.good .bar{background:var(--bull)}.bad .bar{background:var(--bear)}td:nth-child(3) small{color:inherit}
.grid{stroke:var(--line)}.tick{fill:var(--muted);font:10px var(--mono);word-spacing:-.3em}.area{fill:var(--tint)}.line{fill:none;stroke:var(--accent);stroke-width:1.8;stroke-linejoin:round}.ref{stroke:var(--muted);stroke-dasharray:4 4}.dot{fill:var(--accent);stroke:var(--panel);stroke-width:2}.cross{stroke:var(--muted);opacity:0}svg.on .cross{opacity:1}
table{border-collapse:collapse;width:100%;font-size:.9rem}th,td{padding:9px 0 9px 16px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}tr:last-child td{border-bottom:0}th{font-weight:500;color:var(--muted)}td{font-variant-numeric:tabular-nums}
th:first-child,td:first-child{text-align:left;padding-left:0;white-space:normal}td:first-child{font-weight:600}td small{display:block;font-size:.8rem;font-weight:400;color:var(--muted);line-height:1.4}.bar{display:block;height:5px;border-radius:3px;background:var(--accent);margin:4px 0 0 auto}
.row{display:grid;grid-template-columns:8.6em minmax(0,1fr);gap:4px 16px}.row time{font-size:.9rem;font-variant-numeric:tabular-nums;color:var(--muted)}.item .effect{margin-top:8px;background:var(--sunk);border-radius:6px;padding:7px 12px;font-size:.9rem}.effect b{color:var(--ink);font-weight:600}
.cite{font-size:.72rem;vertical-align:super;line-height:0;text-decoration:none;padding:0 2px;font-weight:600}.src,.notes{font-size:.84rem;color:var(--muted)}.src{padding-left:26px}.notes{list-style:none;margin-bottom:48px}.src li,.notes li{padding:3px 0}.src li:target{background:var(--tint)}
.list a{text-decoration:none}.list h2{font-size:1.3rem;margin:0}
@media(max-width:760px){.lead,.charts{grid-template-columns:minmax(0,1fr)}.hero .chart figcaption{text-align:left}.areas{grid-template-columns:repeat(2,minmax(0,1fr))}.areas a{padding:14px 0 14px 16px}.areas a:nth-child(odd){padding-left:0;padding-right:16px;border-left:0}.areas a:nth-child(n+3){border-top:1px solid var(--line)}}
@media(max-width:640px){.band{padding-top:48px}.row{grid-template-columns:minmax(0,1fr)}.regime{padding:18px}table,tbody{display:block}thead{display:none}tr{display:grid;grid-template-columns:1fr auto;padding:11px 0;border-bottom:1px solid var(--line)}tr:last-child{border:0}td{border:0;padding:1px 0}td:nth-child(3){text-align:left}td:nth-child(5){display:none}}
@media(prefers-reduced-motion:reduce){html{scroll-behavior:auto}}
"""
JS = """
document.querySelectorAll('svg[data-p]').forEach(s=>{const p=JSON.parse(s.dataset.p),c=s.querySelector('.cross'),d=s.querySelector('.dot'),f=s.closest('figure'),n=f.querySelector('.now'),w=f.querySelector('.when'),w0=w.textContent,l=p[p.length-1];
const at=q=>{d.setAttribute('cx',q[0]);d.setAttribute('cy',q[1]);c.setAttribute('x1',q[0]);c.setAttribute('x2',q[0])};
s.addEventListener('pointermove',e=>{const b=s.getBoundingClientRect(),x=(e.clientX-b.left)/b.width*360;const q=p.reduce((a,z)=>Math.abs(z[0]-x)<Math.abs(a[0]-x)?z:a);at(q);s.classList.add('on');n.textContent=q[3];w.textContent=q[2]});
s.addEventListener('pointerleave',()=>{at(l);s.classList.remove('on');n.textContent=n.dataset.now;w.textContent=w0})});
const B=document.getElementById('copy'),B0=B.textContent;let T;
B.addEventListener('click',async()=>{const t=JSON.parse(document.getElementById('plain').textContent);let ok=true;
try{await navigator.clipboard.writeText(t)}catch{const a=document.createElement('textarea');a.value=t;a.readOnly=true;a.style.cssText='position:fixed;top:0;opacity:0';document.body.append(a);a.select();ok=document.execCommand('copy');a.remove();B.focus()}
B.textContent=ok?'복사했습니다':'복사하지 못했습니다';clearTimeout(T);T=setTimeout(()=>B.textContent=B0,2500)});
"""

HOME = "https://xpressionsuper.github.io/macro-dashboard/"
HEAD = ('<!doctype html><html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{title}</title>'
        '<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Nanum+Myeongjo:wght@800&family=IBM+Plex+Sans+KR:wght@400;500;600&family=IBM+Plex+Mono:wght@400;500&display=swap">'
        '<style>{css}</style></head><body>')


def plain(c, data, order):
    """복사 버튼이 넘겨주는 글. AI에 붙여 넣을 수 있게 차트는 숫자로, 출처는 주소까지 적는다."""
    ind = data["indicators"]
    def tx(t):
        t = MARK.sub(r"\2", TOKEN.sub(lambda m: value(ind, *m.groups()), t))
        return CITE.sub(lambda m: f"[{order.index(m[1]) + 1}]", t)
    pairs = lambda xs: [f"### {tx(x['title'])}\n{tx(x['body'])}" for x in xs]
    dated = lambda n: f"### {n['when']}: {tx(n['title'])}\n{tx(n['body'])}" + (f"\n지표로 보면: {tx(n['effect'])}" if n.get("effect") else "")
    def line(title, k):
        r = ind[k]; word = tone(k, r)[1]
        past = [f"{n} 전 대비 {value(ind, k, f, False)}" for n, f in (("1개월", "m1"), ("3개월", "m3"), ("1년", "y1")) if r.get(f) is not None]
        return f"- {title}: {fmt(r['value'], r['unit'])} ({day(r['date'], r['freq'])} 기준), {ago(r)} {value(ind, k, 'chg', False)}" + (f"({word})" if word else "") + "".join(", " + x for x in past) + (f", 최근 5년 값 중 순위 {r['pct5']}(0 최저, 100 최고)" if r.get("pct5") is not None else "")
    src = {s["id"]: s for s in c["sources"]}
    P = [f"# {tx(c['headline'])}", f"주간 매크로 리포트, {c['date']} 발행. 지표 수집 {data['made']}. {HOME}weekly/{c['date']}/", tx(c["lede"]),
         "## 이번 주 핵심", *pairs(c["points"]), *pairs([c["regime"]])]
    top = movers(ind, c["since"])
    if top: P += [f"## 이번 주 크게 움직인 지표\n{c['since']} 이후 새로 나온 값 가운데 평소 움직임의 1.5배 이상 변한 것. 버팀목과 부담은 시장과 경기에 주는 영향.", "\n".join(line(r["name"], k) + f", 평소 움직임의 {r['times']:.1f}배" for k, r in top)]
    for s in c["sections"]: P += [f"## {s['group']}", tx(s["state"]), *map(tx, s["body"]), "\n".join(line(x["title"], x["key"]) for x in s["charts"])]
    P += ["## 무슨 일이 있었나", *map(dated, c["news"]), "## 서로 엇갈리는 신호", *pairs(c["conflicts"])]
    if c.get("review"): P += ["## 지난주에 지켜보자고 한 것", *pairs(c["review"])]
    P += ["## 다가오는 일정 (한국 시간)", *map(dated, c["calendar"]), "## 다음 리포트에서 확인할 것", *pairs(c["watch"]),
          "## 읽을 때 주의할 점", "\n".join("- " + tx(n) for n in c["notes"]),
          "## 출처", "\n".join(f"[{n}] {src[i]['title']}, {src[i]['publisher']}, {src[i]['url']}" for n, i in enumerate(order, 1))]
    return "\n\n".join(P)


def render(c, data):
    ind = data["indicators"]; order = []
    for t in strings({k: v for k, v in c.items() if k != "sources"}):
        for i in CITE.findall(t):
            if i not in order: order.append(i)

    def tx(t):
        t = html.escape(TOKEN.sub(lambda m: value(ind, *m.groups()), t))
        t = MARK.sub(lambda m: f'<span class="{"good" if m[1] == "+" else "bad"}">{m[2]}</span>', t)
        return CITE.sub(lambda m: f'<a class="cite" href="#s-{m[1]}" aria-label="출처 {order.index(m[1]) + 1}">{order.index(m[1]) + 1}</a>', t)

    item = lambda t, b: f'<div class="item"><h3>{tx(t)}</h3><p>{tx(b)}</p></div>'
    dated = lambda n, extra="": f'<div class="item row"><time>{html.escape(n["when"])}</time><div><h3>{tx(n["title"])}</h3><p>{tx(n["body"])}</p>{extra}</div></div>'
    band = lambda title, body, attr="": f'<section class="band"{attr}><div class="in"><h2>{title}</h2>{body}</div></section>'
    items = lambda xs: '<div class="items">' + "".join(xs) + "</div>"
    since, top = c["since"], movers(ind, c["since"])
    g = {name: f"g{i}" for i, name in enumerate(GROUPS)}
    home = {x["key"]: s["group"] for s in c["sections"] for x in s["charts"]}   # 표의 영역 이름을 본문 차트가 실린 곳과 맞춘다
    rows = "".join(f'<tr class="{tone(k, r)[0]}"><td>{html.escape(r["name"])}<small>{home.get(k, r["group"])}</small></td><td>{fmt(r["value"], r["unit"])}</td><td>{ago(r)} {value(ind, k, "chg", False)}<small>{tone(k, r)[1]}</small></td>'
                   f'<td>평소의 {r["times"]:.1f}배<span class="bar" style="width:{r["times"] / top[0][1]["times"] * 84:.0f}px"></span></td><td>{day(r["date"], r["freq"])}</td></tr>' for k, r in top)
    m = TOKEN.search(c["headline"])   # 첫 화면의 큰 숫자: 제목에 나온 지표, 없으면 가장 크게 움직인 지표
    k = m[1] if m else top[0][0] if top else c["sections"][0]["charts"][0]["key"]
    H = [f'<div class="lead"><div><h1>{tx(c["headline"])}</h1><p class="meta">{c["date"]} 발행, 지표 {len(ind)}개를 {data["made"]}에 수집</p><p class="lede">{tx(c["lede"])}</p><button type="button" id="copy" aria-live="polite">리포트 전체 복사</button></div>'
         + chart(dict(key=k, title=ind[k]["name"]), ind) + "</div>"
         '<nav class="areas" aria-label="영역별 요약">' + "".join(f'<a href="#{g[s["group"]]}"><b>{s["group"]}</b>{tx(CITE.sub("", s["state"]))}</a>' for s in c["sections"]) + "</nav></div></header>",
         '<section class="band"><div class="in"><h2>이번 주 핵심</h2><ol class="points">' + "".join(f'<li><h3>{tx(p["title"])}</h3><p>{tx(p["body"])}</p></li>' for p in c["points"]) + "</ol>"
         f'<div class="regime"><h3>{tx(c["regime"]["title"])}</h3><p>{tx(c["regime"]["body"])}</p></div></div></section>']
    if top: H.append(band("이번 주 크게 움직인 지표", f'<p class="sub">{since} 이후 새로 나온 값 가운데 최근 약 5년의 평균 움직임보다 1.5배 이상 크게 변한 것. <span class="good">초록</span>은 시장과 경기에 버팀목, <span class="bad">빨강</span>은 부담이 되는 쪽입니다.</p><div class="fig"><table><thead><tr><th>지표</th><th>현재</th><th>변화</th><th>평소와 비교</th><th>기준일</th></tr></thead><tbody>{rows}</tbody></table></div>'))
    for s in c["sections"]:
        H.append(band(s["group"], f'<div class="body"><p class="state">{tx(s["state"])}</p>' + "".join(f"<p>{tx(b)}</p>" for b in s["body"]) + "</div>"
                      + '<div class="charts">' + "".join(chart(x, ind) for x in s["charts"]) + "</div>", f' id="{g[s["group"]]}"'))
    H.append(band("무슨 일이 있었나", items(dated(n, f'<p class="effect"><b>지표로 보면</b> {tx(n["effect"])}</p>') for n in c["news"])))
    H.append(band("서로 엇갈리는 신호", items(item(x["title"], x["body"]) for x in c["conflicts"])))
    if c.get("review"): H.append(band("지난주에 지켜보자고 한 것", items(item(x["title"], x["body"]) for x in c["review"])))
    H.append(band("다가오는 일정", items(dated(n) for n in c["calendar"])))
    H.append(band("다음 리포트에서 확인할 것", items(item(x["title"], x["body"]) for x in c["watch"])))
    notes = '<ul class="notes">' + "".join(f"<li>{tx(n)}</li>" for n in c["notes"]) + "</ul>"
    src = {s["id"]: s for s in c["sources"]}
    H.append(band("읽을 때 주의할 점", notes + '<h2>출처</h2><ol class="src">' + "".join(f'<li id="s-{i}"><a href="{html.escape(src[i]["url"], quote=True)}" rel="noopener">{html.escape(src[i]["title"])}</a>, {html.escape(src[i]["publisher"])}</li>' for i in order) + "</ol>"))
    title = html.escape(re.sub(r"\[\[\w+\]\]", "", TOKEN.sub(lambda m: value(ind, *m.groups()), c["headline"])))
    return (HEAD.format(title=title, css=CSS) + f'<main><header class="hero"><div class="in"><div class="top"><a href="{HOME}weekly/">주간 매크로 리포트</a><a href="{HOME}">대시보드 보기</a></div>{"".join(H)}</main><script type="application/json" id="plain">{json.dumps(plain(c, data, order), ensure_ascii=False).replace("<", chr(92) + "u003c")}</script><script>{JS}</script></body></html>')


def build(date, out):
    f = ROOT / date
    data, c = (json.loads((f / n).read_text(encoding="utf-8")) for n in ("data.json", "content.json"))
    bad = check(c, data)
    if c["date"] != date: bad.append("date가 폴더 이름과 다르다")
    if bad: print("\n".join("실패: " + b for b in bad)); return 1
    Path(out).write_text(render(c, data), encoding="utf-8"); print("통과:", out); return 0


def look(page, out):
    from playwright.sync_api import sync_playwright
    bad = []; Path(out).mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        b = p.chromium.launch(channel="msedge" if sys.platform == "win32" else "chrome")
        for w in (1280, 390):
            g = b.new_page(viewport=dict(width=w, height=900))
            g.on("pageerror", lambda e: bad.append(f"스크립트 오류: {e}"))
            g.goto(Path(page).resolve().as_uri()); g.wait_for_timeout(1000)
            # body가 overflow-x:clip이라 문서 폭으로는 넘침이 안 보인다. 요소마다 오른쪽 끝을 잰다
            bad += [f"{w}px 화면에서 가로로 넘침: {t}" for t in g.evaluate("[...document.querySelectorAll('main *')].filter(e=>e.getBoundingClientRect().right>innerWidth+1).map(e=>e.textContent.slice(0,40)).slice(0,3)")]
            g.screenshot(path=f"{out}/{w}.png", full_page=True)
        b.close()
    print("\n".join("실패: " + x for x in bad) or f"화면 통과: {out}"); return 1 if bad else 0


def site(out):
    """발행된 글은 다시 검사하지 않는다. 검사 규칙이 바뀌어도 지난 글과 매일 배포가 멈추지 않게."""
    rows = []
    for f in sorted(ROOT.glob("20*/content.json"), reverse=True):
        c, data = json.loads(f.read_text(encoding="utf-8")), json.loads((f.parent / "data.json").read_text(encoding="utf-8"))
        d = Path(out) / "weekly" / f.parent.name; d.mkdir(parents=True, exist_ok=True)
        page = render(c, data); (d / "index.html").write_text(page, encoding="utf-8")
        rows.append(f'<li><a href="{f.parent.name}/"><h2>{re.search("<title>(.*?)</title>", page)[1]}</h2></a><p>{f.parent.name}</p></li>')
    if not rows: return 0
    (Path(out) / "weekly" / "index.html").write_text(HEAD.format(title="주간 매크로 리포트", css=CSS)
        + f'<main><header class="hero"><div class="in"><div class="top"><span></span><a href="{HOME}">대시보드 보기</a></div><h1>주간 매크로 리포트</h1><p class="lede">대시보드 지표와 한 주의 경제 뉴스를 함께 정리합니다. 매주 일요일에 나옵니다.</p></div></header><section class="band"><div class="in"><ol class="points list">{"".join(rows)}</ol></div></section></main></body></html>', encoding="utf-8")
    print(f"weekly/: {len(rows)}편"); return 0


def test():
    r = dict(value=5.04, prev=4.99, chg=.05, unit="%", date="2026-12-24", freq="일간", pct5=98)
    d = dict(indicators=dict(X=r))
    base = dict(date="", sources=[], news=[], sections=[dict(group=g, charts=[]) for g in GROUPS])
    ck = lambda t, **k: check(dict(base, lede=t, **k), d)
    assert value(d["indicators"], "X", "chg", "abs") == "0.05%p" and value(d["indicators"], "X", "chg", None) == "+0.05%p"
    assert not ck("금리는 {{X}}, {{X:chg:abs}} 올랐다") and ck("{{X:chg:abs}} 내렸다") and ck("{{Y}}") and ck("금리 5.0%") and ck("[[a]]") and ck("지금 매수")
    assert not ck("[+소비는 버티고+], [-물가는 높다-]") and ck("[+소비는 버티고-]") and check(dict(base, headline="[+가+]"), d)
    up = dict(chg=.05, times=1); assert tone("DGS10", up)[0] == "bad" and tone("NET_LIQ", up)[0] == "good" and tone("CAPE", up)[0] == tone("DGS10", dict(chg=.05, times=.1))[0] == tone("DGS10", dict(chg=.05, times=None))[0] == ""
    assert not ck("투기 순매수가 늘었다")
    assert fmt(6758.1, "$B") == "6.76조 달러" and fmt(-81.06, "$B") == "-811억 달러" and fmt(1652, "천 명") == "165만 2천 명" and fmt(159210, "천 명") == "1억 5,921만 명" and fmt(-6, "천 명") == "-6천 명"
    print("ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--test"]: test()
    else: sys.exit(dict(build=build, look=look, site=site)[sys.argv[1]](*sys.argv[2:]))
