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
        plain = TOKEN.sub("", t)
        if NUMBER.search(plain) and not CITE.search(t): bad.append(f"출처도 토큰도 없는 숫자: {plain[:60]}")
        bad += [f"금지 표현 '{m.group()}': {t[:60]}" for m in BANNED.finditer(t)]
    bad += [f"목록에 없는 출처: {i}" for i in used - ids] + [f"본문에서 쓰지 않은 출처: {i}" for i in ids - used]
    bad += [f"https가 아닌 링크: {s['url']}" for s in c["sources"] if not s["url"].startswith("https://")]
    bad += [f"출처 없는 뉴스: {n['title']}" for n in c["news"] if not CITE.search(n["body"])]
    bad += [f"없는 차트 지표: {g['key']}" for s in c["sections"] for g in s["charts"] if g["key"] not in ind]
    raw = json.dumps(c, ensure_ascii=False)
    if SECRET.search(raw) or any(len(v) > 12 and v in raw for k, v in os.environ.items() if k.endswith(("_TOKEN", "_KEY"))): bad.append("열쇠로 보이는 글자가 들어 있다")
    if [s["group"] for s in c["sections"]] != GROUPS: bad.append(f"sections 순서는 {GROUPS}여야 한다")
    return bad


def movers(ind, since):
    """이번 주 새로 나온 값 가운데 평소보다 크게 움직인 지표 (평소 = 최근 약 5년의 평균 움직임)."""
    skip = ("SOV_", "CB_GOLD", "GM2")   # 연간·국가별 통계는 '이번 주 변화'로 읽히지 않는다
    rows = [(k, r) for k, r in ind.items() if r["times"] and r["times"] >= 1.5 and r["released"] >= since and not k.startswith(skip)]
    return sorted(rows, key=lambda x: -x[1]["times"])[:10]


def chart(g, r):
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
            f'<line class="cross" y1="{T}" y2="{H - B}" x1="0" x2="0"/><circle class="dot" cx="{x(len(pts) - 1):.1f}" cy="{y(pts[-1][1]):.1f}" r="4"/></svg><p class="when">{day(r["date"], r["freq"])} 기준</p></figure>')


CSS = """
/* 색의 역할: 짙은 청록 = 리포트의 틀(첫 화면·확인할 것·링크), 살구 = 이번 주 판단, --c/--t = 네 영역의 고유색과 옅은 바탕 */
:root{--deep:#0f3f4c;--deep-2:#1a5261;--on:#f4f9f9;--on-2:#c3dadd;--apricot:#ffd9a8;--apricot-ink:#4a2c08;--paper:#fff;--sunk:#eef4f4;--line:#d5e0e2;--ink:#14272d;--ink-2:#3b5057;--muted:#54686f;--link:#0b647d;--c:#0f3f4c;--t:#eef4f4;
--font:'Pretendard Variable',Pretendard,-apple-system,'Apple SD Gothic Neo','Malgun Gothic',sans-serif;color-scheme:light}
.g0{--c:#0b6e8a;--t:#e4f2f6}.g1{--c:#6a4bb0;--t:#f0ecf9}.g2{--c:#ad4f0a;--t:#fcefe2}.g3{--c:#b02a54;--t:#fbeaef}
*{box-sizing:border-box;margin:0;padding:0}html,body{overflow-x:clip}html{scroll-behavior:smooth;scrollbar-color:var(--deep-2) var(--sunk)}::selection{background:var(--apricot);color:var(--apricot-ink)}
body{background:var(--paper);color:var(--ink);font:400 17px/1.75 var(--font);letter-spacing:-.01em;word-break:keep-all;overflow-wrap:break-word;font-variant-numeric:tabular-nums}
a{color:var(--link);text-underline-offset:3px}:focus-visible{outline:2px solid var(--link);outline-offset:3px;border-radius:3px}
.in{max-width:900px;margin:0 auto;padding:0 24px}p{max-width:46em}
.hero{background:var(--deep);color:var(--on);padding:26px 0 60px}.top{display:flex;justify-content:space-between;gap:16px;font-size:15px}.hero a{color:var(--on);text-decoration:none}.hero a:hover{text-decoration:underline}.hero :focus-visible,.band.deep :focus-visible{outline-color:var(--apricot)}
h1{font-size:clamp(30px,5.6vw,50px);line-height:1.24;letter-spacing:-.035em;font-weight:750;text-wrap:balance;margin:60px 0 20px}
.lede{font-size:19px;color:var(--on-2)}.meta{color:var(--on-2);font-size:14px;margin-top:18px}
h2{font-size:28px;letter-spacing:-.03em;line-height:1.3;font-weight:750;margin-bottom:16px;text-wrap:balance}h3{font-size:18px;letter-spacing:-.02em;line-height:1.45;margin-bottom:6px;font-weight:700}
p+p{margin-top:14px}.sub{color:var(--muted);font-size:15px;margin:-8px 0 18px}
.areas{display:grid;grid-template-columns:repeat(4,minmax(0,1fr))}.areas a{background:var(--c);color:#fff;text-decoration:none;padding:20px 22px 24px;line-height:1.5;font-size:15.5px}.areas b{display:block;font-size:19px;margin-bottom:6px}.areas a:hover b{text-decoration:underline;text-underline-offset:4px}.areas a:focus-visible{outline-color:#fff;outline-offset:-5px}
.band{padding:64px 0}.band.tint{background:var(--t)}.band.sunk{background:var(--sunk)}.band.deep{background:var(--deep);color:var(--on)}.band.deep p{color:var(--on-2)}.band.deep .item{border-color:var(--deep-2)}.band.flush{padding-top:0}
.tint h2,.tint .now{color:var(--c)}
.points{list-style:none}.points li,.item{padding:20px 0;border-bottom:1px solid var(--line)}.points li:first-child,.item:first-of-type{padding-top:4px}.points li:last-child,.item:last-child{border-bottom:0;padding-bottom:0}.points p,.item p,.body p{color:var(--ink-2)}
.regime{margin-top:40px;background:var(--apricot);color:var(--apricot-ink);border-radius:14px;padding:28px 30px}.regime h3{font-size:21px}
.state{font-size:19px;color:var(--ink)!important;font-weight:650;margin-bottom:12px;line-height:1.55}
.charts{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:16px;margin-top:30px}.chart{background:var(--paper);border-radius:12px;padding:16px 16px 12px}.chart figcaption{display:flex;justify-content:space-between;gap:10px;font-size:15px;align-items:baseline}
.chart b{font-weight:650}.now{white-space:nowrap;font-weight:700}.chart svg{width:100%;height:auto;display:block;touch-action:pan-y;margin-top:6px}.when{font-size:13px;color:var(--muted)}
.grid{stroke:var(--line)}.tick{fill:var(--muted);font-size:11.5px}.area{fill:var(--t)}.line{fill:none;stroke:var(--c);stroke-width:2;stroke-linejoin:round}.ref{stroke:var(--ink-2);stroke-dasharray:4 4}
.dot{fill:var(--c);stroke:var(--paper);stroke-width:2}.cross{stroke:var(--ink-2);opacity:0}svg.on .cross{opacity:1}
table{border-collapse:collapse;width:100%;font-size:15px}th{font-weight:500;color:var(--muted);text-align:right;font-size:14px}td{text-align:right;color:var(--ink-2);white-space:nowrap}
th,td{padding:11px 0 11px 16px;border-bottom:1px solid var(--line)}th:first-child,td:first-child{text-align:left;padding-left:0;color:var(--ink);font-weight:600;white-space:normal;min-width:150px}th:first-child{color:var(--muted);font-weight:500}td small{display:block;font-size:13px;font-weight:600;color:var(--c);line-height:1.4}
.bar{display:block;height:6px;border-radius:0 3px 3px 0;background:var(--c);margin:5px 0 0 auto}
.row{display:grid;grid-template-columns:122px minmax(0,1fr);gap:20px}.row time{color:var(--link);font-weight:650;font-size:15px;padding-top:1px}.item .effect{margin-top:10px;background:var(--sunk);border-radius:8px;padding:10px 14px}.effect b{color:var(--ink);font-weight:650}
.cite{font-size:12px;vertical-align:super;line-height:0;text-decoration:none;padding:0 2px;font-weight:600}.regime .cite{color:inherit}.src{font-size:15px;color:var(--ink-2);padding-left:26px}.src li{padding:4px 0}.src li:target{background:var(--apricot)}
.notes{list-style:none;font-size:15px;color:var(--ink-2);margin-bottom:52px}.notes li{padding:5px 0}.list a{text-decoration:none}.list h2{font-size:21px;margin-bottom:6px}
@media(max-width:760px){.areas{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media(max-width:640px){body{font-size:16px}.in{padding:0 20px}.hero{padding-bottom:40px}h1{margin-top:40px}h2{font-size:24px}.lede{font-size:17.5px}.band{padding:48px 0}.areas a{padding:16px 18px 18px;font-size:14.5px}.charts{grid-template-columns:minmax(0,1fr)}.row{grid-template-columns:minmax(0,1fr);gap:2px}.regime{padding:22px 20px}
table,tbody{display:block}thead{display:none}tr{display:grid;grid-template-columns:1fr auto;padding:12px 0;border-bottom:1px solid var(--line)}td{border:0;padding:1px 0;text-align:right}td:first-child{min-width:0}td:nth-child(3){text-align:left}td:nth-child(5){display:none}}
@media(prefers-reduced-motion:reduce){html{scroll-behavior:auto}}
"""
JS = """
document.querySelectorAll('svg[data-p]').forEach(s=>{const p=JSON.parse(s.dataset.p),c=s.querySelector('.cross'),d=s.querySelector('.dot'),f=s.closest('figure'),n=f.querySelector('.now'),w=f.querySelector('.when'),w0=w.textContent,l=p[p.length-1];
const at=q=>{d.setAttribute('cx',q[0]);d.setAttribute('cy',q[1]);c.setAttribute('x1',q[0]);c.setAttribute('x2',q[0])};
s.addEventListener('pointermove',e=>{const b=s.getBoundingClientRect(),x=(e.clientX-b.left)/b.width*360;const q=p.reduce((a,z)=>Math.abs(z[0]-x)<Math.abs(a[0]-x)?z:a);at(q);s.classList.add('on');n.textContent=q[3];w.textContent=q[2]});
s.addEventListener('pointerleave',()=>{at(l);s.classList.remove('on');n.textContent=n.dataset.now;w.textContent=w0})});
"""

HOME = "https://xpressionsuper.github.io/macro-dashboard/"
HEAD = ('<!doctype html><html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{title}</title>'
        '<link rel="stylesheet" href="https://cdn.jsdelivr.net/gh/orioncactus/pretendard@v1.3.9/dist/web/variable/pretendardvariable-dynamic-subset.min.css">'
        '<style>{css}</style></head><body>')


def render(c, data):
    ind = data["indicators"]; order = []
    for t in strings({k: v for k, v in c.items() if k != "sources"}):
        for i in CITE.findall(t):
            if i not in order: order.append(i)

    def tx(t):
        t = html.escape(TOKEN.sub(lambda m: value(ind, *m.groups()), t))
        return CITE.sub(lambda m: f'<a class="cite" href="#s-{m[1]}" aria-label="출처 {order.index(m[1]) + 1}">{order.index(m[1]) + 1}</a>', t)

    item = lambda t, b: f'<div class="item"><h3>{tx(t)}</h3><p>{tx(b)}</p></div>'
    dated = lambda n, extra="": f'<div class="item row"><time>{html.escape(n["when"])}</time><div><h3>{tx(n["title"])}</h3><p>{tx(n["body"])}</p>{extra}</div></div>'
    band = lambda title, body, cls="", attr="": f'<section class="band {cls}"{attr}><div class="in"><h2>{title}</h2>{body}</div></section>'
    since, top = c["since"], movers(ind, c["since"])
    g = {name: f"g{i}" for i, name in enumerate(GROUPS)}
    home = {x["key"]: s["group"] for s in c["sections"] for x in s["charts"]}   # 표의 영역 색을 본문 차트와 맞춘다
    rows = "".join(f'<tr class="{g[home.get(k, r["group"])]}"><td>{html.escape(r["name"])}<small>{home.get(k, r["group"])}</small></td><td>{fmt(r["value"], r["unit"])}</td><td>{"1주 전보다" if r["freq"] in ("일간", "주간") else "직전 발표보다"} {value(ind, k, "chg", False)}</td>'
                   f'<td>평소의 {r["times"]:.1f}배<span class="bar" style="width:{r["times"] / top[0][1]["times"] * 84:.0f}px"></span></td><td>{day(r["date"], r["freq"])}</td></tr>' for k, r in top)
    H = [f'<h1>{tx(c["headline"])}</h1><p class="lede">{tx(c["lede"])}</p><p class="meta">{c["date"]} 발행, 지표 {len(ind)}개를 {data["made"]}에 수집</p></div></header>',
         '<nav class="areas" aria-label="영역별 요약">' + "".join(f'<a class="{g[s["group"]]}" href="#{g[s["group"]]}"><b>{s["group"]}</b>{html.escape(CITE.sub("", TOKEN.sub(lambda m: value(ind, *m.groups()), s["state"])))}</a>' for s in c["sections"]) + "</nav>",
         '<section class="band"><div class="in"><h2>이번 주 핵심</h2><ol class="points">' + "".join(f'<li><h3>{tx(p["title"])}</h3><p>{tx(p["body"])}</p></li>' for p in c["points"]) + "</ol>"
         f'<div class="regime"><h3>{tx(c["regime"]["title"])}</h3><p>{tx(c["regime"]["body"])}</p></div></div></section>']
    if top: H.append(band("이번 주 크게 움직인 지표", f'<p class="sub">{since} 이후 새로 나온 값 가운데 최근 약 5년의 평균 움직임보다 1.5배 이상 크게 변한 것</p><table><thead><tr><th>지표</th><th>현재</th><th>변화</th><th>평소와 비교</th><th>기준일</th></tr></thead><tbody>{rows}</tbody></table>', "flush"))
    for s in c["sections"]:
        H.append(band(s["group"], f'<div class="body"><p class="state">{tx(s["state"])}</p>' + "".join(f"<p>{tx(b)}</p>" for b in s["body"]) + "</div>"
                      + '<div class="charts">' + "".join(chart(x, ind[x["key"]]) for x in s["charts"]) + "</div>", f'tint {g[s["group"]]}', f' id="{g[s["group"]]}"'))
    H.append(band("무슨 일이 있었나", "".join(dated(n, f'<p class="effect"><b>지표로 보면</b> {tx(n["effect"])}</p>') for n in c["news"])))
    H.append(band("서로 엇갈리는 신호", "".join(item(x["title"], x["body"]) for x in c["conflicts"]), "sunk"))
    if c.get("review"): H.append(band("지난주에 지켜보자고 한 것", "".join(item(x["title"], x["body"]) for x in c["review"])))
    H.append(band("다가오는 일정", "".join(dated(n) for n in c["calendar"]), "flush" if c.get("review") else ""))
    H.append(band("다음 리포트에서 확인할 것", "".join(item(x["title"], x["body"]) for x in c["watch"]), "deep"))
    notes = '<ul class="notes">' + "".join(f"<li>{tx(n)}</li>" for n in c["notes"]) + "</ul>"
    src = {s["id"]: s for s in c["sources"]}
    H.append(band("읽을 때 주의할 점", notes + '<h2>출처</h2><ol class="src">' + "".join(f'<li id="s-{i}"><a href="{html.escape(src[i]["url"], quote=True)}" rel="noopener">{html.escape(src[i]["title"])}</a>, {html.escape(src[i]["publisher"])}</li>' for i in order) + "</ol>"))
    title = html.escape(re.sub(r"\[\[\w+\]\]", "", TOKEN.sub(lambda m: value(ind, *m.groups()), c["headline"])))
    return (HEAD.format(title=title, css=CSS) + f'<main><header class="hero"><div class="in"><div class="top"><a href="{HOME}weekly/">주간 매크로 리포트</a><a href="{HOME}">대시보드 보기</a></div>{"".join(H)}</main><script>{JS}</script></body></html>')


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
    assert not ck("투기 순매수가 늘었다")
    assert fmt(6758.1, "$B") == "6.76조 달러" and fmt(-81.06, "$B") == "-811억 달러" and fmt(1652, "천 명") == "165만 2천 명" and fmt(159210, "천 명") == "1억 5,921만 명" and fmt(-6, "천 명") == "-6천 명"
    print("ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--test"]: test()
    else: sys.exit(dict(build=build, look=look, site=site)[sys.argv[1]](*sys.argv[2:]))
