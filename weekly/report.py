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


def chart(g, r, n):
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
            f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="{html.escape(label, quote=True)}" data-p="{html.escape(tip, quote=True)}">{grid}<path d="{path}" class="line"/>'
            f'<line class="cross" y1="{T}" y2="{H - B}" x1="0" x2="0"/><circle class="dot" cx="{x(len(pts) - 1):.1f}" cy="{y(pts[-1][1]):.1f}" r="4"/></svg><p class="when">{day(r["date"], r["freq"])} 기준</p></figure>')


CSS = """
:root{--bg:#0e0e0d;--surface:#181817;--surface-2:#201f1e;--border:#2a2a28;--border-2:#383835;--accent:#3fc6ec;--text:#ecebe6;--text-2:#c3c2b7;--muted:#9b9991;--warn:#e0a530;
--font:'Pretendard Variable',Pretendard,-apple-system,'Apple SD Gothic Neo','Malgun Gothic',sans-serif;color-scheme:dark}
*{box-sizing:border-box;margin:0;padding:0}html,body{overflow-x:clip}
body{background:var(--bg);color:var(--text);font:400 17px/1.75 var(--font);letter-spacing:-.01em;word-break:keep-all;overflow-wrap:break-word;font-variant-numeric:tabular-nums}
a{color:var(--accent);text-underline-offset:3px}:focus-visible{outline:2px solid var(--accent);outline-offset:3px;border-radius:3px}
.wrap{max-width:820px;margin:0 auto;padding:28px 20px 96px}.top{display:flex;justify-content:space-between;gap:16px;font-size:15px}.top a{text-decoration:none}
h1{font-size:clamp(28px,5.2vw,42px);line-height:1.28;letter-spacing:-.035em;font-weight:700;text-wrap:balance;margin:52px 0 18px}
.lede{font-size:19px;color:var(--text-2);line-height:1.75}.meta{color:var(--muted);font-size:14px;margin-top:18px}
h2{font-size:25px;letter-spacing:-.03em;line-height:1.35;margin:76px 0 16px;text-wrap:balance}h3{font-size:18px;letter-spacing:-.02em;line-height:1.45;margin-bottom:6px}
p+p{margin-top:14px}.sub{color:var(--muted);font-size:15px;margin:-8px 0 18px}
.points{list-style:none;margin-top:44px;border-top:1px solid var(--border-2)}.points li,.item{padding:20px 0;border-bottom:1px solid var(--border)}.points p,.item p,section>p{color:var(--text-2)}
.regime{margin-top:40px;background:var(--surface);border-radius:12px;padding:24px 26px}.regime p{color:var(--text-2)}
.state{font-size:18px;color:var(--text)!important;font-weight:600;margin-bottom:12px}
.charts{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:30px 28px;margin-top:28px}.chart figcaption{display:flex;justify-content:space-between;gap:10px;font-size:15px;align-items:baseline}
.chart b{font-weight:600}.now{white-space:nowrap;color:var(--text-2)}.chart svg{width:100%;height:auto;display:block;touch-action:pan-y;margin-top:6px}.when{font-size:13px;color:var(--muted)}
.grid{stroke:var(--border)}.tick{fill:var(--muted);font-size:11.5px}.line{fill:none;stroke:var(--accent);stroke-width:2;stroke-linejoin:round}.ref{stroke:var(--warn);stroke-dasharray:4 4}
.dot{fill:var(--accent);stroke:var(--bg);stroke-width:2}.cross{stroke:var(--muted);opacity:0}svg.on .cross{opacity:1}
.scroll{overflow-x:auto}table{border-collapse:collapse;width:100%;font-size:15px}th{font-weight:500;color:var(--muted);text-align:right;font-size:14px}td{text-align:right;color:var(--text-2);white-space:nowrap}
th,td{padding:10px 0 10px 16px;border-bottom:1px solid var(--border)}th:first-child,td:first-child{text-align:left;padding-left:0;color:var(--text);white-space:normal;min-width:150px}
.row{display:grid;grid-template-columns:116px minmax(0,1fr);gap:18px}.row time{color:var(--muted);font-size:15px;padding-top:1px}.effect{margin-top:8px}.effect b{color:var(--text);font-weight:600}
.cite{font-size:12px;vertical-align:super;line-height:0;text-decoration:none;padding:0 1px}.src{font-size:15px;color:var(--text-2);padding-left:26px}.src li{padding:4px 0}.src li:target{color:var(--text);background:var(--surface-2)}
.notes{list-style:none;font-size:15px;color:var(--text-2)}.notes li{padding:5px 0}
@media(max-width:640px){body{font-size:16px}h1{margin-top:36px}h2{margin-top:60px;font-size:22px}.lede{font-size:17.5px}.charts{grid-template-columns:minmax(0,1fr)}.row{grid-template-columns:minmax(0,1fr);gap:2px}.regime{padding:20px 18px}
table,tbody{display:block}thead{display:none}tr{display:grid;grid-template-columns:1fr auto;padding:10px 0;border-bottom:1px solid var(--border)}td{border:0;padding:1px 0;text-align:right}td:first-child{min-width:0}td:nth-child(3){text-align:left}td:nth-child(5){display:none}}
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
    since = c["since"]
    rows = "".join(f'<tr><td>{html.escape(r["name"])}</td><td>{fmt(r["value"], r["unit"])}</td><td>{"1주 전보다" if r["freq"] in ("일간", "주간") else "직전 발표보다"} {value(ind, k, "chg", False)}</td><td>평소의 {r["times"]:.1f}배</td><td>{day(r["date"], r["freq"])}</td></tr>' for k, r in movers(ind, since))
    H = [f'<h1>{tx(c["headline"])}</h1><p class="lede">{tx(c["lede"])}</p><p class="meta">{c["date"]} 발행, 지표 {len(ind)}개를 {data["made"]}에 수집</p>',
         '<ol class="points">' + "".join(f'<li><h3>{tx(p["title"])}</h3><p>{tx(p["body"])}</p></li>' for p in c["points"]) + "</ol>",
         f'<div class="regime"><h3>{tx(c["regime"]["title"])}</h3><p>{tx(c["regime"]["body"])}</p></div>',
         f'<section><h2>이번 주 크게 움직인 지표</h2><p class="sub">{since} 이후 새로 나온 값 가운데 최근 약 5년의 평균 움직임보다 1.5배 이상 크게 변한 것</p><div class="scroll"><table><thead><tr><th>지표</th><th>현재</th><th>변화</th><th>평소와 비교</th><th>기준일</th></tr></thead><tbody>{rows}</tbody></table></div></section>']
    for s in c["sections"]:
        H.append(f'<section><h2>{s["group"]}</h2><p class="state">{tx(s["state"])}</p>' + "".join(f"<p>{tx(b)}</p>" for b in s["body"])
                 + '<div class="charts">' + "".join(chart(g, ind[g["key"]], 0) for g in s["charts"]) + "</div></section>")
    H.append("<section><h2>무슨 일이 있었나</h2>" + "".join(f'<div class="item row"><time>{html.escape(n["when"])}</time><div><h3>{tx(n["title"])}</h3><p>{tx(n["body"])}</p><p class="effect"><b>지표로 보면</b> {tx(n["effect"])}</p></div></div>' for n in c["news"]) + "</section>")
    H.append("<section><h2>서로 엇갈리는 신호</h2>" + "".join(item(x["title"], x["body"]) for x in c["conflicts"]) + "</section>")
    if c.get("review"): H.append("<section><h2>지난주에 지켜보자고 한 것</h2>" + "".join(item(x["title"], x["body"]) for x in c["review"]) + "</section>")
    H.append("<section><h2>다가오는 일정</h2>" + "".join(f'<div class="item row"><time>{html.escape(n["when"])}</time><div><h3>{tx(n["title"])}</h3><p>{tx(n["body"])}</p></div></div>' for n in c["calendar"]) + "</section>")
    H.append("<section><h2>다음 리포트에서 확인할 것</h2>" + "".join(item(x["title"], x["body"]) for x in c["watch"]) + "</section>")
    H.append('<section><h2>읽을 때 주의할 점</h2><ul class="notes">' + "".join(f"<li>{tx(n)}</li>" for n in c["notes"]) + "</ul></section>")
    src = {s["id"]: s for s in c["sources"]}
    H.append('<section><h2>출처</h2><ol class="src">' + "".join(f'<li id="s-{i}"><a href="{html.escape(src[i]["url"], quote=True)}" rel="noopener">{html.escape(src[i]["title"])}</a>, {html.escape(src[i]["publisher"])}</li>' for i in order) + "</ol></section>")
    title = html.escape(re.sub(r"\[\[\w+\]\]", "", TOKEN.sub(lambda m: value(ind, *m.groups()), c["headline"])))
    return (HEAD.format(title=title, css=CSS) + f'<main class="wrap"><div class="top"><a href="{HOME}weekly/">주간 매크로 리포트</a><a href="{HOME}">대시보드 보기</a></div>{"".join(H)}</main><script>{JS}</script></body></html>')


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
        rows.append(f'<li><a href="{f.parent.name}/"><h3>{re.search("<title>(.*?)</title>", page)[1]}</h3></a><p>{f.parent.name}</p></li>')
    if not rows: return 0
    (Path(out) / "weekly" / "index.html").write_text(HEAD.format(title="주간 매크로 리포트", css=CSS)
        + f'<main class="wrap"><div class="top"><span></span><a href="{HOME}">대시보드 보기</a></div><h1>주간 매크로 리포트</h1><p class="lede">대시보드 지표와 한 주의 경제 뉴스를 함께 정리합니다. 매주 일요일에 나옵니다.</p><ol class="points">{"".join(rows)}</ol></main></body></html>', encoding="utf-8")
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
