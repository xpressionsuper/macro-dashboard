"""
dashboard/html_exporter.py ─ HTML 대시보드 조립 & 저장
=====================================================================
카테고리별 Plotly Figure와 IndicatorResult를 조합하여
완전한 단일 HTML 파일을 생성합니다.

구조:
  - 헤더 & 생성 일시
  - 사이드 탭 내비게이션 (카테고리①~⑤)
  - 각 카테고리: 요약 테이블 + 인터랙티브 차트
"""

from __future__ import annotations

import json
import math
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path

import plotly.graph_objects as go
import plotly.io as pio

from dashboard.chart_builder import SLOT_TITLES
from indicators.base import IndicatorResult


# ── HTML 템플릿 스타일 ────────────────────────────────────────────────
_CSS = """
:root {
  --bg:        #0e0e0d;
  --surface:   #181817;
  --surface-2: #201f1e;
  --border:    #2a2a28;
  --border-2:  #383835;
  --accent:    #3fc6ec;
  --accent-bg: rgba(63,198,236,.10);
  --text:      #ecebe6;
  --text-2:    #c3c2b7;
  --muted:     #908e87;
  --up:        #4bbf6b;
  --down:      #ea5a52;
  --warn:      #e0a530;
  --font:      'Pretendard Variable', Pretendard, -apple-system, 'Apple SD Gothic Neo',
               'Malgun Gothic', sans-serif;
  color-scheme: dark;
}
* { box-sizing: border-box; margin: 0; padding: 0; }
html { scroll-behavior: smooth; scrollbar-color: var(--border-2) var(--bg); }
body { background: var(--bg); color: var(--text); font-family: var(--font);
       font-size: 16px; line-height: 1.6; letter-spacing: -0.01em;
       -webkit-font-smoothing: antialiased; }
::selection { background: rgba(63,198,236,.28); color: var(--text); }
:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; border-radius: 4px; }

/* ── 레이아웃 ── */
.layout { display: flex; min-height: 100vh; }
.sidebar { width: 232px; min-width: 232px; background: var(--bg);
           border-right: 1px solid var(--border);
           padding: 24px 12px; position: sticky; top: 0; height: 100vh;
           overflow-y: auto; scrollbar-width: thin; }
.main { flex: 1; min-width: 0; max-width: 1480px; padding: 40px 40px 96px; }

/* ── 사이드바 ── */
.sidebar-title { display: flex; align-items: center; gap: 10px;
                 padding: 0 10px 20px; font-size: 15px; font-weight: 700;
                 color: var(--text); letter-spacing: -0.02em; }
.sidebar-title::before { content: ""; width: 8px; height: 8px; border-radius: 2px;
                         background: var(--accent); }
.nav-item { display: block; padding: 7px 10px; margin: 1px 0; border-radius: 6px;
            color: var(--muted); font-size: 14px; line-height: 1.45; text-decoration: none;
            transition: color .15s, background-color .15s; }
.nav-item:hover { color: var(--text); background: var(--surface); }
.nav-item.active { color: var(--text); background: var(--surface-2);
                   box-shadow: inset 2px 0 0 var(--accent); }
.nav-group { padding: 22px 10px 6px; font-size: 12px; font-weight: 600;
             color: var(--muted); letter-spacing: .02em; }

/* ── 헤더 ── */
.page-header { margin-bottom: 40px; padding-bottom: 24px; border-bottom: 1px solid var(--border); }
.page-title { font-size: 28px; font-weight: 700; color: var(--text);
              letter-spacing: -0.03em; line-height: 1.3; text-wrap: balance; }
.page-subtitle { display: flex; flex-wrap: wrap; gap: 4px 20px; margin-top: 10px;
                 color: var(--muted); font-size: 14px; }
.page-subtitle b { color: var(--text-2); font-weight: 500; font-variant-numeric: tabular-nums; }

/* ── 카테고리 섹션 ── */
.category-section { margin-bottom: 64px; scroll-margin-top: 24px; }
.category-header { margin-bottom: 18px; }
.category-name { display: block; font-size: 21px; font-weight: 700; color: var(--text);
                 letter-spacing: -0.025em; line-height: 1.35; }
.category-desc { display: block; margin-top: 2px; font-size: 14px; color: var(--muted); }

/* ── 지표 행 (설명 → 차트 → 증가/감소) ── */
.indicator-rows { display: flex; flex-direction: column; gap: 16px; }
.indicator-row { display: flex; align-items: stretch; gap: 24px; flex-wrap: wrap;
                 background: var(--surface); border: 1px solid var(--border);
                 border-radius: 12px; padding: 22px 24px; }
.indicator-row.newest { border-color: rgba(63,198,236,.45); }
.newest-badge { display: inline-block; font-size: 11px; font-weight: 600; line-height: 1.6;
                color: var(--accent); background: var(--accent-bg);
                padding: 0 7px; border-radius: 999px; margin-left: 2px; }
.row-date.newest { color: var(--text-2); }
.nav-new { display: inline-block; min-width: 18px; margin-left: 4px; padding: 0 5px;
           font-size: 11px; font-weight: 600; line-height: 1.6; text-align: center;
           color: var(--accent); background: var(--accent-bg); border-radius: 999px; }
.row-desc  { flex: 1 1 260px; min-width: 220px; }
.row-head  { display: flex; align-items: center; gap: 6px 10px; flex-wrap: wrap;
             margin-bottom: 8px; }
.row-name  { font-size: 17px; font-weight: 700; color: var(--text); letter-spacing: -0.02em; }
.row-en    { font-size: 12px; color: var(--muted); letter-spacing: 0; }
.row-val   { font-size: 22px; font-weight: 700; color: var(--text); letter-spacing: -0.02em;
             font-variant-numeric: tabular-nums; margin-right: 4px; }
.row-val.sm { font-size: 17px; }
.row-sub   { font-size: 13px; color: var(--text-2); min-width: 0; }
.row-date  { font-size: 12px; color: var(--muted); font-variant-numeric: tabular-nums; }
.row-chg   { font-weight: 600; font-size: 12px; font-variant-numeric: tabular-nums;
             padding: 1px 8px; border-radius: 999px; }
.row-chg.up   { color: var(--up);   background: rgba(75,191,107,.12); }
.row-chg.down { color: var(--down); background: rgba(234,90,82,.12); }
.row-text  { margin-top: 14px; font-size: 14.5px; color: var(--text-2); line-height: 1.7;
             max-width: 62ch; }
.row-text b { color: var(--text); font-weight: 600; }
.copy-btn  { margin-left: auto; display: inline-flex; align-items: center; gap: 5px;
             font: inherit; font-size: 12px; color: var(--muted); background: transparent;
             border: 1px solid var(--border-2); border-radius: 6px; padding: 3px 9px; cursor: pointer;
             transition: color .15s, border-color .15s; }
.copy-btn svg { width: 13px; height: 13px; }
.copy-btn:hover { color: var(--text); border-color: var(--muted); }
.copy-btn.done  { color: var(--up); border-color: var(--up); }
.copy-btn.fail  { color: var(--down); border-color: var(--down); }
#img-overlay { display: none; position: fixed; inset: 0; z-index: 100; background: rgba(14,14,13,.96);
               flex-direction: column; align-items: center; justify-content: center; gap: 14px; padding: 16px; }
#img-overlay.open { display: flex; }
#img-overlay img { max-width: 100%; max-height: 70vh; border-radius: 8px;
                   -webkit-touch-callout: default; user-select: auto; }
.ov-hint  { color: var(--text); font-size: 15px; font-weight: 600; }
.ov-close { color: var(--text-2); font-size: 14px; padding: 8px 16px; border: 1px solid var(--border-2);
            border-radius: 999px; }
.row-chart { flex: 0 1 648px; min-width: 0; }
.row-chart .chart-wrap { background: transparent; border: none; padding: 0; }
/* 휴대폰에서 차트를 누르면 Plotly가 누르는 동안 페이지 전체(html)의 커서를 바꾸는데,
   그러면 브라우저 기본 탭 하이라이트(반투명 파랑)가 화면 전체에 칠해져 번쩍임 → 페이지 전체에서 끔 */
html { -webkit-tap-highlight-color: transparent; }

.row-updown { flex: 1 1 220px; min-width: 200px; display: flex; flex-direction: column; gap: 10px; }
.detail-row { font-size: 14px; line-height: 1.65; color: var(--text-2);
              padding: 12px 14px; border-radius: 8px; background: var(--surface-2); }
.detail-row b { display: block; margin-bottom: 4px; font-size: 13px; font-weight: 600; }
.detail-row.up b   { color: var(--up); }
.detail-row.down b { color: var(--down); }

/* ── 좁은 화면: 여백 축소 / 모바일: 사이드바를 상단 가로 메뉴로 ── */
@media (max-width: 1100px) {
  .main { padding: 32px 24px 80px; }
  .indicator-row { gap: 20px; padding: 18px; }
}
@media (max-width: 760px) {
  .layout { display: block; }
  .sidebar { position: sticky; top: 0; z-index: 10; width: auto; min-width: 0; height: auto;
             padding: 6px 8px; display: flex; gap: 2px; overflow-x: auto; white-space: nowrap;
             border-right: none; border-bottom: 1px solid var(--border);
             background: rgba(14,14,13,.92); backdrop-filter: blur(10px); scrollbar-width: none; }
  .sidebar-title, .nav-group { display: none; }
  .nav-item { padding: 7px 11px; font-size: 13.5px; }
  .nav-item.active { box-shadow: inset 0 -2px 0 var(--accent); }
  .main { padding: 24px 16px 64px; }
  .page-title { font-size: 22px; }
  .page-header { margin-bottom: 28px; padding-bottom: 18px; }
  .category-section { margin-bottom: 44px; scroll-margin-top: 56px; }
  .category-name { font-size: 19px; }
  .indicator-row { padding: 16px 14px; border-radius: 10px; }
  .row-desc, .row-updown { min-width: 0; }
}
"""

_JS_NAV = """
<script>
(function () {
  var sections = document.querySelectorAll('.category-section');
  var navItems = document.querySelectorAll('.nav-item[href^="#"]');

  // 메뉴는 #앵커 링크라 이동은 브라우저가 처리 — 여기선 현재 위치 표시만.
  // 섹션이 화면보다 몇 배 길면 'N% 보일 때' 방식은 끝내 안 걸리므로, 화면 위쪽을 지난 마지막 섹션을 현재로 봄
  var targets = Array.prototype.map.call(navItems, function (n) {
    return document.getElementById(n.getAttribute('href').slice(1));
  });
  var current = null, ticking = false;
  function setActive(n) {
    if (n === current) return;
    current = n;
    navItems.forEach(function (m) { m.classList.toggle('active', m === n); });
    // 모바일 가로 메뉴: 현재 항목이 화면 밖이면 보이도록 옆으로 밀어줌
    if (n && n.parentNode.scrollWidth > n.parentNode.clientWidth) {
      n.parentNode.scrollTo({ left: n.offsetLeft - 16, behavior: 'smooth' });
    }
  }
  function update() {
    ticking = false;
    var line = window.innerHeight * 0.3, pick = null;
    targets.forEach(function (t, i) {
      if (t && t.getBoundingClientRect().top <= line) pick = navItems[i];
    });
    // 맨 아래까지 내리면 마지막 섹션 위가 기준선에 못 닿을 수 있음
    if (window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 2) {
      pick = navItems[navItems.length - 1];
    }
    setActive(pick);
  }
  window.addEventListener('scroll', function () {
    if (!ticking) { ticking = true; requestAnimationFrame(update); }
  }, { passive: true });
  update();

  // 지표별 복사 버튼 — 차트를 PNG 이미지로.
  // PC: 클립보드에 바로 넣음 / 휴대폰: 모바일 브라우저는 이미지 클립보드 쓰기가 불안정해서
  //     이미지를 화면에 띄우고, 길게 눌러 브라우저 기본 메뉴('이미지 복사'·'저장')로 복사하게 함
  var isPhone = window.matchMedia('(pointer: coarse)').matches;
  var chartOf = function (btn) { return btn.closest('.indicator-row').querySelector('.js-plotly-plot'); };
  var overlay = document.getElementById('img-overlay');
  overlay.addEventListener('click', function (e) {
    if (e.target !== overlay.querySelector('img')) overlay.classList.remove('open');
  });

  document.addEventListener('click', function (e) {
    var btn = e.target.closest('.copy-btn');
    if (!btn) return;
    var text = btn.querySelector('span');
    var flash = function (label, cls) {
      text.textContent = label; btn.classList.add(cls);
      setTimeout(function () { text.textContent = 'Copy'; btn.classList.remove(cls); }, 1500);
    };
    var chart = chartOf(btn);
    if (!chart) return flash('Not supported', 'fail');

    if (isPhone) {
      return Plotly.toImage(chart, { format: 'png', scale: 2 }).then(function (url) {
        overlay.querySelector('img').src = url;
        overlay.classList.add('open');
      }, function () { flash('Failed', 'fail'); });
    }

    if (!window.ClipboardItem || !navigator.clipboard || !navigator.clipboard.write) {
      return flash('Not supported', 'fail');
    }
    // Safari는 클릭 직후 동기적으로 write를 불러야 하므로 이미지는 Promise로 넘김
    var png = Plotly.toImage(chart, { format: 'png', scale: 2 })
      .then(function (url) { return fetch(url); })
      .then(function (r) { return r.blob(); });
    navigator.clipboard.write([new ClipboardItem({ 'image/png': png })]).then(
      function () { flash('Copied ✓', 'done'); },
      function () { flash('Failed', 'fail'); }
    );
  });

  // 트레이스가 많은 차트(중앙은행 금 10개국 등)는 unified 호버 박스가 세로로 짤림 → 2열로 재배치.
  // Plotly가 커서 이동할 때마다 hovertext를 재생성하므로 MutationObserver로 매번 재처리.
  var reflow2col = function (ht) {
    var text = ht.querySelector('text.nums') || ht.querySelector('text'); if (!text) return;
    if (text.dataset.cols === '2') return;
    var tspans = text.querySelectorAll('tspan'); if (tspans.length < 8) return;
    var rows = []; for (var k = 1; k < tspans.length; k++) rows.push(tspans[k]);
    var half = Math.ceil(rows.length / 2);
    var baseX = parseFloat(rows[0].getAttribute('x') || '0');
    var leftW = 0;
    for (var i = 0; i < half; i++) { var w = rows[i].getComputedTextLength(); if (w > leftW) leftW = w; }
    for (var j = half; j < rows.length; j++) {
      var srcBB = rows[j - half].getBBox();
      rows[j].setAttribute('x', baseX + leftW + 14);
      rows[j].removeAttribute('dy');
      rows[j].setAttribute('y', srcBB.y + srcBB.height);
    }
    var bg = ht.querySelector('path.bg');
    if (bg) {
      var bb = text.getBBox(), pad = 6;
      bg.setAttribute('d', 'M' + (bb.x - pad) + ',' + (bb.y - pad) +
                           'h' + (bb.width + pad * 2) + 'v' + (bb.height + pad * 2) +
                           'h' + (-(bb.width + pad * 2)) + 'z');
    }
    text.dataset.cols = '2';
  };
  var observeHover = function (gd) {
    var layer = gd.querySelector('.hoverlayer');
    if (!layer) { setTimeout(function () { observeHover(gd); }, 200); return; }
    new MutationObserver(function () {
      layer.querySelectorAll('g.hovertext').forEach(reflow2col);
    }).observe(layer, { childList: true, subtree: true, characterData: true });
  };
  document.querySelectorAll('.js-plotly-plot').forEach(observeHover);

  // 휴대폰: 점선·값 표시를 손가락으로 누르고 있는 동안만 보여줌.
  // Plotly 기본은 누르는 동안 '드래그 중'(_dragging)이라 표시를 막고, 손을 떼면 탭으로 보고 표시를 띄우는데
  // 마우스아웃이 없어 계속 남음. 그래서 누르는 순간 '드래그 중'을 꺼서(dragmode:false라 드래그 기능은 원래 없음)
  // 손가락 위치로 직접 띄우고 — 이러면 뗄 때 Plotly의 탭 처리도 건너뜀 — 떼면 지움.
  // 그래도 손을 뗀 뒤 늦게 뜨는 표시(50ms 지연분·브라우저가 흉내 낸 마우스 이벤트)는 이벤트에서 바로 지움
  if (isPhone) {
    var touching = null;
    var showAt = function (gd, t) {
      var r = gd.getBoundingClientRect(), s = gd._fullLayout._size;
      Plotly.Fx.hover(gd, { xpx: t.clientX - r.left - s.l, ypx: t.clientY - r.top - s.t },
                      gd._fullLayout._subplots.cartesian);
    };
    document.addEventListener('touchstart', function (e) {
      touching = e.target.closest('.js-plotly-plot');
      if (!touching) return;
      touching._dragging = false;   // 차트 요소의 Plotly 핸들러가 먼저 켜 둔 것을 끔 (이 리스너는 document라 나중에 실행)
      showAt(touching, e.touches[0]);
    }, { passive: true });
    document.addEventListener('touchmove', function (e) {
      if (touching) showAt(touching, e.touches[0]);
    }, { passive: true });
    var release = function () {
      var gd = touching; touching = null;
      if (gd) Plotly.Fx.unhover(gd);
    };
    document.addEventListener('touchend', release, { passive: true });
    document.addEventListener('touchcancel', release, { passive: true });
    document.querySelectorAll('.js-plotly-plot').forEach(function (gd) {
      var clearLate = function () {
        if (touching !== gd) setTimeout(function () { if (touching !== gd) Plotly.Fx.unhover(gd); }, 60);
      };
      gd.on('plotly_hover', clearLate);
      gd.on('plotly_click', clearLate);
    });
  }
})();
</script>
"""


class HtmlExporter:
    """Plotly Figure + IndicatorResult → 단일 HTML 파일 생성."""

    def __init__(
        self,
        figures:      dict[int, list[tuple[go.Figure, list[IndicatorResult]]]],
        results:      list[IndicatorResult],
        timestamp:    str,
        category_meta: dict[int, tuple[str, str, list]],
        page_title:   str = "미국 달러 유동성 대시보드",
        sidebar_title: str = "매크로 모니터",
        data_sources: str = "FRED · TreasuryDirect · NY Fed",
        sidebar_groups: Optional[list[tuple[str, list[int]]]] = None,
        top_panel:    str = "",          # 헤더 바로 아래, 모든 카테고리 위에 넣을 HTML (id 필요)
        top_nav:      Optional[tuple[str, str]] = None,  # (사이드바 표시명, 패널 id)
        page_link:    Optional[tuple[str, str]] = None,  # (사이드바 표시명, 다른 페이지 주소)
    ):
        self._figures       = figures
        self._results       = {r.key: r for r in results}
        self._timestamp     = timestamp
        self._category_meta = category_meta
        self._page_title    = page_title
        self._sidebar_title = sidebar_title
        self._data_sources  = data_sources
        self._sidebar_groups = sidebar_groups   # [(그룹명, [카테고리 번호...]), ...]
        self._top_panel     = top_panel
        self._top_nav       = top_nav
        self._page_link     = page_link

        # "최신" 배지는 딱 하나의 최고값이 아니라, 오늘로부터 1주일 이내에
        # 발표된 지표는 전부 하이라이트합니다. (기준일이 아니라 발표일 기준)
        self._newest_cutoff = datetime.now() - timedelta(days=7)

    # ── Public API ───────────────────────────────────────────────────

    def export(self, output_path: str) -> None:
        """HTML 파일을 생성합니다."""
        html = self._build_html()
        Path(output_path).write_text(html, encoding="utf-8")
        print(f"  ✅  HTML 대시보드 저장: {output_path}")

    # ── HTML 조립 ────────────────────────────────────────────────────

    def _build_html(self) -> str:
        sidebar  = self._build_sidebar()
        main     = self._build_main()

        return f"""<!DOCTYPE html>
<html lang="ko">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{self._page_title} — {self._timestamp}</title>
  <link rel="stylesheet" href="https://cdn.jsdelivr.net/gh/orioncactus/pretendard@v1.3.9/dist/web/variable/pretendardvariable-dynamic-subset.min.css">
  <style>{_CSS}</style>
</head>
<body>
  <div class="layout">
    {sidebar}
    <main class="main">
      {main}
    </main>
  </div>
  <div id="img-overlay">
    <div class="ov-hint">이미지를 길게 눌러 복사·저장하세요</div>
    <img alt="차트 이미지">
    <div class="ov-close">✕ 닫기</div>
  </div>
  {_JS_NAV}
</body>
</html>"""

    # ── 사이드바 ──────────────────────────────────────────────────────

    def _build_sidebar(self) -> str:
        if self._sidebar_groups:
            items = "\n".join(self._build_sidebar_group(label, cats) for label, cats in self._sidebar_groups)
        else:
            items = "\n".join(
                f'<a class="nav-item" href="#cat-{cat}">{name}{self._nav_new_badge(cat)}</a>'
                for cat, (name, _, _) in self._category_meta.items()
            )
        if self._top_nav:
            label, target = self._top_nav
            items = f'<a class="nav-item" href="#{target}">{label}</a>' + items
        if self._page_link:
            label, url = self._page_link
            items = f'<a class="nav-item" href="{url}">{label}</a>' + items
        return f"""
<nav class="sidebar" aria-label="카테고리">
  <div class="sidebar-title">{self._sidebar_title}</div>
  {items}
</nav>"""

    def _build_sidebar_group(self, label: str, cats: list[int]) -> str:
        rows = "\n".join(
            f'<a class="nav-item" href="#cat-{cat}">{self._category_meta[cat][0]}{self._nav_new_badge(cat)}</a>'
            for cat in cats if cat in self._category_meta
        )
        return f'<div class="nav-group">{label}</div>{rows}'

    def _nav_new_badge(self, cat: int) -> str:
        """카테고리 안에서 1주일 이내 발표된 차트 수 — 본문 '최신' 배지와 같은 기준."""
        n = sum(
            self._is_within_a_week(self._resolve_row_meta(slot).released_date)
            for _, slot in self._figures.get(cat, [])
        )
        return f' <span class="nav-new" title="최근 1주일 내 업데이트 {n}건">{n}</span>' if n else ""

    # ── 메인 콘텐츠 ──────────────────────────────────────────────────

    def _build_main(self) -> str:
        header = f"""
<div class="page-header">
  <div class="page-title">{self._page_title}</div>
  <div class="page-subtitle">
    <span>업데이트 <b>{self._timestamp}</b></span>
    <span>데이터 <b>{self._data_sources}</b></span>
  </div>
</div>"""

        sections = "\n".join(
            self._build_category_section(cat)
            for cat in sorted(self._category_meta.keys())
        )

        return header + self._top_panel + sections

    # ── 카테고리 섹션 ─────────────────────────────────────────────────

    def _build_category_section(self, cat: int) -> str:
        name, desc, _indicators = self._category_meta[cat]

        rows = self._build_indicator_rows(cat)

        return f"""
<section class="category-section" id="cat-{cat}">
  <div class="category-header">
    <span class="category-name">{name}</span>
    <span class="category-desc">{desc}</span>
  </div>
  {rows}
</section>"""

    # ── 지표 행 (설명 → 차트 → 증가/감소) ────────────────────────────

    def _build_indicator_rows(self, cat: int) -> str:
        slots = self._figures.get(cat)
        if not slots:
            return "<p style='color:var(--muted)'>데이터 없음</p>"

        rows = []
        for i, (fig, slot_results) in enumerate(slots):
            include_js = "cdn" if (cat == 1 and i == 0) else False
            chart_div = pio.to_html(
                fig, full_html=False, include_plotlyjs=include_js,
                config={"displayModeBar": False, "responsive": True, "scrollZoom": False},
            )
            primary = self._resolve_row_meta(slot_results)
            is_newest = self._is_within_a_week(primary.released_date)
            row_cls = "indicator-row newest" if is_newest else "indicator-row"
            rows.append(f"""
<div class="{row_cls}">
  {self._build_row_desc(primary, is_newest=is_newest, series=slot_results)}
  <div class="row-chart"><div class="chart-wrap">{chart_div}</div></div>
  {self._build_row_updown(primary)}
</div>""")
        return f'<div class="indicator-rows">{"".join(rows)}</div>'

    def _is_within_a_week(self, released_date: str) -> bool:
        """발표일이 오늘로부터 1주일 이내인지 확인합니다."""
        if not released_date or released_date == "N/A":
            return False
        try:
            d = datetime.strptime(released_date, "%Y-%m-%d")
        except ValueError:
            return False
        return d >= self._newest_cutoff

    @staticmethod
    def _resolve_row_meta(slot_results: list[IndicatorResult]) -> IndicatorResult:
        """
        여러 지표를 겹쳐 그린 슬롯의 설명 카드는 기본적으로 첫 번째 지표
        설명을 쓰지만, 넷 유동성 구성요소(BS·RRP·TGA)처럼 조합 자체가
        의미 있는 경우엔 조합에 맞는 설명으로 바꿔 보여줍니다.
        """
        keys = {r.key for r in slot_results}
        if keys == {"BS", "RRP", "TGA"}:
            bs = next(r for r in slot_results if r.key == "BS")
            return replace(
                bs,
                name_ko="Fed 대차대조표 & 역레포 잔고 & TGA 잔고",
                name_en="Balance Sheet & RRP & TGA",
                description=(
                    "넷 유동성(BS−RRP−TGA)을 이루는 세 구성요소를 한 차트에 겹쳐서, "
                    "어느 쪽의 움직임이 넷 유동성 증감을 주도하고 있는지 한눈에 비교합니다. "
                    "Fed 대차대조표(파랑)는 연준이 직접 조절하는 유동성 총량, 역레포(RRP)는 시중에서 "
                    "빠져나가 연준에 잠긴 자금, TGA는 재무부 계좌에 묶인 자금입니다."
                ),
                when_up=(
                    "대차대조표는 늘고 RRP·TGA는 줄어드는 조합일 때 넷 유동성이 가장 크게 증가합니다. "
                    "즉 연준이 돈을 풀면서(QE) 동시에 시중에 잠겨있던 RRP·TGA 자금까지 풀려나오는 구간입니다."
                ),
                when_down=(
                    "대차대조표는 줄고(QT) RRP·TGA는 늘어나는 조합일 때 넷 유동성이 가장 크게 감소합니다. "
                    "특히 부채한도 협상 타결 직후 TGA가 급격히 채워지는 구간에서 이런 패턴이 잘 나타납니다."
                ),
            )
        # 제목을 따로 붙인 묶음 차트: 첫 지표 설명만 보이면 나머지 설명이 사라지므로 전부 나열
        head = slot_results[0]
        if len(slot_results) > 1 and head.key in SLOT_TITLES:
            described = [r for r in slot_results if r.description]
            text = described[0].description if len(described) == 1 else "<br><br>".join(
                f"<b>{r.name_ko.removesuffix(' 누적 순매수')}</b> — {r.description}" for r in described
            )
            return replace(head, name_ko=SLOT_TITLES.get(head.key, head.name_ko), description=text)
        return head

    @staticmethod
    def _fmt_value(r: IndicatorResult) -> str:
        return (
            f"${r.latest_value:,.1f}B" if r.unit == "$B"
            else f"{r.latest_value:,.2f} {r.unit}".strip()
        )

    @staticmethod
    def _fmt_chg(r: IndicatorResult) -> str:
        """대표 증감 문자열 ("전월대비 +1.23%"), 없으면 빈 문자열."""
        if r.chg_disp is None or math.isnan(r.chg_disp):
            return ""
        sign = "+" if r.chg_disp >= 0 else ""
        suffix = "%" if r.chg_disp_is_pct else (f" {r.unit}" if r.unit else "")
        return f"{r.chg_disp_label} {sign}{r.chg_disp:.2f}{suffix}"

    @classmethod
    def _build_row_desc(cls, r: IndicatorResult, is_newest: bool = False,
                        series: Optional[list[IndicatorResult]] = None) -> str:
        latest_str = cls._fmt_value(r)
        # 월간 통계(국제수지)는 날짜가 매달 1일로 붙어 '8월 1일 하루치'로 오해되므로 월로 표시
        date_str = r.latest_date
        if series and len(series) > 1:   # 겹쳐 그린 차트는 첫 지표가 아니라 가장 최근 값의 날짜 (신고가 끊긴 나라가 맨 앞일 수 있음)
            date_str = max((s.latest_date for s in series if s.latest_date[:4].isdigit()), default=date_str)
        if r.key.startswith(("KR_BOP_", "CB_GOLD_")) and date_str[:4].isdigit():
            date_str = f"{date_str[:4]}년 {int(date_str[5:7])}월"

        chg_badge = cls._chg_badge(r)
        # 겹쳐 그린 차트는 첫 지표 숫자만 보이면 나머지를 알 수 없으므로 지표마다 값·증감을 한 줄씩
        if series and len(series) > 1:
            val_rows = "".join(
                f'<div class="row-head"><span class="row-sub">{s.name_ko}</span>'
                f'<span class="row-val sm">{cls._fmt_value(s)}</span>{cls._chg_badge(s)}</div>'
                for s in series
            )
            chg_badge = ""
        else:
            val_rows = f'<div class="row-head"><span class="row-val">{latest_str}</span></div>'
        copy_btn = (
            '<button class="copy-btn" type="button" aria-label="차트 이미지 복사">'
            '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" aria-hidden="true">'
            '<rect x="5" y="5" width="8.5" height="8.5" rx="1.5"/><path d="M10.5 5V3.5A1.5 1.5 0 0 0 9 2H3.5A1.5 1.5 0 0 0 2 3.5V9a1.5 1.5 0 0 0 1.5 1.5H5"/>'
            '</svg><span>Copy</span></button>'
        )

        date_cls = "row-date newest" if is_newest else "row-date"
        newest_badge = ' <span class="newest-badge">최신</span>' if is_newest else ""
        if r.released_date and r.released_date != r.latest_date:
            released_str = f'<span class="{date_cls}">발표일: {r.released_date}{newest_badge}</span>'
        elif is_newest:
            released_str = f'<span class="{date_cls}">{newest_badge}</span>'
        else:
            released_str = ""

        return f"""
<div class="row-desc">
  <div class="row-head">
    <span class="row-name">{r.name_ko}</span>
    <span class="row-en">{r.name_en}</span>
    {copy_btn}
  </div>
  {val_rows}
  <div class="row-head">
    <span class="row-date">기준일: {date_str}</span>
    {released_str}
    {chg_badge}
  </div>
  <div class="row-text">{r.description}</div>
</div>"""

    @classmethod
    def _chg_badge(cls, r: IndicatorResult) -> str:
        chg = cls._fmt_chg(r)
        if not chg:
            return ""
        # 중앙은행 금(톤)은 대부분의 나라가 매달 그대로라 '+0.00 t'가 줄줄이 붙으므로 변화 없으면 생략
        if r.unit == "t" and round(r.chg_disp, 2) == 0:
            return ""
        return f'<span class="row-chg {"up" if r.chg_disp >= 0 else "down"}">{chg}</span>'

    @staticmethod
    def _build_row_updown(r: IndicatorResult) -> str:
        up_row = (
            f'<div class="detail-row up"><b>↑ 증가할 때</b>{r.when_up}</div>'
            if r.when_up else ""
        )
        down_row = (
            f'<div class="detail-row down"><b>↓ 감소할 때</b>{r.when_down}</div>'
            if r.when_down else ""
        )
        return f'<div class="row-updown">{up_row}{down_row}</div>'
