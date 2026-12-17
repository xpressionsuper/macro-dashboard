"""
dashboard/chart_builder.py ─ Plotly 차트 생성 엔진
=====================================================================
IndicatorResult 목록을 받아 카테고리별 Plotly Figure를 생성합니다.

차트 조합 규칙:
  ① BS + UST + MBS 를 하나의 차트에 겹쳐서 표시
  ③ NET_LIQ 차트에 BS/RRP/TGA 구성 요소도 함께 표시
  ④ SOFR + IORB 같은 차트 | DGS2 + DGS10 같은 차트 | T10Y2Y 별도
  나머지는 지표별 단독 차트
"""

from __future__ import annotations

from typing import Optional

import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from indicators.base import IndicatorResult

# ── 차트 스타일 ────────────────────────────────────────────────────────
THEME        = "plotly_dark"
# 차트마다 1번부터 고정 순서로 배정 (어두운 배경용 색맹 구분 검증 팔레트, 8색)
COLORS       = ["#3987e5", "#d95926", "#199e70", "#c98500",
                "#d55181", "#2fa52f", "#9085e9", "#e66767"]
BG_COLOR     = "#181817"   # 카드 배경과 같게 — 복사한 PNG도 같은 배경
PAPER_COLOR  = "#181817"
GRID_COLOR   = "#2a2a28"
AXIS_COLOR   = "#908e87"
FONT_COLOR   = "#c3c2b7"
FONT_FAMILY  = "'Pretendard Variable', Pretendard, -apple-system, 'Malgun Gothic', sans-serif"

# ── 같은 차트에 겹칠 지표 그룹 정의 ──────────────────────────────────────
# key: 대표 지표(y축 왼쪽), values: 같이 그릴 지표들
COMBINED_CHARTS: dict[str, list[str]] = {
    "BS":       ["UST", "MBS"],   # ① BS 차트에 UST, MBS 함께
    "FED_COUPONS": ["FED_BILLS"],  # ① 연준 국채 보유 만기 구성: 중장기 + 단기
    "FEDFUNDS": ["DGS3MO"],       # ④ 기준금리 + 3개월물 국채 수익률 함께
    "SOFR":     ["IORB"],          # ④ SOFR 차트에 IORB 함께
    "DGS10":    ["DGS2"],          # ④ 10Y + 2Y 함께
    "HY_OAS":   ["BBB_OAS", "IG_OAS"],   # ④ 크레딧 스프레드: HY·BBB·IG 등급별 한 차트
    "NET_LIQ":  [],                # ③ 별도 처리
    # 물가: 헤드라인 vs 근원
    "CPI_ALL":  ["CPI_CORE", "STICKY"],
    "PCE_ALL":  ["PCE_CORE"],
    # 유동성 ③ 주요국 M2 (2020.1=100 지수) 비교
    "GM2_US":   ["GM2_EZ", "GM2_JP", "GM2_UK", "GM2_KR"],
    "GM2Y_US":  ["GM2Y_EZ", "GM2Y_JP", "GM2Y_UK", "GM2Y_KR"],
    # 투자 ① 버핏 지표: 공식(분기) + 실시간 추정(일간)
    "BUFFETT":  ["BUFFETT_EST"],
    # 투자 ③ 이자비용/GDP: 공식(분기) + 추정(월간)
    "INTEREST_GDP": ["INTEREST_GDP_EST"],
    # 투자 ③ 정부부채: 단기·장기 국채 잔액
    "DEBT_SHORT": ["DEBT_LONG"],
    # 투자 ④ 중앙은행 금: 순매입 상위 10개국 누적 순매입 한 차트 / GDP 상위 10개국 보유량 한 차트 (키는 순위 자리)
    "CB_GOLD_CUM_1": [f"CB_GOLD_CUM_{r}" for r in range(2, 11)],
    "CB_GOLD_GDP_1": [f"CB_GOLD_GDP_{r}" for r in range(2, 11)],
    "SOV_DEBT_1":    [f"SOV_DEBT_{r}"    for r in range(2, 11)],
    "SOV_INT_1":     [f"SOV_INT_{r}"     for r in range(2, 11)],
    # 한국 ①: 외국인·기관·개인·기타법인 한 차트 / ②: 기관 세부 7개 한 차트
    "KR_FOREIGN_NET": ["KR_INST_NET", "KR_INDIV_NET", "KR_CORP_NET"],
    "KR_PENSION_NET": ["KR_SECURITIES_NET", "KR_TRUST_NET", "KR_PE_NET",
                       "KR_INSURANCE_NET", "KR_BANK_NET", "KR_OTHER_FIN_NET"],
    # 한국 외국인 증권투자자금: 합계·주식·채권 한 차트
    "KR_BOP_TOTAL_NET": ["KR_BOP_EQUITY_NET", "KR_BOP_DEBT_NET"],
    # 한국 부동산: 서울 8개 구 한 차트 / 경기 8개 지역 한 차트
    "KR_APT_GANGNAM": ["KR_APT_SONGPA", "KR_APT_YONGSAN", "KR_APT_MAPO", "KR_APT_SEONGDONG",
                       "KR_APT_GANGDONG", "KR_APT_NOWON", "KR_APT_DOBONG"],
    "KR_APT_BUNDANG": ["KR_APT_GWACHEON", "KR_APT_HANAM", "KR_APT_GWANGMYEONG", "KR_APT_YEONGTONG",
                       "KR_APT_SUJI", "KR_APT_DONGTAN", "KR_APT_ILSANDONG"],
}
# 지표가 많아 이름을 이어 붙이면 너무 긴 차트의 제목
SLOT_TITLES: dict[str, str] = {
    "FED_COUPONS":    "연준 국채 보유 (중장기 · 단기)",
    "HY_OAS":         "크레딧 스프레드 (HY · BBB · IG)",
    "CPI_ALL":        "소비자물가 (헤드라인 · 근원 · 끈적한 물가, YoY)",
    "PCE_ALL":        "PCE 물가 (헤드라인 · 근원, YoY)",
    "GM2_US":         "주요국 M2 (2020.1=100, 현지 통화)",
    "GM2Y_US":        "주요국 M2 전년비 증가율 (현지 통화 기준, 영국은 M4)",
    "BUFFETT":        "버핏 지표 (공식 분기 · 실시간 추정)",
    "INTEREST_GDP":   "연방정부 이자비용/GDP (공식 분기 · 월간 추정)",
    "DEBT_SHORT":     "국채 잔액 (단기 · 장기)",
    "CB_GOLD_CUM_1": "순매입 상위 10개국 중앙은행 금 누적 순매입 (2010년~, 톤)",
    "CB_GOLD_GDP_1": "GDP 상위 10개국 중앙은행 금 보유량 (톤)",
    "SOV_DEBT_1":    "주요국 정부 총부채/GDP 상위 10개국 (OECD 분기 + IMF 연간)",
    "SOV_INT_1":     "주요국 정부 이자비용/GDP 상위 10개국 (OECD 분기 + IMF 연간)",
    "KR_FOREIGN_NET": "외국인 누적 순매수",
    "KR_PENSION_NET": "기관 세부 수급",
    "KR_BOP_TOTAL_NET": "외국인 증권투자자금 유출입 (누적, 달러)",
    "KR_APT_GANGNAM": "서울 아파트 가격 (84㎡ 환산)",
    "KR_APT_BUNDANG": "경기 아파트 가격 (84㎡ 환산)",
}
# 지표 데이터가 벤치마크(S&P500·금)보다 짧아 앞부분이 비는 차트 — 가로축을 지표 기간으로 자름
# (FRED의 ICE BofA 스프레드는 최근 약 3년치만 공개)
CROP_TO_DATA: set[str] = {"HY_OAS", "CB_GOLD_CUM_1", "CB_GOLD_GDP_1", "SOV_DEBT_1", "SOV_INT_1"}
# 가로축 시작을 다른 지표에 맞출 차트 (SKEW는 1990년~, 마진부채는 1997년~ — 나란히 비교하기 좋게)
X_START_LIKE: dict[str, str] = {"SKEW": "MARGIN_DEBT"}
# 가로축을 고정 날짜부터 보여줄 차트 (SOFR−IORB는 IORB가 생긴 2021년 7월부터 있지만 2022년부터 봄)
X_START: dict[str, str] = {"SOFR_SPR": "2022-01-01", "CAPE": "1920-01-01"}
# 차트에 음영으로 표시할 역사적 사건 (시작월, 끝월, 이름, 이름 좌우 이동 px) — 대략 주식시장 고점~저점 구간.
# 이름은 그래프 위 여백에 오른쪽으로 기울여 씀. 좌우 이동은 CAPE처럼 기간이 아주 긴 차트에만 적용 —
# 1987~2022년은 사건이 몰려 있어 휴대폰 폭(1년≈1.9px)에서도 이름이 겹치지 않게 벌림
MARKET_EVENTS: list[tuple[str, str, str, int]] = [
    ("1929-09", "1932-06", "대공황", 0),
    ("1973-01", "1974-10", "오일쇼크", 0),
    ("1987-08", "1987-12", "블랙먼데이", -4),
    ("1997-07", "1998-10", "IMF 외환위기", -6),
    ("2000-03", "2002-10", "닷컴 버블", 3),
    ("2007-10", "2009-03", "서브프라임", 6),
    ("2020-02", "2020-03", "코로나", 2),
    ("2022-01", "2022-10", "금리 인상", 13),
]
# 사건을 표시할 차트 (차트 대표 키). 각 차트의 보이는 연도 범위와 겹치는 사건만 그림
EVENT_CHARTS: set[str] = {
    # 유동성
    "BS", "FED_COUPONS", "SRF", "RRP", "RESERVES", "DISC_WIN", "TGA", "NET_LIQ", "SOFR_SPR", "M2", "M2_YOY",
    "GM2_TOTAL", "GM2_US", "GM2Y_US",
    "FEDFUNDS", "SOFR", "HY_OAS", "NFCI", "VIX", "DGS10", "DFII10", "TERM_PREMIUM",
    # 투자
    "BUFFETT", "CAPE", "SKEW", "MARGIN_DEBT", "DEBT_TOTAL", "DEBT_SHORT", "INTEREST_GDP", "DEBT_SHORT_SHARE",
    # 물가
    "CPI_ALL", "SHELTER", "PCE_ALL", "PPI", "OIL", "WAGE",
    # 경기침체
    "ICSA_R", "CCSA", "PAYEMS", "JOLTS", "QUITS", "RSAFS", "INDPRO", "UMCSENT", "DGORDER", "CCDELQ",
}
EVENT_LABEL_SPACE = 70     # 사건 이름을 쓸 위 여백 (그만큼 차트 높이도 늘려 그래프 영역은 그대로)
EVENT_SHIFT_MIN_YEARS = 60  # 이보다 긴 기간을 보여주는 차트에서만 이름을 좌우로 벌림
# 차트별로 겹칠 비교선 (SPX=S&P500, GOLD=금, DGS10=미국 10년물). 여기 없는 미국 지표는 셋 다 겹침
_NONE: tuple = ()
BENCHMARKS_BY_KEY: dict[str, tuple[str, ...]] = {
    # 유동성: 연준 공급
    "DISC_WIN": ("SPX",), "RESERVES": ("SPX",), "RRP": ("SPX",), "SRF": ("SPX",),
    # 유동성: 재무부
    "TGA": ("SPX",),
    # 유동성: 합성·금융시장
    "SOFR_SPR": ("SPX",), "VIX": ("SPX",),
    "NFCI": ("DGS10",), "HY_OAS": ("DGS10",), "SOFR": ("DGS10",),
    "DGS10": ("SPX",), "DFII10": ("GOLD",), "TERM_PREMIUM": ("SPX",),
    # 경기침체: 노동·소비·생산
    "ICSA_R": _NONE, "CCSA": _NONE, "PAYEMS": _NONE, "JOLTS": _NONE, "QUITS": _NONE,
    "RSAFS": _NONE, "INDPRO": _NONE, "UMCSENT": _NONE, "DGORDER": _NONE, "CCDELQ": _NONE,
    # 물가
    "CPI_ALL": _NONE, "SHELTER": _NONE, "PCE_ALL": _NONE, "PPI": _NONE, "OIL": _NONE,
    "WAGE": _NONE,
    # 투자
    "BUFFETT": _NONE, "CAPE": _NONE, "SKEW": _NONE, "MARGIN_DEBT": ("SPX",),
    "DEBT_TOTAL": _NONE, "DEBT_SHORT": _NONE, "INTEREST_GDP": _NONE,
    "DEBT_SHORT_SHARE": ("DGS10",),
    "CFTC_GOLD_NET": ("GOLD",), "GOLD_SEPARATION": ("SPX", "GOLD"),
    "SOV_DEBT_1": _NONE, "SOV_INT_1": _NONE,
}
# 단독으로 그리지 않을 (합친 차트에 종속될) 지표
SKIP_SOLO: set[str] = set().union(*COMBINED_CHARTS.values())

# y축 눈금 상한 고정 (0 ~ 지정값) — 없는 지표는 자동 스케일 유지
Y_MAX_OVERRIDE: dict[str, float] = {
    "ICSA_R":  1000,    # 신규 실업수당 청구건수 (천 건)
    "CCSA":    5000,    # 지속 실업수당 청구건수 (천 명)
}


class ChartBuilder:
    """IndicatorResult를 입력받아 카테고리별 Figure를 생성합니다."""

    def __init__(
        self,
        results: list[IndicatorResult],
        raw_all: dict[str, pd.Series],   # NET_LIQ 구성 요소 등 원시 시계열
    ):
        self._results   = {r.key: r for r in results}
        self._raw       = raw_all
        self._color_idx = 0

    # ── Public API ───────────────────────────────────────────────────

    def build_all(self) -> dict[int, list[tuple[go.Figure, list[IndicatorResult]]]]:
        """
        카테고리 번호 → [(Figure, 슬롯에 포함된 지표들), ...] 리스트.
        슬롯에 포함된 지표 목록은 설명 박스를 만드는 데 사용됩니다.
        """
        categories: dict[int, list[IndicatorResult]] = {}
        for r in self._results.values():
            categories.setdefault(r.category, []).append(r)

        return {
            cat: self._build_category_figures(cat_results)
            for cat, cat_results in sorted(categories.items())
        }

    # ── 카테고리 Figure 조립 ─────────────────────────────────────────

    def _build_category_figures(
        self, results: list[IndicatorResult]
    ) -> list[tuple[go.Figure, list[IndicatorResult]]]:
        """
        한 카테고리 내 지표들을 슬롯으로 묶고, 슬롯마다 정사각형에 가까운
        (3:4) 개별 Figure를 만들어 (Figure, 슬롯 지표 목록) 리스트로 반환합니다.
        """
        # 그릴 차트 단위 목록 구성
        chart_slots: list[list[IndicatorResult]] = []
        visited: set[str] = set()

        for r in results:
            if r.key in visited:
                continue

            if r.key in COMBINED_CHARTS:
                # 대표 + 종속 지표를 한 슬롯에
                companions = [
                    self._results[k]
                    for k in COMBINED_CHARTS[r.key]
                    if k in self._results
                ]
                chart_slots.append([r] + companions)
                visited.add(r.key)
                visited.update(COMBINED_CHARTS[r.key])

            elif r.key in SKIP_SOLO:
                # 다른 차트에 종속된 지표는 건너뜀
                visited.add(r.key)

            else:
                chart_slots.append([r])
                visited.add(r.key)

        # NET_LIQ 슬롯은 구성 요소(BS/RRP/TGA) 오버레이 처리
        chart_slots = self._inject_net_liq_components(chart_slots)

        figures = []
        for slot in chart_slots:
            self._color_idx = 0
            fig = make_subplots(rows=1, cols=1, specs=[[{"secondary_y": True}]])
            self._add_slot_traces(fig, slot, 1)
            self._add_benchmark_overlays(fig, 1, self._benchmarks_for(slot[0].key))
            title = SLOT_TITLES.get(slot[0].key) or " & ".join(r.name_ko for r in slot)
            self._apply_layout(fig, height=396, title=title)
            if sum(len(t.name or "") for t in fig.data) > 40:   # 범례가 길어 여러 줄이 되면 제목과 겹치므로 차트 아래로
                fig.update_layout(height=456, legend=dict(yanchor="top", y=-0.12),
                                  margin=dict(t=40, b=90))
            # 트레이스가 많은 차트(중앙은행 금 10개국 등)는 unified 호버 박스가 플롯 영역을 넘어 잘림 → 폰트 축소로 호버박스를 압축
            if len(fig.data) >= 8:
                fig.update_layout(hoverlabel=dict(font=dict(size=10)))
            if slot[0].key in CROP_TO_DATA:
                dated = [r.series for r in slot if not r.series.empty]
                if dated:
                    fig.update_xaxes(range=[min(s.index[0] for s in dated), max(s.index[-1] for s in dated)])
            ref = self._raw.get(X_START_LIKE.get(slot[0].key))
            if ref is not None and not ref.empty and not slot[0].series.empty:
                fig.update_xaxes(range=[ref.index[0], max(ref.index[-1], slot[0].series.index[-1])])
            if slot[0].key in X_START and not slot[0].series.empty:
                fig.update_xaxes(range=[pd.Timestamp(X_START[slot[0].key]), slot[0].series.index[-1]])
            if slot[0].key in EVENT_CHARTS:
                self._add_events(fig)
            figures.append((fig, slot))

        return figures

    # ── 역사적 사건 음영 ─────────────────────────────────────────────

    @staticmethod
    def _add_events(fig: go.Figure) -> None:
        """차트에 보이는 연도 범위(지정 범위, 없으면 전체 선의 범위) 안에 들어오는 사건만 음영·이름으로 표시."""
        if fig.layout.xaxis.range:
            x0, x1 = (pd.Timestamp(v) for v in fig.layout.xaxis.range)
        else:
            xs = [pd.to_datetime(t.x) for t in fig.data if t.x is not None and len(t.x)]
            if not xs:
                return
            x0, x1 = min(x.min() for x in xs), max(x.max() for x in xs)
        shift_ok = (x1 - x0).days / 365 > EVENT_SHIFT_MIN_YEARS
        added = False
        for start, end, label, xshift in MARKET_EVENTS:
            s, e = max(pd.Timestamp(start), x0), min(pd.Timestamp(end), x1)   # 범위 밖으로 삐져나간 부분은 자름
            if s > e:
                continue
            fig.add_vrect(x0=s, x1=e, fillcolor="#ea5a52", opacity=0.16, line_width=0, layer="below")
            fig.add_annotation(x=s + (e - s) / 2, y=1, yref="paper", xanchor="left", yanchor="bottom",
                               yshift=4, xshift=xshift if shift_ok else 0,
                               text=label, textangle=-70, showarrow=False,
                               font=dict(size=10, color=AXIS_COLOR))
            added = True
        if not added:
            return
        # 기울인 이름이 오른쪽으로 뻗으므로 오른쪽 여백도 조금 더
        m = fig.layout.margin
        grow, margin = EVENT_LABEL_SPACE, dict(t=m.t + EVENT_LABEL_SPACE, r=m.r + 20)
        if len(fig.data) > 1 and fig.layout.legend.y == 1.0:
            # 그래프 바로 위 범례는 사건 이름 자리와 겹치고, 휴대폰에선 여러 줄로 접혀 제목까지 덮음 → 아래로 (긴 범례와 같은 방식)
            grow += 90 - m.b
            margin["b"] = 90
            fig.update_layout(legend=dict(yanchor="top", y=-0.12))
        fig.update_layout(height=fig.layout.height + grow, margin=margin)
        # Plotly는 이름 글씨 폭까지 넣어 가로축을 늘림(좁은 화면에서 CAPE가 2050년까지) → 데이터 범위로 고정
        fig.update_xaxes(range=[x0, x1])

    # ── 슬롯별 트레이스 추가 ─────────────────────────────────────────

    def _add_slot_traces(
        self,
        fig: go.Figure,
        slot: list[IndicatorResult],
        row: int,
    ) -> None:
        """슬롯(1개 차트)에 속한 지표들의 트레이스를 추가합니다."""

        for i, r in enumerate(slot):
            if r.series.empty:
                continue

            # 9번째 선부터는 색이 처음부터 다시 돌므로 점선으로 구분 (팔레트는 8색까지만 검증됨)
            dash   = "dot" if self._color_idx >= len(COLORS) else "solid"
            color  = self._next_color()
            series = r.series
            unit   = r.unit

            fig.add_trace(
                go.Scatter(
                    x=series.index,
                    y=series.values,
                    name=r.name_ko,
                    mode="lines",
                    line=dict(color=color, width=2, dash=dash),
                    fill="none",
                    hovertemplate=f"<b>{r.name_ko}</b>: %{{y:.2f}} {unit}<extra></extra>",
                ),
                row=row, col=1,
            )

        # y축 단위 라벨 (슬롯의 첫 번째 지표 기준)
        if slot:
            y_max = Y_MAX_OVERRIDE.get(slot[0].key)
            fig.update_yaxes(
                title_text=slot[0].unit,
                row=row, col=1, secondary_y=False,
                title_font=dict(size=10),
                gridcolor=GRID_COLOR,
                range=[0, y_max] if y_max is not None else None,
            )
            fig.update_xaxes(
                row=row, col=1,
                gridcolor=GRID_COLOR,
                showgrid=True,
                hoverformat="%Y-%m-%d",
            )

            # T10Y2Y: 0선 강조
            if slot[0].key == "T10Y2Y":
                fig.add_hline(
                    y=0, line_dash="dot", line_color="#ea5a52", line_width=1,
                    row=row, col=1,
                )
            # NFCI·누적 순매수: 0선
            if slot[0].key == "NFCI" or (slot[0].key.startswith("KR_") and slot[0].key.endswith("_NET")):
                fig.add_hline(
                    y=0, line_dash="dot", line_color=AXIS_COLOR, line_width=1,
                    row=row, col=1,
                )
            # 단기채 비중: 재무부가 통상 관리하는 15~20% 구간 음영
            if slot[0].key == "DEBT_SHORT_SHARE":
                fig.add_hrect(
                    y0=15, y1=20, fillcolor="#199e70", opacity=0.14, line_width=0,
                    row=row, col=1,
                )

    # ── 시장 벤치마크(S&P500·금 / 한국은 KOSPI) 오버레이 ──────────────

    # 벤치마크는 배경 참고선 — 지표 색과 겹치지 않게 무채색 계열로 한 발 물러서 그림
    _BENCHMARKS = [
        ("SPX",  "S&P500", "#a19f97", "dot"),
        ("GOLD", "금",     "#b39a62", "dash"),
        ("DGS10", "미국 10년물", "#7f9bb3", "dashdot"),   # 단위가 %라 별도 축(y3)에 그림
    ]
    _BENCHMARKS_KR = [
        ("KOSPI", "KOSPI", "#a19f97", "dot"),
    ]

    @classmethod
    def _benchmarks_for(cls, key: str) -> list:
        """미국 지표엔 S&P500·금·10년물(BENCHMARKS_BY_KEY로 차트별 조정), 한국 수급엔 KOSPI, 한국 부동산엔 없음, 중앙은행 금 매입엔 금 가격만."""
        if key.startswith("KR_APT_"):
            return []
        if key.startswith("CB_GOLD_"):
            return [b for b in cls._BENCHMARKS if b[0] == "GOLD"]
        if key in BENCHMARKS_BY_KEY:
            return [b for b in cls._BENCHMARKS if b[0] in BENCHMARKS_BY_KEY[key]]
        return cls._BENCHMARKS_KR if key.startswith("KR_") else cls._BENCHMARKS

    def _add_benchmark_overlays(self, fig: go.Figure, row: int, benchmarks: list) -> None:
        """차트 오른쪽 보조축에 벤치마크 가격을 겹쳐 그립니다."""
        for key, label, color, dash in benchmarks:
            series = self._raw.get(key, pd.Series(dtype=float))
            if series is None or series.empty:
                continue
            if key == "DGS10":
                # 가격(수천 단위) 축에 올리면 바닥에 붙으므로 눈금 없는 세 번째 축 — 값은 마우스 오버로 확인
                if any(t.name == "10년물 국채금리" for t in fig.data):
                    continue   # 10년물 자체 차트엔 중복으로 그리지 않음
                fig.add_trace(go.Scatter(
                    x=series.index, y=series.values, name=label, mode="lines", yaxis="y3",
                    line=dict(color=color, width=1.2, dash=dash), opacity=0.75,
                    hovertemplate=f"<b>{label}</b>: %{{y:.2f}}%<extra></extra>",
                ))
                fig.update_layout(yaxis3=dict(overlaying="y", side="right", visible=False, fixedrange=True))
                continue
            fig.add_trace(
                go.Scatter(
                    x=series.index,
                    y=series.values,
                    name=label,
                    mode="lines",
                    line=dict(color=color, width=1.2, dash=dash),
                    opacity=0.75,
                    hovertemplate=f"<b>{label}</b>: %{{y:,.0f}}<extra></extra>",
                ),
                row=row, col=1, secondary_y=True,
            )
        fig.update_yaxes(
            secondary_y=True, row=row, col=1,
            showgrid=False, zeroline=False, title_text="", tickfont=dict(size=10, color=AXIS_COLOR),
        )

    # ── NET_LIQ 구성 요소 오버레이 주입 ─────────────────────────────

    def _inject_net_liq_components(
        self, slots: list[list[IndicatorResult]]
    ) -> list[list[IndicatorResult]]:
        """
        NET_LIQ 슬롯을 두 줄로 분리합니다:
          Row A: BS / RRP / TGA 구성 요소 오버레이
          Row B: 넷 유동성(NET_LIQ) 단독
        """
        new_slots = []
        for slot in slots:
            if len(slot) == 1 and slot[0].key == "NET_LIQ":
                # 구성 요소 더미 IndicatorResult 생성
                component_results = self._make_component_slot()
                if component_results:
                    new_slots.append(component_results)
                new_slots.append(slot)
            else:
                new_slots.append(slot)
        return new_slots

    def _make_component_slot(self) -> list[IndicatorResult]:
        """BS / RRP / TGA 를 같은 차트에 그릴 임시 슬롯을 만듭니다."""
        keys = ["BS", "RRP", "TGA"]
        results = []
        for k in keys:
            if k in self._results and not self._results[k].series.empty:
                results.append(self._results[k])
        return results

    # ── 색상 순환 ─────────────────────────────────────────────────────

    def _next_color(self) -> str:
        color = COLORS[self._color_idx % len(COLORS)]
        self._color_idx += 1
        return color

    # ── 레이아웃 공통 설정 ────────────────────────────────────────────

    @staticmethod
    def _apply_layout(fig: go.Figure, height: int, title: str = "") -> None:
        # 가로폭은 컨테이너에 맞춤(모바일), 터치 드래그로 확대·이동 금지 → 페이지 스크롤 우선
        fig.update_xaxes(fixedrange=True, zeroline=False, linecolor=GRID_COLOR,
                         tickfont=dict(color=AXIS_COLOR, size=11))
        fig.update_yaxes(fixedrange=True, zeroline=False, tickfont=dict(color=AXIS_COLOR, size=11))
        fig.update_layout(
            dragmode=False,
            height=height,
            template=THEME,
            title=dict(text=title, font=dict(size=13, color="#ecebe6"), x=0, xref="paper", y=0.97),
            paper_bgcolor=PAPER_COLOR,
            plot_bgcolor=BG_COLOR,
            font=dict(family=FONT_FAMILY, color=FONT_COLOR, size=12),
            legend=dict(
                orientation="h",
                yanchor="bottom", y=1.0,
                xanchor="left",  x=0,
                font=dict(size=11),
                bgcolor="rgba(0,0,0,0)",
            ),
            hoverlabel=dict(bgcolor="#232321", bordercolor="#383835",
                            font=dict(family=FONT_FAMILY, color="#ecebe6", size=12)),
            margin=dict(l=50, r=20, t=60, b=35),
            hovermode="x unified",
        )
