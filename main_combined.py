#!/usr/bin/env python3
"""
main_combined.py ─ 유동성 + 경기침체 통합 대시보드 진입점
=====================================================================
유동성·투자·물가·경기침체(·한국) 모니터를 이 순서대로
하나의 사이드바·하나의 HTML 파일로 합칩니다. 각 파이프라인의 데이터
수집·진단 로직은 main.py / main_recession.py 것을 그대로 재사용하고,
카테고리 번호만 겹치지 않게 밀어서 합칩니다.

실행:
  python main_combined.py
"""

import io
import os
from pathlib import Path
import re
import sys
import time
import warnings
from datetime import datetime
from urllib.parse import urljoin

warnings.filterwarnings("ignore")

# Windows 콘솔이 cp949(한글 기본 코드페이지)일 때 ╔═╗ 같은 박스문자·이모지를
# 못 그려 그대로 죽는 문제 방지 — 콘솔 코드페이지와 무관하게 UTF-8로 출력
if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

import importlib.util

_REQUIRED = ["fredapi", "plotly", "pandas", "numpy", "requests"]
_missing  = [p for p in _REQUIRED if not importlib.util.find_spec(p)]
if _missing:
    print(f"❌ 미설치 패키지: {', '.join(_missing)}")
    print(f"   실행: pip install {' '.join(_missing)}")
    sys.exit(1)

import pandas as pd
import requests

import config as liq_cfg
import config_recession as rec_cfg
import config_inflation as inf_cfg
import config_investment as inv_cfg
import config_korea as kr_cfg
from data.fred_client      import FredClient
from data.treasury_client  import TreasuryClient
from data.derived          import DerivedCalculator
from data                  import molit_client, imf_gold, sov_fiscal, global_m2
from indicators.fed_supply       import FedSupplyGroup
from indicators.treasury_channel import TreasuryChannelGroup
from indicators.net_liquidity    import NetLiquidityGroup
from indicators.financial_market import FinancialMarketGroup
from indicators.base             import IndicatorResult, GenericIndicatorGroup
from indicators                  import capitulation
from dashboard.chart_builder     import ChartBuilder
from dashboard.html_exporter     import HtmlExporter
from notify.telegram_sender      import TelegramSender
from weekly                      import snapshot
from main import MacroDashboard as _YahooFetcher   # Yahoo 벤치마크 fetch 재사용

OUTPUT_HTML  = "combined_dashboard.html"
# 화면·사이드바 순서 = 카테고리 번호 순: 유동성(1~5) → 투자 → 물가 → 경기침체 → 한국.
# 각 그룹은 앞 그룹 마지막 번호 바로 뒤부터 (앞 그룹에 카테고리가 늘어도 안 겹침)
INV_OFFSET   = 5
INF_OFFSET   = INV_OFFSET + max(inv_cfg.CATEGORY_META)
REC_OFFSET   = INF_OFFSET + max(inf_cfg.CATEGORY_META)
KR_OFFSET    = REC_OFFSET + max(rec_cfg.CATEGORY_META)
KR_CACHE     = Path("kr_cache.pkl")   # 한국 데이터 주간 저장분 (GitHub Actions 캐시로 실행 간 유지)
# 한국 주식 수급·부동산 켜기/끄기. False면 수집·진단·표시를 모두 건너뜀 (config_korea.py·수집 코드·API 키는 그대로 둠).
# 다시 켜려면 True로 바꾸면 됨
KR_ENABLED   = False


class CombinedDashboard:
    """유동성 + 경기침체 파이프라인을 한 화면으로 합쳐 조율합니다."""

    def run(self) -> None:
        self._print_banner()
        self._validate_env()

        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M KST")

        print("\n[1/8]  유동성 데이터 수집")
        liq_raw = self._collect_liquidity_data()
        print(f"       수집 완료: {len(liq_raw)}개 시리즈\n")

        print("[2/8]  경기침체 데이터 수집")
        rec_raw = self._collect_recession_data()
        print(f"       수집 완료: {len(rec_raw)}개 시리즈\n")

        print("[3/8]  물가 데이터 수집")
        inf_raw = self._collect_inflation_data()
        print(f"       수집 완료: {len(inf_raw)}개 시리즈\n")

        print("[4/8]  투자·한국 데이터 수집")
        inv_raw = self._collect_investment_data(liq_raw.get("SPX"), liq_raw.get("GOLD"))
        kr_raw  = self._load_korea_data() if KR_ENABLED else {}
        print(f"       수집 완료: {len(inv_raw) + len(kr_raw)}개 시리즈\n")

        print("[5/8]  파생 지표 계산 (유동성 파생 + 물가 YoY 변환)")
        derived = DerivedCalculator(liq_raw).compute()
        for k, s in derived.items():
            print(f"  ✅  {k:<20}  {len(s)} pts")
        liq_raw.update(derived)
        self._apply_yoy_transform(inf_raw)

        print("\n[6/8]  지표 진단")
        liq_released = FredClient(liq_cfg.FRED_API_KEY).fetch_batch_release_dates(liq_cfg.ALL_INDICATORS)
        rec_released = FredClient(rec_cfg.FRED_API_KEY).fetch_batch_release_dates(rec_cfg.ALL_INDICATORS)
        inf_released = FredClient(liq_cfg.FRED_API_KEY).fetch_batch_release_dates(inf_cfg.ALL_INDICATORS)
        inv_released = self._derived_release_dates({
            "BUFFETT":      [inv_cfg.EQUITY_MV_FRED_ID, inv_cfg.GDP_FRED_ID],
            "BUFFETT_EST":  ["SP500", inv_cfg.EQUITY_MV_FRED_ID, inv_cfg.GDP_FRED_ID],
            "INTEREST_GDP": ["A091RC1Q027SBEA", inv_cfg.GDP_FRED_ID],
        })

        liq_results = self._run_liquidity_diagnosis(liq_raw, liq_released)
        rec_results = self._run_recession_diagnosis(rec_raw, rec_released)
        inf_results = self._run_generic_diagnosis(inf_raw, inf_cfg.CATEGORY_META, inf_released)
        inv_results = self._run_generic_diagnosis(inv_raw, inv_cfg.CATEGORY_META, inv_released)
        kr_meta     = kr_cfg.CATEGORY_META if KR_ENABLED else {}
        kr_results  = self._run_generic_diagnosis(kr_raw, kr_meta)
        for r in rec_results:
            r.category += REC_OFFSET
        for r in inf_results:
            r.category += INF_OFFSET
        for r in inv_results:
            r.category += INV_OFFSET
        for r in kr_results:
            r.category += KR_OFFSET
        all_results = liq_results + rec_results + inf_results + inv_results + kr_results
        print(
            f"       진단 완료: {len(all_results)}개 지표 "
            f"(유동성 {len(liq_results)} + 침체 {len(rec_results)} + 물가 {len(inf_results)} "
            f"+ 투자 {len(inv_results)} + 한국 {len(kr_results)})"
        )

        # SPX/GOLD 벤치마크는 모든 파이프라인이 공유 → 한 번만 수집 (한국 차트는 KOSPI)
        merged_raw = {**liq_raw, **rec_raw, **inf_raw, **inv_raw, **kr_raw}
        merged_raw["SPX"]  = liq_raw.get("SPX")
        merged_raw["GOLD"] = liq_raw.get("GOLD")

        category_meta = {
            **liq_cfg.CATEGORY_META,
            **{cat + REC_OFFSET: meta for cat, meta in rec_cfg.CATEGORY_META.items()},
            **{cat + INF_OFFSET: meta for cat, meta in inf_cfg.CATEGORY_META.items()},
            **{cat + INV_OFFSET: meta for cat, meta in inv_cfg.CATEGORY_META.items()},
            **{cat + KR_OFFSET: meta for cat, meta in kr_meta.items()},
        }

        groups = [
            ("유동성", list(liq_cfg.CATEGORY_META.keys())),
            ("투자", [cat + INV_OFFSET for cat in inv_cfg.CATEGORY_META.keys()]),
            ("물가", [cat + INF_OFFSET for cat in inf_cfg.CATEGORY_META.keys()]),
            ("경기침체", [cat + REC_OFFSET for cat in rec_cfg.CATEGORY_META.keys()]),
            *([("한국", [cat + KR_OFFSET for cat in kr_meta.keys()])] if KR_ENABLED else []),
        ]
        if os.environ.get("WEEKLY_JSON"):   # 주간 리포트(weekly/)가 쓸 지표 자료
            snapshot.save(os.environ["WEEKLY_JSON"], all_results, category_meta, groups, capitulation.assess(merged_raw))

        print("\n[7/8]  차트 생성")
        builder = ChartBuilder(all_results, merged_raw)
        figures = builder.build_all()
        print(f"       {len(figures)}개 카테고리 차트 완성")

        print("\n[8/8]  HTML 대시보드 생성")
        HtmlExporter(
            figures, all_results, timestamp, category_meta,
            page_title="미국 경기·유동성·물가·투자 통합 대시보드",
            sidebar_title="통합 매크로 모니터",
            data_sources="FRED · TreasuryDirect · NY Fed",
            sidebar_groups=groups,
            top_panel=capitulation.render_panel(merged_raw),
            top_nav=("연준 항복 판정", "fed-capitulation"),
            page_link=("주간 리포트", "weekly/") if any(Path("weekly").glob("20*/content.json")) else None,
        ).export(OUTPUT_HTML)

        TelegramSender(liq_cfg.TELEGRAM_TOKEN, liq_cfg.TELEGRAM_CHAT_ID).send_report(
            all_results, OUTPUT_HTML, category_meta,
            title="미국 경기·유동성·물가·투자 통합 대시보드",
        )

        print("\n  🎉  모든 작업 완료!\n")

    # ── 유동성 파이프라인 ────────────────────────────────────────────

    def _collect_liquidity_data(self) -> dict:
        raw = {}
        fred_client = FredClient(liq_cfg.FRED_API_KEY)
        raw.update(fred_client.fetch_batch(liq_cfg.ALL_INDICATORS))

        tga = TreasuryClient().fetch_tga()
        if not tga.empty:
            raw["TGA"] = tga

        raw["SPX"]  = fred_client.fetch_series("SP500", label="S&P500 (오버레이)")
        # 화면 지표에선 뺐지만 연준 항복 판정 패널이 조건으로 씀
        raw["DXY"]    = fred_client.fetch_series("DTWEXBGS", label="달러 지수 (항복 판정용)")
        raw["UNRATE"] = fred_client.fetch_series("UNRATE", label="실업률 (항복 판정용)")
        raw["GOLD"] = _YahooFetcher._fetch_yahoo_series("GC=F", label="금 선물 (오버레이)")
        # 주요국 M2 (달러 환산) — 미국은 위에서 받은 M2SL 재사용
        raw.update(global_m2.load(fred_client, raw.get("M2", pd.Series(dtype=float))))
        return raw

    def _run_liquidity_diagnosis(self, raw: dict, released: dict) -> list[IndicatorResult]:
        groups = [
            FedSupplyGroup(raw, released), TreasuryChannelGroup(raw, released),
            NetLiquidityGroup(raw, released),
            FinancialMarketGroup(raw, released),
        ]
        results = []
        for group in groups:
            cat_results = group.diagnose()
            results.extend(cat_results)
            print(f"  ✅  {group.category_name}  ({len(cat_results)}개)")
        return results

    # ── 경기침체 파이프라인 ──────────────────────────────────────────

    def _collect_recession_data(self) -> dict:
        fred_client = FredClient(rec_cfg.FRED_API_KEY)
        return fred_client.fetch_batch(rec_cfg.ALL_INDICATORS)

    def _run_recession_diagnosis(self, raw: dict, released: dict) -> list[IndicatorResult]:
        return self._run_generic_diagnosis(raw, rec_cfg.CATEGORY_META, released)

    # ── 물가 파이프라인 ──────────────────────────────────────────────

    def _collect_inflation_data(self) -> dict:
        fred_client = FredClient(liq_cfg.FRED_API_KEY)
        return fred_client.fetch_batch(inf_cfg.ALL_INDICATORS)

    @staticmethod
    def _apply_yoy_transform(raw: dict) -> None:
        """CPI·PCE·PPI·임금처럼 레벨(지수)로만 제공되는 시리즈를 YoY(%) 로 바꿉니다."""
        for key in inf_cfg.YOY_TRANSFORM_KEYS:
            series = raw.get(key)
            if series is None or series.empty or len(series) < 13:
                continue
            # 줄 수가 아닌 날짜 기준 12개월 — 결측월(2025-10 셧다운)이 있으면 줄 기준은 13개월 비교가 됨
            raw[key] = series.pct_change(freq=pd.DateOffset(months=12), fill_method=None).mul(100).dropna().rename(key)

    # ── 투자(밸류에이션·심리) 파이프라인 ─────────────────────────────

    def _collect_investment_data(self, spx: pd.Series = None, gold: pd.Series = None) -> dict:
        """버핏 지표(시가총액/GDP, 공식·실시간 추정), CAPE, SKEW, 마진부채를 수집·계산합니다."""
        fred_client = FredClient(liq_cfg.FRED_API_KEY)
        equity_mv = fred_client.fetch_series(
            inv_cfg.EQUITY_MV_FRED_ID, divisor=1_000, label="전체 상장기업 시가총액 (원시)"
        )  # 백만 달러 → 십억 달러로 환산해 GDP와 단위 맞춤
        gdp = fred_client.fetch_series(inv_cfg.GDP_FRED_ID, label="명목 GDP (원시)")

        raw: dict = {}
        if not equity_mv.empty and not gdp.empty:
            df = pd.DataFrame({"MV": equity_mv, "GDP": gdp}).dropna()
            raw["BUFFETT"] = (df["MV"] / df["GDP"] * 100).rename("BUFFETT")
            print(f"  ✅  버핏 지표 (계산됨)                       [BUFFETT]  {len(raw['BUFFETT'])} pts")
        else:
            raw["BUFFETT"] = pd.Series(dtype=float, name="BUFFETT")

        if not equity_mv.empty and not gdp.empty and spx is not None and not spx.empty:
            raw["BUFFETT_EST"] = self._buffett_realtime(equity_mv, gdp, spx)
            print(f"  ✅  버핏 지표 실시간 추정 (계산됨)            [BUFFETT_EST]  {len(raw['BUFFETT_EST'])} pts")
        else:
            raw["BUFFETT_EST"] = pd.Series(dtype=float, name="BUFFETT_EST")

        raw["CAPE"]        = self._fetch_shiller_cape()
        raw["SKEW"]        = self._fetch_cboe_skew()
        raw["MARGIN_DEBT"] = self._fetch_finra_margin_debt()

        raw["DEBT_TOTAL"] = self._fetch_treasury_total_debt()
        raw["DEBT_SHORT"], raw["DEBT_LONG"] = self._fetch_treasury_debt_by_maturity()

        interest = fred_client.fetch_series("A091RC1Q027SBEA", label="연방정부 이자비용 (원시)")
        if not interest.empty and not gdp.empty:
            df2 = pd.DataFrame({"INT": interest, "GDP": gdp}).dropna()
            raw["INTEREST_GDP"] = (df2["INT"] / df2["GDP"] * 100).rename("INTEREST_GDP")
            print(f"  ✅  이자비용/GDP (계산됨)                    [INTEREST_GDP]  {len(raw['INTEREST_GDP'])} pts")
        else:
            raw["INTEREST_GDP"] = pd.Series(dtype=float, name="INTEREST_GDP")

        avg_rate = self._fetch_treasury_avg_rate()
        if not interest.empty and not gdp.empty and not avg_rate.empty and not raw["DEBT_TOTAL"].empty:
            raw["INTEREST_GDP_EST"] = self._interest_realtime(interest, gdp, avg_rate, raw["DEBT_TOTAL"])
            print(f"  ✅  이자비용/GDP 추정 (계산됨)               [INTEREST_GDP_EST]  {len(raw['INTEREST_GDP_EST'])} pts")
        else:
            raw["INTEREST_GDP_EST"] = pd.Series(dtype=float, name="INTEREST_GDP_EST")

        short, long_ = raw["DEBT_SHORT"], raw["DEBT_LONG"]
        if not short.empty and not long_.empty:
            df3 = pd.DataFrame({"SHORT": short, "LONG": long_}).dropna()
            raw["DEBT_SHORT_SHARE"] = (df3["SHORT"] / (df3["SHORT"] + df3["LONG"]) * 100).rename("DEBT_SHORT_SHARE")
            print(f"  ✅  국채 중 단기채 비중 (계산됨)               [DEBT_SHORT_SHARE]  {len(raw['DEBT_SHORT_SHARE'])} pts")
        else:
            raw["DEBT_SHORT_SHARE"] = pd.Series(dtype=float, name="DEBT_SHORT_SHARE")

        raw.update(self._fetch_imf_gold())

        raw["CFTC_GOLD_NET"] = self._fetch_cftc_gold_net()
        raw["GOLD_SEPARATION"] = self._compute_gold_separation(gold)

        raw.update(self._fetch_sov_fiscal())
        return raw

    @staticmethod
    def _fetch_sov_fiscal() -> dict[str, pd.Series]:
        """OECD EO 주요국 정부부채/GDP·이자비용/GDP 상위 10개국씩. 이름은 매 실행 갱신."""
        try:
            raw, names = sov_fiscal.load(n=inv_cfg.SOV_TOP_N)
            for meta in inv_cfg.SOV_FISCAL:
                meta.name_ko = names.get(meta.key, meta.name_ko)
            for key, s in raw.items():
                print(f"  ✅  {key:<20} {names[key]:<12} [OECD EO]  {len(s)} pts")
            return raw
        except Exception as exc:
            print(f"  ❌  {'주요국 재정 건전성':<30} [OECD EO]  최종 실패 → {exc}")
            return {m.key: pd.Series(dtype=float, name=m.key) for m in inv_cfg.SOV_FISCAL}

    @staticmethod
    def _buffett_realtime(mv: pd.Series, gdp: pd.Series, spx: pd.Series) -> pd.Series:
        """
        Z.1 시가총액은 분기말 수치가 약 10주 뒤에야 나오므로, 가장 최근 분기말 시가총액에
        그 뒤 S&P500 등락률을 곱해 오늘 시가총액을 추정하고 그날까지 나온 최신 GDP로 나눕니다.
        ponytail: S&P500(대형주)으로 전체 시장을 대신함 — 중소형주가 따로 놀면 분기 사이 오차가
        쌓였다가 다음 Z.1 발표 때 맞춰짐. 더 정확히 하려면 전체시장 지수(Wilshire 5000 등)로 교체.
        """
        mv = mv.copy()
        mv.index = mv.index + pd.offsets.QuarterEnd(0)   # FRED는 분기 첫날로 표기하지만 값은 분기말 잔액
        spx = spx.dropna().sort_index()
        anchor_mv  = mv.reindex(spx.index, method="ffill")                  # 그날 기준 가장 최근 분기말 시가총액
        anchor_spx = spx.asof(mv.index).set_axis(mv.index).reindex(spx.index, method="ffill")  # 그 분기말 S&P500
        gdp_daily  = gdp.reindex(spx.index, method="ffill")                 # 그날까지 나온 최신 분기 GDP
        return (anchor_mv * spx / anchor_spx / gdp_daily * 100).dropna().rename("BUFFETT_EST")

    @staticmethod
    def _fetch_imf_gold() -> dict[str, pd.Series]:
        """IMF 국가별 금 보유량 → 순매입 상위·GDP 상위 국가 (순위는 매번 새로 뽑음). 키 불필요."""
        try:
            raw, names = imf_gold.load()
            for meta in inv_cfg.CB_GOLD:   # 순위 자리("1위")에 이번에 뽑힌 나라 이름을 붙임
                meta.name_ko = names.get(meta.key, meta.name_ko)
            for key, s in raw.items():
                print(f"  {'✅' if len(s) else '❌'}  {key:<20} {names[key]:<12} [IMF IL]  {len(s)} pts")
            return raw
        except Exception as exc:
            print(f"  ❌  {'중앙은행 금 보유량':<30} [IMF IL]  최종 실패 → {exc}")
            return {m.key: pd.Series(dtype=float, name=m.key) for m in inv_cfg.CB_GOLD}

    # ── 한국 증시 수급 파이프라인 ─────────────────────────────────────

    @classmethod
    def _load_korea_data(cls) -> dict[str, pd.Series]:
        """
        한국 주식 수급·부동산·외국인 증권투자자금은 월요일(또는 수동 실행·저장분 없음)에만 새로 받고,
        다른 날은 지난 저장분을 그대로 씁니다. 새로 받다 실패한 지표는 지난 저장분으로 채웁니다.
        """
        old: dict = {}
        if KR_CACHE.exists():
            try:
                old = pd.read_pickle(KR_CACHE)
            except Exception as exc:
                print(f"  ⚠️  한국 데이터 저장분 읽기 실패 → 새로 수집 ({exc})")
        refresh = (not old or datetime.now().weekday() == 0
                   or os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
                   or any(s.empty for s in old.values()))   # 지난번에 실패한 지표가 있으면 다시 시도
        if not refresh:
            print("  ♻️  한국 데이터: 지난 월요일 수집분 재사용 (월요일 아침에만 갱신)")
            return old

        raw = {**cls._fetch_kis_kospi_flows(), **cls._fetch_molit_apt_prices(), **cls._fetch_ecos_bop_flows()}
        for key, series in raw.items():
            if series.empty and key in old:
                raw[key] = old[key]
        pd.to_pickle(raw, KR_CACHE)
        return raw

    @staticmethod
    def _fetch_kis_kospi_flows() -> dict[str, pd.Series]:
        """
        한국투자증권 Open API '시장별 투자자매매동향(일별)'로 KOSPI 투자 주체별
        순매수 대금을 받아 KR_FLOW_START부터 누적합(조원)으로 만들고, 같은 응답의
        KOSPI 종가도 차트 오버레이용으로 꺼냅니다.
        한 번 호출에 최근 300거래일이 오므로 가장 오래된 날짜 전날로 옮겨 가며 반복합니다.
        """
        out = {k: pd.Series(dtype=float, name=k) for k in [*kr_cfg.KIS_FIELDS, *kr_cfg.KIS_PROGRAM_FIELDS, "KOSPI"]}
        app_key, app_secret = os.environ.get("KIS_APP_KEY", ""), os.environ.get("KIS_APP_SECRET", "")
        if not app_key or not app_secret:
            print(f"  ❌  {'KOSPI 투자자별 수급':<30} [KIS]  KIS_APP_KEY/KIS_APP_SECRET 없음 → 건너뜀")
            return out
        base = "https://openapi.koreainvestment.com:9443"
        try:
            tok = requests.post(f"{base}/oauth2/tokenP", json={
                "grant_type": "client_credentials", "appkey": app_key, "appsecret": app_secret,
            }, timeout=15).json()["access_token"]
            headers = {"authorization": f"Bearer {tok}", "appkey": app_key, "appsecret": app_secret,
                       "tr_id": "FHPTJ04040000", "custtype": "P"}

            rows, cursor = [], pd.Timestamp.now().normalize()
            start = pd.Timestamp(kr_cfg.KR_FLOW_START)
            for _ in range(20):   # 300거래일 × 20 ≈ 24년 — 무한루프 방지용 상한
                ymd = cursor.strftime("%Y%m%d")
                batch = requests.get(
                    f"{base}/uapi/domestic-stock/v1/quotations/inquire-investor-daily-by-market",
                    headers=headers, timeout=15, params={
                        "FID_COND_MRKT_DIV_CODE": "U", "FID_INPUT_ISCD": "0001",
                        "FID_INPUT_DATE_1": ymd, "FID_INPUT_ISCD_1": "KSP",
                        "FID_INPUT_DATE_2": ymd, "FID_INPUT_ISCD_2": "0001",
                    },
                ).json().get("output") or []
                if not batch:
                    break
                rows += batch
                cursor = pd.Timestamp(min(r["stck_bsop_date"] for r in batch)) - pd.Timedelta(days=1)
                if cursor < start:
                    break
                time.sleep(0.5)   # 초당 호출 한도 여유 있게

            df = pd.DataFrame(rows).drop_duplicates("stck_bsop_date")
            df.index = pd.to_datetime(df["stck_bsop_date"])
            df = df.sort_index().loc[start:]
            for key, col in kr_cfg.KIS_FIELDS.items():
                net = pd.to_numeric(df[col], errors="coerce").fillna(0)
                out[key] = (net.cumsum() / 1e6).rename(key)   # 백만원 → 조원
                print(f"  ✅  {key:<36} [KIS]  {len(net)} pts")
            out["KOSPI"] = pd.to_numeric(df["bstp_nmix_prpr"], errors="coerce").dropna().rename("KOSPI")
        except Exception as exc:
            print(f"  ❌  {'KOSPI 투자자별 수급':<30} [KIS]  최종 실패 → {exc}")
            return out

        # 프로그램매매(차익) — 같은 토큰 재사용 (KIS 토큰 발급은 1분에 1번 제한).
        # 기간을 길게 주면 응답이 시간 초과되므로 1년 단위로 끊어서 요청
        try:
            rows = []
            for year in range(start.year, pd.Timestamp.now().year + 1):
                rows += requests.get(
                    f"{base}/uapi/domestic-stock/v1/quotations/comp-program-trade-daily",
                    headers={**headers, "tr_id": "FHPPG04600001"}, timeout=30, params={
                        "FID_COND_MRKT_DIV_CODE": "J", "FID_MRKT_CLS_CODE": "K",
                        "FID_INPUT_DATE_1": f"{year}0101", "FID_INPUT_DATE_2": f"{year}1231",
                    },
                ).json().get("output") or []
                time.sleep(0.5)
            df = pd.DataFrame(rows).drop_duplicates("stck_bsop_date")
            df.index = pd.to_datetime(df["stck_bsop_date"])
            df = df.sort_index().loc[start:]
            for key, col in kr_cfg.KIS_PROGRAM_FIELDS.items():
                net = pd.to_numeric(df[col], errors="coerce").fillna(0)
                out[key] = (net.cumsum() / 1e6).rename(key)   # 백만원 → 조원
                print(f"  ✅  {key:<36} [KIS]  {len(net)} pts")
        except Exception as exc:
            print(f"  ❌  {'KOSPI 프로그램매매':<30} [KIS]  최종 실패 → {exc}")
        return out

    @staticmethod
    def _fetch_ecos_bop_flows() -> dict[str, pd.Series]:
        """한국은행 ECOS 국제수지 증권투자(부채) 월별 순유출입(백만달러) → 2020년부터 누적(억달러)."""
        out = {k: pd.Series(dtype=float, name=k) for k in kr_cfg.ECOS_BOP_ITEMS}
        api_key = os.environ.get("ECOS_API_KEY", "")
        if not api_key:
            print(f"  ❌  {'외국인 증권투자자금':<30} [ECOS]  ECOS_API_KEY 없음 → 건너뜀")
            return out
        end = datetime.now().strftime("%Y%m")
        for key, item in kr_cfg.ECOS_BOP_ITEMS.items():
            url = "/".join(["https://ecos.bok.or.kr/api/StatisticSearch", api_key, "json", "kr", "1", "1000",
                            kr_cfg.ECOS_BOP_TABLE, "M", kr_cfg.ECOS_START_MONTH, end, item])
            for attempt in range(3):   # ECOS 서버가 해외(GitHub) 접속에 가끔 응답하지 않음 → 쉬고 재시도
                try:
                    rows = requests.get(url, timeout=30).json()["StatisticSearch"]["row"]
                    monthly = pd.Series(
                        [float(r["DATA_VALUE"]) for r in rows],
                        index=pd.to_datetime([r["TIME"] + "01" for r in rows], format="%Y%m%d"),
                    ).sort_index()
                    out[key] = (monthly.cumsum() / 100).rename(key)   # 백만달러 → 억달러
                    print(f"  ✅  {key:<36} [ECOS]  {len(monthly)} pts")
                    break
                except Exception as exc:
                    if attempt == 2:
                        print(f"  ❌  {key:<36} [ECOS]  최종 실패 → {exc}")
                    else:
                        time.sleep(15 * (attempt + 1))
        return out

    @staticmethod
    def _fetch_molit_apt_prices() -> dict[str, pd.Series]:
        """국토부 실거래가로 지역별 월간 84㎡ 환산 중위가격(억원). 과거분은 저장 파일, 최근 몇 달만 재조회."""
        out = {k: pd.Series(dtype=float, name=k) for k in kr_cfg.MOLIT_REGIONS}
        api_key = os.environ.get("MOLIT_API_KEY", "")
        if not api_key:
            print(f"  ❌  {'아파트 실거래 중위가격':<30} [MOLIT]  MOLIT_API_KEY 없음 → 건너뜀")
            return out
        try:
            df = molit_client.load(api_key)
            for key in kr_cfg.MOLIT_REGIONS:
                out[key] = df[key].dropna().rename(key)
                print(f"  ✅  {key:<36} [MOLIT]  {len(out[key])} pts")
        except Exception as exc:
            print(f"  ❌  {'아파트 실거래 중위가격':<30} [MOLIT]  최종 실패 → {exc}")
        return out

    @staticmethod
    def _interest_realtime(interest: pd.Series, gdp: pd.Series, rate: pd.Series, debt: pd.Series) -> pd.Series:
        """
        BEA 이자비용은 분기가 끝나고 약 4주 뒤에 나오므로, 매달 나오는 '국채 평균금리 × 총잔액'(이자 부담 지수)의
        변화율로 그 뒤 달을 이어 붙입니다. 공식 분기값 ÷ 그 분기 3개월 평균 지수 = 환산 비율이고,
        각 달은 그 달이 속한(없으면 가장 최근) 공식 분기의 비율을 씁니다 → 공식 분기의 3개월 평균은 공식치와 같음.
        BEA 이자비용엔 연금 관련 이자 등 국채 이자 외 항목도 있어 지수 자체를 그대로 쓰지 않고 비율로 맞춤.
        """
        monthly = lambda s: s.groupby(s.index.to_period("M")).last()
        cost = (monthly(rate) * monthly(debt)).dropna()
        cost_q = cost.groupby(cost.index.asfreq("Q")).mean()
        cost_q.index = cost_q.index.start_time                     # FRED 분기 표기(분기 첫날)에 맞춤
        scale = (interest / cost_q).dropna()
        months = cost.index.to_timestamp()                          # 각 달 1일
        est = (cost.values * scale.reindex(months, method="ffill").values
               / gdp.reindex(months, method="ffill").values * 100)
        return pd.Series(est, index=cost.index.to_timestamp(how="end").normalize(), name="INTEREST_GDP_EST").dropna()

    @staticmethod
    def _fetch_treasury_avg_rate() -> pd.Series:
        """재무부가 매달 공개하는 이자 붙는 국채 전체의 평균금리(%)를 가져옵니다 (키 불필요)."""
        label, sid = "국채 평균금리 (원시)", "AVG_RATE"
        try:
            resp = requests.get(
                "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v2/accounting/od/avg_interest_rates",
                params={
                    "fields": "record_date,avg_interest_rate_amt",
                    "filter": "security_desc:eq:Total Interest-bearing Debt",
                    "sort": "record_date",
                    "page[size]": 5000,
                },
                timeout=30,
            )
            df = pd.DataFrame(resp.json()["data"])
            s = pd.Series(
                pd.to_numeric(df["avg_interest_rate_amt"], errors="coerce").values,
                index=pd.to_datetime(df["record_date"]),
                name=sid,
            ).sort_index().dropna()
            print(f"  ✅  {label:<36} [{sid}]  {len(s)} pts")
            return s
        except Exception as exc:
            print(f"  ❌  {label:<36} [{sid}]  최종 실패 → {exc}")
            return pd.Series(dtype=float, name=sid)

    @staticmethod
    def _fetch_treasury_total_debt() -> pd.Series:
        """
        TreasuryDirect MSPD Table 1의 월별 총부채를 가져옵니다. FRED의 GFDEBTN은
        분기 시리즈라 갱신이 느려서, 단기·장기 국채와 같은 월별 소스로 통일합니다.
        """
        label, sid = "연방정부 총부채", "DEBT_TOTAL"
        try:
            resp = requests.get(
                "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/debt/mspd/mspd_table_1",
                params={
                    "fields": "record_date,security_type_desc,total_mil_amt",
                    "filter": "security_type_desc:eq:Total Public Debt Outstanding",
                    "sort": "record_date",
                    "page[size]": 5000,
                },
                timeout=30,
            )
            df = pd.DataFrame(resp.json()["data"])
            s = pd.Series(
                pd.to_numeric(df["total_mil_amt"], errors="coerce").values / 1_000,  # 백만 → 십억 달러
                index=pd.to_datetime(df["record_date"]),
                name=sid,
            ).sort_index().dropna()
            print(f"  ✅  {label:<36} [{sid}]  {len(s)} pts")
            return s
        except Exception as exc:
            print(f"  ❌  {label:<36} [{sid}]  최종 실패 → {exc}")
            return pd.Series(dtype=float, name=sid)

    @staticmethod
    def _fetch_treasury_debt_by_maturity() -> tuple[pd.Series, pd.Series]:
        """
        TreasuryDirect MSPD Table 1에서 월별 단기(Bills)·장기(Notes+Bonds)
        국채 발행잔액을 가져옵니다 (키 불필요).
        """
        label, sid = "단기·장기 국채 잔액", "DEBT_MATURITY"
        try:
            resp = requests.get(
                "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/debt/mspd/mspd_table_1",
                params={
                    "fields": "record_date,security_type_desc,security_class_desc,total_mil_amt",
                    "filter": "security_type_desc:eq:Marketable,security_class_desc:in:(Bills,Notes,Bonds)",
                    "sort": "record_date",
                    "page[size]": 5000,
                },
                timeout=30,
            )
            df = pd.DataFrame(resp.json()["data"])
            df["record_date"]   = pd.to_datetime(df["record_date"])
            df["total_mil_amt"] = pd.to_numeric(df["total_mil_amt"], errors="coerce")

            wide = df.pivot_table(
                index="record_date", columns="security_class_desc",
                values="total_mil_amt", aggfunc="last",
            ) / 1_000   # 백만 → 십억 달러

            short = wide["Bills"].dropna().rename("DEBT_SHORT")
            long_ = (wide["Notes"] + wide["Bonds"]).dropna().rename("DEBT_LONG")
            print(f"  ✅  단기국채 (Bills)                         [DEBT_SHORT]  {len(short)} pts")
            print(f"  ✅  장기국채 (Notes+Bonds)                    [DEBT_LONG]  {len(long_)} pts")
            return short, long_
        except Exception as exc:
            print(f"  ❌  {label:<36} [{sid}]  최종 실패 → {exc}")
            empty = pd.Series(dtype=float)
            return empty.rename("DEBT_SHORT"), empty.rename("DEBT_LONG")

    @staticmethod
    def _fetch_shiller_cape() -> pd.Series:
        """
        Shiller 교수 공식 사이트(shillerdata.com)의 ie_data.xls에서 월간 CAPE를 가져옵니다 (키 불필요).
        파일 주소는 갱신될 때마다 바뀌므로 페이지에서 링크를 찾아 받음.
        (예전 출처 multpl.com은 2026-11 말부터 접속 거부, Yale 주소 파일은 2023-09에 갱신 중단)
        """
        label, sid = "실러 CAPE 비율", "CAPE"
        try:
            page = requests.get("https://shillerdata.com/", timeout=30).text
            link = re.search(r'href="([^"]*ie_data\.xls[^"]*)"', page).group(1)
            xls = requests.get(urljoin("https://shillerdata.com/", link), timeout=60).content
            df = pd.read_excel(io.BytesIO(xls), sheet_name="Data", header=7, usecols="A,M")
            df.columns = ["Date", "CAPE"]
            df = df.apply(pd.to_numeric, errors="coerce").dropna()
            # 날짜가 2026.1(=10월)·2026.01(=1월)처럼 '연도.월' 소수로 적혀 있음
            year  = df["Date"].astype(int)
            month = ((df["Date"] - year) * 100).round().astype(int)
            s = pd.Series(
                df["CAPE"].values,
                index=pd.to_datetime(dict(year=year, month=month, day=1)),
                name=sid,
            ).sort_index()
            print(f"  ✅  {label:<36} [{sid}]  {len(s)} pts")
            return s
        except Exception as exc:
            print(f"  ❌  {label:<36} [{sid}]  최종 실패 → {exc}")
            return pd.Series(dtype=float, name=sid)

    @staticmethod
    def _fetch_cboe_skew() -> pd.Series:
        """CBOE가 공개하는 SKEW 지수 일별 CSV를 가져옵니다 (키 불필요)."""
        label, sid = "CBOE SKEW 지수", "SKEW"
        try:
            df = pd.read_csv(
                "https://cdn.cboe.com/api/global/us_indices/daily_prices/SKEW_History.csv",
            )
            s = pd.Series(
                df["SKEW"].astype(float).values,
                index=pd.to_datetime(df["DATE"]),
                name=sid,
            ).sort_index().dropna()
            print(f"  ✅  {label:<36} [{sid}]  {len(s)} pts")
            return s
        except Exception as exc:
            print(f"  ❌  {label:<36} [{sid}]  최종 실패 → {exc}")
            return pd.Series(dtype=float, name=sid)

    @staticmethod
    def _fetch_finra_margin_debt() -> pd.Series:
        """FINRA가 공개하는 전체 히스토리 엑셀(1997년~)에서 마진부채(백만 달러)를 가져옵니다."""
        label, sid = "증권사 마진부채", "MARGIN_DEBT"
        try:
            df = pd.read_excel(
                "https://www.finra.org/sites/default/files/2021-03/margin-statistics.xlsx"
            )
            debit_col = [c for c in df.columns if "Debit Balances" in c][0]
            s = pd.Series(
                (df[debit_col].astype(float) / 1_000).values,   # 백만 → 십억 달러
                index=pd.to_datetime(df["Year-Month"], format="%Y-%m"),
                name=sid,
            ).sort_index().dropna()
            print(f"  ✅  {label:<36} [{sid}]  {len(s)} pts")
            return s
        except Exception as exc:
            print(f"  ❌  {label:<36} [{sid}]  최종 실패 → {exc}")
            return pd.Series(dtype=float, name=sid)

    @staticmethod
    def _fetch_cftc_gold_net() -> pd.Series:
        """CFTC Disaggregated COT에서 COMEX 금 선물 Managed Money 순매수 계약수(주간)."""
        label, sid = "CFTC 금 투기 순매수", "CFTC_GOLD_NET"
        try:
            # Socrata: 분리된 Futures Only disaggregated — gold COMEX
            rows = requests.get(
                "https://publicreporting.cftc.gov/resource/72hh-3qpy.json",
                params={
                    "$select": "report_date_as_yyyy_mm_dd,m_money_positions_long_all,m_money_positions_short_all",
                    "$where": "contract_market_name='GOLD' AND market_and_exchange_names like '%COMMODITY EXCHANGE%'",
                    "$order": "report_date_as_yyyy_mm_dd",
                    "$limit": "5000",
                },
                timeout=30,
            ).json()
            df = pd.DataFrame(rows)
            net = (pd.to_numeric(df["m_money_positions_long_all"])
                   - pd.to_numeric(df["m_money_positions_short_all"]))
            s = pd.Series(
                net.values,
                index=pd.to_datetime(df["report_date_as_yyyy_mm_dd"]),
                name=sid,
            ).sort_index().dropna()
            print(f"  ✅  {label:<36} [{sid}]  {len(s)} pts")
            return s
        except Exception as exc:
            print(f"  ❌  {label:<36} [{sid}]  최종 실패 → {exc}")
            return pd.Series(dtype=float, name=sid)

    @staticmethod
    def _compute_gold_separation(gold: pd.Series) -> pd.Series:
        """지난 30거래일 중 '나스닥 하락 & 금 비하락' 일수 (금의 안전자산 작동 빈도)."""
        label, sid = "분리의 날 (금 vs 나스닥)", "GOLD_SEPARATION"
        try:
            if gold is None or gold.empty:
                raise ValueError("GOLD 시리즈 없음")
            ndx = _YahooFetcher._fetch_yahoo_series("^IXIC", label="나스닥 종합 (분리의 날용)")
            if ndx.empty:
                raise ValueError("나스닥 조회 실패")
            df = pd.concat([ndx.pct_change().rename("ndx"),
                            gold.pct_change().rename("gold")], axis=1).dropna()
            sep = ((df["ndx"] < 0) & (df["gold"] >= 0)).astype(int)
            s = sep.rolling(30).sum().dropna().rename(sid)
            print(f"  ✅  {label:<36} [{sid}]  {len(s)} pts")
            return s
        except Exception as exc:
            print(f"  ❌  {label:<36} [{sid}]  최종 실패 → {exc}")
            return pd.Series(dtype=float, name=sid)

    @staticmethod
    def _derived_release_dates(sources: dict[str, list[str]]) -> dict[str, str]:
        """계산 지표의 발표일 = 원본 FRED 시리즈 중 가장 늦게 갱신된 날 (원본이 다 나와야 계산되므로)."""
        fred_client = FredClient(liq_cfg.FRED_API_KEY)
        released = {}
        for key, fred_ids in sources.items():
            dates = [d for d in (fred_client.fetch_release_date(fid) for fid in fred_ids) if d]
            if dates:
                released[key] = max(dates)
        return released

    # ── 공용: 카테고리 메타 기반 범용 진단 ────────────────────────────

    @staticmethod
    def _run_generic_diagnosis(raw: dict, category_meta: dict, released: dict = None) -> list[IndicatorResult]:
        results = []
        for cat, (name, _desc, indicators) in category_meta.items():
            group = GenericIndicatorGroup(raw, indicators, cat, name, released=released)
            cat_results = group.diagnose()
            results.extend(cat_results)
            print(f"  ✅  {name}  ({len(cat_results)}개)")
        return results

    # ── 유틸 ──────────────────────────────────────────────────────────

    @staticmethod
    def _validate_env() -> None:
        print(f"\n  환경변수:")
        print(f"    FRED_API_KEY     : {'✅' if liq_cfg.FRED_API_KEY     else '❌ 없음 → 종료'}")

        if not liq_cfg.FRED_API_KEY:
            print("\n❌  FRED_API_KEY 미설정. https://fred.stlouisfed.org 에서 무료 발급.")
            sys.exit(1)

    @staticmethod
    def _print_banner() -> None:
        print("""
╔══════════════════════════════════════════════════════════════════════╗
║         🏦📉💵📈  미국 경기·유동성·물가·투자 통합 모니터              ║
║  ①~⑤ 유동성   ⑥~⑨ 투자   ⑩~⑫ 물가   ⑬~⑭ 경기침체   ⑮~ 한국 수급·부동산 ║
╚══════════════════════════════════════════════════════════════════════╝""")


if __name__ == "__main__":
    CombinedDashboard().run()
