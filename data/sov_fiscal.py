"""
data/sov_fiscal.py ─ OECD Economic Outlook 주요국 정부부채/GDP · 이자비용/GDP (분기)
=====================================================================
OECD EO(DSD_EO@DF_EO)의 분기별 지표를 SDMX API로 받습니다.
  · GGFLQ     : 일반정부 총부채 (% of GDP, 분기)
  · GGINTP    : 정부 이자지급 (XDC, 분기 nominal)
  · GDP       : 명목 GDP (XDC, 분기)
  → 이자/GDP = GGINTP / GDP × 100
전망치는 당해 연도 말까지만 남기고 그 이후 분기는 뺍니다.
OECD EO 커버리지: OECD 38개국 + G20 대부분 (브라질·중국·인도·인도네시아·러시아·남아공·아르헨티나 포함).
"""

from __future__ import annotations
from datetime import datetime
import time
import xml.etree.ElementTree as ET

import pandas as pd
import requests

import config_investment as inv_cfg

OECD_BASE = "https://sdmx.oecd.org/public/rest/data/OECD.ECO.MAD,DSD_EO@DF_EO,"
# ISO3 코드 → 한글. 누락분은 CB_GOLD_NAMES로 보완
_OECD_EXTRA_NAMES = {"EA20": "유로지역"}


def _get(measures: str, start: str = "2000-Q1") -> ET.Element:
    """OECD SDMX 호출 — 모든 국가 wildcard, 분기 주기."""
    url = f"{OECD_BASE}/.{measures}.Q"
    for attempt in range(3):
        try:
            resp = requests.get(
                url, timeout=120, params={"startPeriod": start},
                headers={"Accept": "application/vnd.sdmx.structurespecificdata+xml;version=2.1"},
            )
            resp.raise_for_status()
            return ET.fromstring(resp.content)
        except Exception:
            if attempt == 2:
                raise
            time.sleep(15 * (attempt + 1))


def _parse(root: ET.Element) -> dict[str, pd.Series]:
    """Series 요소에서 REF_AREA(국가 ISO3) → 분기 시계열."""
    out = {}
    for s in root.iter():
        if not s.tag.endswith("Series"):
            continue
        country = s.get("REF_AREA")
        if not country:
            continue
        obs = []
        for o in s:
            if not o.tag.endswith("Obs"):
                continue
            t, v = o.get("TIME_PERIOD"), o.get("OBS_VALUE")
            if t and v is not None:
                obs.append((t, float(v)))
        if obs:
            # "2026-Q3" → 분기말 날짜(Q3 → 9월 말)
            idx = pd.PeriodIndex([t.replace("-", "") for t, _ in obs], freq="Q").to_timestamp(how="end").normalize()
            out[country] = pd.Series([v for _, v in obs], index=idx).sort_index()
    return out


def load(n: int = 10) -> tuple[dict[str, pd.Series], dict[str, str]]:
    """(지표 키 → 시계열, 지표 키 → 그 자리에 뽑힌 나라 이름). 전망치는 당해 연도까지만."""
    cutoff = pd.Timestamp(f"{datetime.now().year}-12-31")

    debt_pct = _parse(_get("GGFLQ"))
    intp_xdc = _parse(_get("GGINTP"))
    gdp_xdc  = _parse(_get("GDP"))

    def _trim(s: pd.Series) -> pd.Series:
        return s[s.index <= cutoff]

    # 부채: 이미 %GDP
    debt_items = [(c, _trim(s)) for c, s in debt_pct.items() if not s.empty]
    debt_items = [(c, s) for c, s in debt_items if not s.empty]
    debt_rank = sorted(debt_items, key=lambda cs: cs[1].iloc[-1], reverse=True)[:n]

    # 이자/GDP = GGINTP / GDP * 100 (연율 분기 명목, 두 지표가 같은 통화단위 XDC)
    int_items = []
    for c in gdp_xdc:
        if c not in intp_xdc:
            continue
        df = pd.concat([intp_xdc[c], gdp_xdc[c]], axis=1, keys=["I", "G"]).dropna()
        s = _trim(df["I"] / df["G"] * 100)
        if not s.empty:
            int_items.append((c, s))
    int_rank = sorted(int_items, key=lambda cs: cs[1].iloc[-1], reverse=True)[:n]

    def _name(code: str) -> str:
        return (inv_cfg.CB_GOLD_NAMES.get(code)
                or _OECD_EXTRA_NAMES.get(code)
                or code)

    raw, names = {}, {}
    for rank, (code, s) in enumerate(debt_rank, start=1):
        key = f"SOV_DEBT_{rank}"
        raw[key] = s.rename(key)
        names[key] = _name(code)
    for rank, (code, s) in enumerate(int_rank, start=1):
        key = f"SOV_INT_{rank}"
        raw[key] = s.rename(key)
        names[key] = _name(code)
    return raw, names
