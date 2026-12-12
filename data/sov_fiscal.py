"""
data/sov_fiscal.py ─ 주요국 정부부채/GDP · 이자비용/GDP (분기 우선, IMF WEO 연간 보완)
=====================================================================
OECD Economic Outlook 분기 지표를 우선 사용하고(OECD+G20 일부), 거기 없는 나라는
IMF WEO 연간치로 메워 커버리지를 넓힙니다.
  OECD EO(분기)
    · GGFLQ  : 일반정부 총부채 %GDP
    · GGINTP : 정부 이자지급 XDC
    · GDP    : 명목 GDP XDC
    → 이자/GDP = GGINTP / GDP * 100
  IMF WEO(연간, 보완)
    · GGXWDG_NGDP          : 일반정부 총부채 %GDP
    · GGXONLB_NGDP − GGXCNL_NGDP : 이자비용 %GDP (항등식)
전망치는 당해 연도 말까지만 남깁니다.
"""

from __future__ import annotations
from datetime import datetime
import time
import xml.etree.ElementTree as ET

import pandas as pd
import requests

import config_investment as inv_cfg
from data.imf_gold import _get_sdmx, BASE_URL, is_country

OECD_BASE = "https://sdmx.oecd.org/public/rest/data/OECD.ECO.MAD,DSD_EO@DF_EO,"
_OECD_EXTRA_NAMES = {"EA20": "유로지역"}

WEO_DEBT_URL = BASE_URL + "/IMF.RES,WEO,latest/.GGXWDG_NGDP.A"
WEO_PRIM_URL = BASE_URL + "/IMF.RES,WEO,latest/.GGXONLB_NGDP.A"
WEO_OVER_URL = BASE_URL + "/IMF.RES,WEO,latest/.GGXCNL_NGDP.A"
WEO_GDP_URL  = BASE_URL + "/IMF.RES,WEO,latest/.NGDPD.A"


def _oecd_get(measures: str, start: str = "2000-Q1") -> ET.Element:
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


def _oecd_parse(root: ET.Element) -> dict[str, pd.Series]:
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
            idx = pd.PeriodIndex([t.replace("-", "") for t, _ in obs], freq="Q").to_timestamp(how="end").normalize()
            out[country] = pd.Series([v for _, v in obs], index=idx).sort_index()
    return out


def _weo_fetch(url: str) -> dict[str, pd.Series]:
    out = {}
    for s in _get_sdmx(url, {"startPeriod": "1995"}).iter("Series"):
        obs = [(o.get("TIME_PERIOD"), o.get("OBS_VALUE")) for o in s.iter("Obs") if o.get("OBS_VALUE")]
        if not obs:
            continue
        idx = pd.to_datetime([f"{p}-12-31" for p, _ in obs])
        out[s.get("COUNTRY")] = pd.Series([float(v) for _, v in obs], index=idx).sort_index()
    return out


def load(n: int = 10, universe: int = 30) -> tuple[dict[str, pd.Series], dict[str, str]]:
    """(지표 키 → 시계열, 지표 키 → 나라 이름). 각국 분기 우선, 없으면 연간 WEO."""
    cutoff = pd.Timestamp(f"{datetime.now().year}-12-31")

    oecd_debt = _oecd_parse(_oecd_get("GGFLQ"))
    oecd_intp = _oecd_parse(_oecd_get("GGINTP"))
    oecd_gdp  = _oecd_parse(_oecd_get("GDP"))

    weo_debt = _weo_fetch(WEO_DEBT_URL)
    weo_prim = _weo_fetch(WEO_PRIM_URL)
    weo_over = _weo_fetch(WEO_OVER_URL)
    weo_gdp  = _weo_fetch(WEO_GDP_URL)

    latest_gdp = {c: s.iloc[-1] for c, s in weo_gdp.items() if is_country(c) and not s.empty}
    major = set(sorted(latest_gdp, key=latest_gdp.get, reverse=True)[:universe])
    major |= set(oecd_debt) | set(oecd_intp)

    def _trim(s: pd.Series) -> pd.Series:
        return s[s.index <= cutoff]

    # 부채
    debt_items = []
    for c in major:
        if c in oecd_debt:
            s = _trim(oecd_debt[c])
        elif c in weo_debt:
            s = _trim(weo_debt[c])
        else:
            continue
        if not s.empty:
            debt_items.append((c, s))
    debt_rank = sorted(debt_items, key=lambda cs: cs[1].iloc[-1], reverse=True)[:n]

    # 이자/GDP
    int_items = []
    for c in major:
        s = None
        if c in oecd_intp and c in oecd_gdp:
            df = pd.concat([oecd_intp[c], oecd_gdp[c]], axis=1, keys=["I", "G"]).dropna()
            s = _trim(df["I"] / df["G"] * 100)
        if (s is None or s.empty) and c in weo_prim and c in weo_over:
            df = pd.concat([weo_prim[c], weo_over[c]], axis=1, keys=["P", "O"]).dropna()
            s = _trim(df["P"] - df["O"])
        if s is not None and not s.empty:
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
