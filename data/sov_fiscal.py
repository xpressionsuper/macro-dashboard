"""
data/sov_fiscal.py ─ IMF WEO 주요국 정부부채/GDP · 이자비용/GDP 상위 N개국 시계열
=====================================================================
IMF World Economic Outlook(WEO)에서 각국 연간 재정 지표를 SDMX API로 받아,
GDP 상위 ~30개국 중에서 '총부채/GDP'와 '이자비용/GDP'가 큰 순으로 각각 N개국을
뽑아 시계열로 돌려줍니다. 이자비용 = 기초재정수지 - 전체재정수지 (항등식).
"""

from __future__ import annotations
from datetime import datetime

import pandas as pd

import config_investment as inv_cfg
from data.imf_gold import _get_sdmx, BASE_URL, is_country

DEBT_URL = BASE_URL + "/IMF.RES,WEO,latest/.GGXWDG_NGDP.A"
PRIM_URL = BASE_URL + "/IMF.RES,WEO,latest/.GGXONLB_NGDP.A"
OVER_URL = BASE_URL + "/IMF.RES,WEO,latest/.GGXCNL_NGDP.A"
GDP_URL  = BASE_URL + "/IMF.RES,WEO,latest/.NGDPD.A"


def _fetch_annual(url: str) -> dict[str, pd.Series]:
    out = {}
    for s in _get_sdmx(url, {"startPeriod": "1995"}).iter("Series"):
        obs = [(o.get("TIME_PERIOD"), o.get("OBS_VALUE")) for o in s.iter("Obs") if o.get("OBS_VALUE")]
        if not obs:
            continue
        idx = pd.to_datetime([f"{p}-01-01" for p, _ in obs])
        out[s.get("COUNTRY")] = pd.Series([float(v) for _, v in obs], index=idx).sort_index()
    return out


def load(n: int = 10, universe: int = 30) -> tuple[dict[str, pd.Series], dict[str, str]]:
    """(지표 키 → 시계열, 지표 키 → 그 자리에 뽑힌 나라 이름). 과거~최근 실적치만, 전망치는 버림."""
    # 당해 연도까지(IMF 추정치 포함)만 남기고 그 이후 전망치는 뺌
    cutoff = pd.Timestamp(f"{datetime.now().year + 1}-01-01")

    debt = _fetch_annual(DEBT_URL)
    prim = _fetch_annual(PRIM_URL)
    over = _fetch_annual(OVER_URL)
    gdp  = _fetch_annual(GDP_URL)

    latest_gdp = {c: s.iloc[-1] for c, s in gdp.items() if is_country(c) and not s.empty}
    major = sorted(latest_gdp, key=latest_gdp.get, reverse=True)[:universe]

    def _trim(s: pd.Series) -> pd.Series:
        return s[s.index < cutoff]

    debt_items = [(c, _trim(debt[c])) for c in major if c in debt]
    debt_items = [(c, s) for c, s in debt_items if not s.empty]
    debt_rank = sorted(debt_items, key=lambda cs: cs[1].iloc[-1], reverse=True)[:n]

    int_items = []
    for c in major:
        if c in prim and c in over:
            df = pd.concat([prim[c], over[c]], axis=1, keys=["P", "O"]).dropna()
            s = _trim(df["P"] - df["O"])
            if not s.empty:
                int_items.append((c, s))
    int_rank = sorted(int_items, key=lambda cs: cs[1].iloc[-1], reverse=True)[:n]

    raw, names = {}, {}
    for rank, (code, s) in enumerate(debt_rank, start=1):
        key = f"SOV_DEBT_{rank}"
        raw[key] = s.rename(key)
        names[key] = inv_cfg.CB_GOLD_NAMES.get(code, code)
    for rank, (code, s) in enumerate(int_rank, start=1):
        key = f"SOV_INT_{rank}"
        raw[key] = s.rename(key)
        names[key] = inv_cfg.CB_GOLD_NAMES.get(code, code)
    return raw, names
