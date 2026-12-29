"""
data/global_m2.py ─ 주요국 M2 통화량 — 각국 중앙은행 원본에서 받음
나라별 비교는 현지 통화 그대로 2020.1=100 지수·전년비, 합계만 달러로 환산.
=====================================================================
FRED의 미국 외 M2(OECD 경유)는 2017~2023년에 갱신이 끊겼고 IMF는 1년 넘게 늦어서,
각국 중앙은행 공개 API에서 직접 받고 FRED 일별 환율의 월평균으로 십억 달러($B)로 바꿉니다.
중국은 국가통계국이 해외 접속을 막고(403) 다른 무료 출처는 몇 년씩 늦어 뺐습니다.

  미국   FRED M2SL (십억 달러, 계절조정)
  유로존 ECB BSI M2 (백만 유로, 계절조정)                    × USD/EUR
  일본   BOJ M2 평잔 (1억 엔)                                ÷ JPY/USD
  영국   BoE M4 LPMAUYN (백만 파운드) — 영국은 M2 대신 M4가 대표 광의통화 × USD/GBP
  한국   한국은행 ECOS 161Y005 M2 평잔 계절조정 (십억 원)   ÷ KRW/USD
ponytail: 나라마다 평잔/말잔·계절조정 여부가 조금 달라 합계에 작은 계절 굴곡이 섞임 — 추세 비교용.
"""

import io
import os

import pandas as pd
import requests

from data.fred_client import FredClient

COUNTRIES = ["US", "EZ", "JP", "UK", "KR"]   # 지표 키 GM2_<나라> 순서


def _month_start(idx) -> pd.DatetimeIndex:
    return pd.DatetimeIndex(idx).to_period("M").to_timestamp()


def _ecb(start: str) -> pd.Series:
    r = requests.get("https://data-api.ecb.europa.eu/service/data/BSI/M.U2.Y.V.M20.X.1.U2.2300.Z01.E",
                     params={"startPeriod": start[:7], "format": "csvdata"}, timeout=60)
    r.raise_for_status()
    df = pd.read_csv(io.StringIO(r.text))
    return pd.Series(df["OBS_VALUE"].values / 1_000, index=_month_start(pd.to_datetime(df["TIME_PERIOD"])))  # 십억 유로


def _boj(start: str) -> pd.Series:
    j = requests.get("https://www.stat-search.boj.or.jp/api/v1/getDataCode", timeout=60, params={
        "format": "json", "lang": "en", "db": "MD02", "code": "MAM1NAM2M2MO", "startDate": start[:7].replace("-", ""),
    }).json()
    v = j["RESULTSET"][0]["VALUES"]
    s = pd.Series(v["VALUES"], index=pd.to_datetime([str(d) for d in v["SURVEY_DATES"]], format="%Y%m"), dtype=float)
    return s.dropna() / 10   # 1억 엔 → 십억 엔


def _boe(start: str) -> pd.Series:
    r = requests.get("https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp", timeout=60,
                     headers={"User-Agent": "Mozilla/5.0"},   # 브라우저 UA가 없으면 거절함
                     params={"csv.x": "yes", "Datefrom": pd.Timestamp(start).strftime("%d/%b/%Y"), "Dateto": "now",
                             "SeriesCodes": "LPMAUYN", "CSVF": "TN", "UsingCodes": "Y"})
    r.raise_for_status()
    df = pd.read_csv(io.StringIO(r.text))
    return pd.Series(df.iloc[:, 1].values / 1_000, index=_month_start(pd.to_datetime(df.iloc[:, 0], format="%d %b %Y")))


def _ecos(start: str) -> pd.Series:
    key = os.environ.get("ECOS_API_KEY", "")
    if not key:
        raise ValueError("ECOS_API_KEY 없음")
    end = pd.Timestamp.now().strftime("%Y%m")
    j = requests.get(f"https://ecos.bok.or.kr/api/StatisticSearch/{key}/json/kr/1/1000/161Y005/M/"
                     f"{start[:7].replace('-', '')}/{end}/BBHS00", timeout=60).json()
    rows = j["StatisticSearch"]["row"]
    return pd.Series([float(r["DATA_VALUE"]) for r in rows],
                     index=pd.to_datetime([r["TIME"] for r in rows], format="%Y%m"))   # 십억 원


def to_usd(local: dict[str, pd.Series], fx: dict[str, pd.Series]) -> dict[str, pd.Series]:
    """현지 통화(십억) M2 + 일별 환율 → 십억 달러. 환율은 월평균, 환율이 없는 달은 버림."""
    out = {}
    for c, s in local.items():
        if c == "US":
            out[c] = s
            continue
        rate = fx[c].resample("MS").mean().reindex(s.index)
        out[c] = (s * rate if c in ("EZ", "UK") else s / rate).dropna()   # EZ·UK 환율은 '1단위당 달러'
    return out


def yoy(s: pd.Series) -> pd.Series:
    """월별 시리즈의 전년 같은 달 대비 증가율(%). 1년 전 달이 없으면 버림."""
    if s.empty:   # 수집에 실패한 나라 — 날짜 인덱스가 없어 shift가 죽는다
        return s
    return (s / s.shift(freq=pd.DateOffset(years=1)) - 1).dropna() * 100


BASE = pd.Timestamp("2020-01-01")   # 나라별 비교 지수의 기준월(=100), 코로나 직전


def rebase(s: pd.Series) -> pd.Series:
    """BASE 달 값을 100으로 맞춘 지수. 기준월 값이 없으면 빈 시리즈."""
    return s / s[BASE] * 100 if BASE in s.index else pd.Series(dtype=float)


def load(fred: FredClient, us_m2: pd.Series) -> dict[str, pd.Series]:
    """GM2_<나라>(현지 통화, 2020.1=100 지수), GM2Y_<나라>(현지 통화 전년비 %),
    GM2_TOTAL(5개국을 달러로 바꿔 더한 $B, 다 있는 달만). 실패한 나라는 빈 시리즈."""
    start = fred._start
    fx = {"EZ": fred.fetch_series("DEXUSEU", label="달러/유로 환율"),
          "JP": fred.fetch_series("DEXJPUS", label="엔/달러 환율"),
          "UK": fred.fetch_series("DEXUSUK", label="달러/파운드 환율"),
          "KR": fred.fetch_series("DEXKOUS", label="원/달러 환율")}
    local = {"US": us_m2}
    for c, fetch in (("EZ", _ecb), ("JP", _boj), ("UK", _boe), ("KR", _ecos)):
        try:
            local[c] = fetch(start).sort_index()
        except Exception as exc:
            print(f"  ❌  {'M2 ' + c:<36} 최종 실패 → {exc}")
            local[c] = pd.Series(dtype=float)
    out = {}
    for c in COUNTRIES:
        out[f"GM2_{c}"] = rebase(local[c]).rename(f"GM2_{c}")
        out[f"GM2Y_{c}"] = yoy(local[c]).rename(f"GM2Y_{c}")
        print(f"  {'✅' if len(out[f'GM2_{c}']) else '❌'}  {'M2 ' + c:<36} {len(out[f'GM2_{c}'])} pts")
    usd = to_usd({c: s for c, s in local.items() if not s.empty}, fx)
    # 한 나라라도 빠지면 합계가 뚝 떨어진 것처럼 보이므로 다 있을 때만
    out["GM2_TOTAL"] = (pd.concat([usd[c] for c in COUNTRIES], axis=1).dropna().sum(axis=1)
                        if all(c in usd for c in COUNTRIES) else pd.Series(dtype=float)).rename("GM2_TOTAL")
    return out
