"""실시간 추정치(버핏 지표·이자비용/GDP)·주요국 M2 달러 환산 계산 점검. 실행: python test_realtime_estimates.py"""
import pandas as pd

from main_combined import CombinedDashboard

mv  = pd.Series([100.0, 200.0], index=pd.to_datetime(["2026-01-01", "2026-04-01"]))   # 1Q·2Q 분기말 잔액 (FRED식 분기 첫날 표기)
gdp = pd.Series([50.0, 50.0, 100.0], index=pd.to_datetime(["2026-01-01", "2026-04-01", "2026-07-01"]))
spx = pd.Series([10.0, 20.0, 30.0], index=pd.to_datetime(["2026-03-31", "2026-06-30", "2026-08-03"]))

est = CombinedDashboard._buffett_realtime(mv, gdp, spx)
assert est["2026-03-31"] == 200.0   # 1Q 분기말: 100 / 50
assert est["2026-06-30"] == 400.0   # 2Q 분기말 기준점으로 갈아탐: 200 / 50 (1Q 기준 환산값 400과 일치)
assert est["2026-08-03"] == 300.0   # 200 × 30/20 = 300, 3Q GDP 100으로 나눔

# 이자비용/GDP: 1Q 평균 지수(2%×100=200)에 공식 40을 맞춘 비율 0.2를, 공식치가 없는 4월(3%×100=300)에도 씀
me = lambda *d: pd.to_datetime(list(d))
rate = pd.Series([2.0, 2.0, 2.0, 3.0], index=me("2026-01-31", "2026-02-28", "2026-03-31", "2026-04-30"))
debt = pd.Series(100.0, index=rate.index)
interest = pd.Series([40.0], index=me("2026-01-01"))
gdp2 = pd.Series([1000.0, 1000.0], index=me("2026-01-01", "2026-04-01"))
est2 = CombinedDashboard._interest_realtime(interest, gdp2, rate, debt)
assert list(est2.index) == list(rate.index)
assert est2["2026-01-31":"2026-03-31"].mean() == 4.0   # 공식 분기 평균 = 40/1000
assert est2["2026-04-30"] == 6.0                       # 300 × 0.2 / 1000

# 주요국 M2 달러 환산: 유로·파운드 환율은 '1단위당 달러'라 곱하고, 엔·원은 '1달러당 현지통화'라 나눔. 환율은 월평균
from data.global_m2 import to_usd, yoy, rebase
m = pd.to_datetime(["2026-01-01"])
d = pd.to_datetime(["2026-01-05", "2026-01-20"])
usd = to_usd({"US": pd.Series([100.0], m), "EZ": pd.Series([10.0], m), "KR": pd.Series([2800.0], m)},
             {"EZ": pd.Series([1.0, 1.2], d), "KR": pd.Series([1300.0, 1500.0], d)})
assert usd["US"].iloc[0] == 100.0
assert abs(usd["EZ"].iloc[0] - 11.0) < 1e-9    # 10 × 평균 1.1
assert abs(usd["KR"].iloc[0] - 2.0) < 1e-9     # 2800 ÷ 평균 1400
print("ok")

# M2 전년비: 1년 전 같은 달 대비 %, 1년 전 값이 없는 달은 버림
_s = pd.Series([100.0, 105.0, 110.0], index=pd.to_datetime(["2024-01-01", "2024-06-01", "2025-01-01"]))
_y = yoy(_s)
assert list(_y.index) == [pd.Timestamp("2025-01-01")] and abs(_y.iloc[0] - 10) < 1e-9
print("yoy ok")

# 2020.1=100 지수: 기준월 값이 100, 기준월이 없으면 빈 시리즈
_r = rebase(pd.Series([50.0, 60.0], index=pd.to_datetime(["2020-01-01", "2021-01-01"])))
assert _r.tolist() == [100.0, 120.0] and rebase(_s).empty
print("rebase ok")
