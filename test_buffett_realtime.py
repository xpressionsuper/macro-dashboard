"""버핏 지표 실시간 추정 계산 점검. 실행: python test_buffett_realtime.py"""
import pandas as pd

from main_combined import CombinedDashboard

mv  = pd.Series([100.0, 200.0], index=pd.to_datetime(["2026-01-01", "2026-04-01"]))   # 1Q·2Q 분기말 잔액 (FRED식 분기 첫날 표기)
gdp = pd.Series([50.0, 50.0, 100.0], index=pd.to_datetime(["2026-01-01", "2026-04-01", "2026-07-01"]))
spx = pd.Series([10.0, 20.0, 30.0], index=pd.to_datetime(["2026-03-31", "2026-06-30", "2026-08-03"]))

est = CombinedDashboard._buffett_realtime(mv, gdp, spx)
assert est["2026-03-31"] == 200.0   # 1Q 분기말: 100 / 50
assert est["2026-06-30"] == 400.0   # 2Q 분기말 기준점으로 갈아탐: 200 / 50 (1Q 기준 환산값 400과 일치)
assert est["2026-08-03"] == 300.0   # 200 × 30/20 = 300, 3Q GDP 100으로 나눔
print("ok")
