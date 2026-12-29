"""대시보드 지표를 주간 리포트용 JSON으로 저장한다. main_combined.py가 WEEKLY_JSON 환경변수가 있을 때만 부른다."""
import json
from datetime import datetime
from pathlib import Path

import pandas as pd

FREQ = [(4, "일간"), (10, "주간"), (45, "월간"), (120, "분기"), (10**6, "연간")]


def _ref(s: pd.Series, days: int):
    past = s[s.index <= s.index[-1] - pd.Timedelta(days=days)]
    return None if past.empty else float(s.iloc[-1] - past.iloc[-1])


def one(s: pd.Series) -> dict:
    """일간·주간 지표는 1주 전과, 월간 이상은 직전 발표값과 비교한다 (월간 지표에 '1주 변화'는 없다)."""
    s = s.dropna().sort_index()
    gap = s.index.to_series().diff().dt.days.tail(24).median()
    freq = next(n for lim, n in FREQ if not gap > lim)
    if freq in ("일간", "주간"):
        past = s[s.index <= s.index[-1] - pd.Timedelta(days=7)]
        base = s.groupby(s.index.to_period("W-FRI")).last()
    else:
        past, base = s.iloc[:-1], s
    prev = None if past.empty else past.iloc[-1]
    chg = None if prev is None else float(s.iloc[-1] - prev)
    five = s[s.index >= s.index[-1] - pd.DateOffset(years=5)]
    moves = base.tail(261 if freq in ("일간", "주간") else 61).diff().dropna()   # 최근 약 5년의 '한 번 움직임' 크기
    typical = float(moves.abs().mean()) if len(moves) >= 12 else 0.0
    thin = s[s.index >= s.index[-1] - pd.DateOffset(years=3)]
    if freq == "일간":
        thin = thin.groupby(thin.index.to_period("W-FRI")).tail(1)
    return dict(
        freq=freq, value=float(s.iloc[-1]), date=f"{s.index[-1]:%Y-%m-%d}",
        prev=None if prev is None else float(prev), prev_date=None if prev is None else f"{past.index[-1]:%Y-%m-%d}",
        chg=chg, times=round(abs(chg) / typical, 1) if chg is not None and typical > 0 else None,
        m1=_ref(s, 30), m3=_ref(s, 90), y1=_ref(s, 365),
        pct5=round(float((five <= s.iloc[-1]).mean() * 100)) if len(five) >= 10 else None,
        pts=[[f"{d:%Y-%m-%d}", round(float(v), 4)] for d, v in thin.items()],
    )


def save(path: str, results: list, category_meta: dict, groups: list, capitulation: dict) -> None:
    group_of = {c: g for g, cats in groups for c in cats}
    out, missing = {}, []
    for r in results:
        if r.series.dropna().empty:
            missing.append(r.key)
            continue
        out[r.key] = dict(name=r.name_ko, unit="%p" if r.key == "SOFR_SPR" else r.unit, group=group_of[r.category], category=category_meta[r.category][0],
                          source=r.source, released=r.released_date, up=r.when_up, down=r.when_down, **one(r.series))
    cap = dict(stage=capitulation["stage"], b_verdict=capitulation["b_verdict"], crisis_n=capitulation["crisis_n"],
               checks=[dict(track=c.group, label=c.label, value=c.value_text, met=bool(c.met))
                       for c in capitulation["a"] + capitulation["b"] + capitulation["crisis"] + [capitulation["spiral"]]])
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(dict(made=f"{datetime.now():%Y-%m-%d %H:%M}", missing=missing, capitulation=cap, indicators=out),
                                     ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(f"  ✅  주간 리포트 자료 저장: {path} (지표 {len(out)}개, 빠진 지표 {missing or '없음'})")


if __name__ == "__main__":
    d = pd.date_range("2024-01-01", "2026-12-25", freq="D")
    r = one(pd.Series(range(len(d)), index=d, dtype=float))
    assert (r["freq"], r["chg"], r["prev_date"], r["times"]) == ("일간", 7.0, "2026-12-18", 1.0)
    m = pd.date_range("2022-01-01", "2026-11-01", freq="MS")
    r = one(pd.Series(range(len(m)), index=m, dtype=float))
    assert (r["freq"], r["chg"], r["prev_date"]) == ("월간", 1.0, "2026-10-01")
    print("ok")
