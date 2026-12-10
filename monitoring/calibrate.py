"""기준값 정하기 (명세서 10장 '실측으로 확정'): 1~10일차와 드리프트 배치의 drift_share 를 모두 재서 표로 보여 준다.
drift 표에는 쓰지 않는다. 자연 변동의 최댓값과 드리프트 배치 사이 값을 DRIFT_SHARE_THRESHOLD 로 제안한다.

    python -m monitoring.calibrate            # 리포트 없이 빠르게
    python -m monitoring.calibrate --reports  # reports/drift_N.html 도 저장
"""
from __future__ import annotations

import argparse
import sys

from monitoring import settings as S
from monitoring.drift import default_path, measure


def calibrate(days=range(1, 11), save_report: bool = False) -> dict:
    shares = {}
    for d in [*days, S.DRIFT_DAY]:
        p = default_path(d)
        if p.exists():
            shares[str(d)] = measure(d, p, save_report=save_report)["drift_share"]
    natural = [v for k, v in shares.items() if k != S.DRIFT_DAY]
    drift = shares.get(S.DRIFT_DAY)
    suggest = None
    if natural and drift is not None and drift > max(natural):
        suggest = round((max(natural) + drift) / 2, 3)
    return {"shares": shares, "natural_max": max(natural) if natural else None, "drift": drift, "suggest": suggest}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="drift_share 실측과 기준값 제안")
    ap.add_argument("--reports", action="store_true")
    r = calibrate(save_report=ap.parse_args(argv).reports)
    for k, v in r["shares"].items():
        print(f"{k:>6}  {v:.3f}")
    print(f"자연 변동 최댓값 {r['natural_max']} · 드리프트 배치 {r['drift']} · 현재 기준 {S.threshold()}")
    print(f"제안 DRIFT_SHARE_THRESHOLD={r['suggest']}" if r["suggest"] is not None
          else "드리프트 배치가 자연 변동보다 크지 않아 기준을 제안할 수 없습니다 (배치·특징 확인 필요)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
