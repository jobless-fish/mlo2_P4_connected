"""MLflow 레지스트리 → 대시보드 등록용 CSV (명세서 11장, "데이터·모델" 메뉴).

    python -m training.export                     # reports/part1/ 에 저장
    python -m training.export --out reports/part1

만드는 파일
    experiments.csv    model_name, model_version, f1, precision, recall, pr_auc, alerts_per_1k
                       → "데이터·모델 → 모델 실험 비교"
    model_history.csv  model_version, action, ts, alias, reason, f1
                       → "데이터·모델 → 모델 변경 이력"
시각은 UTC ISO(끝에 Z), action ∈ registered / promoted / rejected / rolled_back / forced.
"""
from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from training import config as C
from training.registry import get_client

log = logging.getLogger(__name__)

STATUS_TO_ACTION = {"champion": "promoted", "previous": "promoted", "archived": "promoted",
                    "rejected": "rejected", "rolled_back": "rolled_back"}


def _iso(ms) -> str | None:
    if not ms:
        return None
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def collect() -> tuple[pd.DataFrame, pd.DataFrame]:
    client = get_client()
    versions = sorted(client.search_model_versions(f"name='{C.MODEL_NAME}'"), key=lambda v: int(v.version))
    aliases: dict[str, list[str]] = {}
    for alias in (C.ALIAS_CHAMPION, C.ALIAS_PREVIOUS, C.ALIAS_CHALLENGER):
        try:
            aliases.setdefault(str(client.get_model_version_by_alias(C.MODEL_NAME, alias).version), []).append(alias)
        except Exception:
            pass

    exp_rows, hist_rows = [], []
    for mv in versions:
        ver, tags = str(mv.version), mv.tags or {}
        metrics = client.get_run(mv.run_id).data.metrics if mv.run_id else {}
        exp_rows.append({"model_name": tags.get(C.TAG_MODEL_TYPE, "unknown"), "model_version": ver,
                         **{m: metrics.get(m) for m in C.METRICS}})
        action = "forced" if tags.get(C.TAG_GATE_RESULT) == "forced" else \
            STATUS_TO_ACTION.get(tags.get(C.TAG_STATUS), "registered")
        hist_rows.append({"model_version": ver, "action": action,
                          "ts": _iso(mv.last_updated_timestamp or mv.creation_timestamp),
                          "alias": ",".join(aliases.get(ver, [])), "reason": tags.get(C.TAG_GATE_REASON, ""),
                          "f1": metrics.get("f1")})
    return pd.DataFrame(exp_rows), pd.DataFrame(hist_rows)


def main(argv=None) -> dict:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", default=str(C.REPORT_DIR))
    out = Path(p.parse_args(argv).out)
    out.mkdir(parents=True, exist_ok=True)
    exp, hist = collect()
    exp.to_csv(out / "experiments.csv", index=False, encoding="utf-8")
    hist.to_csv(out / "model_history.csv", index=False, encoding="utf-8")
    res = {"experiments": str(out / "experiments.csv"), "model_history": str(out / "model_history.csv"),
           "versions": len(exp)}
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return res


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    main()
