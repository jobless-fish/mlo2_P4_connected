"""로그 단위 평가 evaluate_stream (기획안 「평가 지표, 기준선, 임계값」, ① 작업 5번).

검증 블록의 로그를 한 줄씩 재생하며 운영과 같은 순서로 판정한다.
    줄마다: 즉시 경보 규칙(rules.json) → 아니면 모델 확률 >= 임계값 → 경보 (블록당 첫 경보만)
    블록 종료: training.block_rules.close_point (쓰기 미완료 600초 무로그면 이상 경보 + 닫기)
블록이 닫힐 때까지 한 번이라도 경보가 났으면 그 블록은 "경보". 블록 정답과 비교해 지표를 낸다.

지표 (C.STREAM_METRICS)
    block_recall·block_precision·block_f1   블록 기준
    detect_delay_logs_p50 / _sec_p50        맞힌 이상 블록의 첫 경보까지 로그 수(그 시점 n_events) / 첫 로그부터 초
    false_alerts_per_1k_normal              정상 블록 1,000개당 오경보 (게이트 경보 예산)
    alerts_per_day                          로그 ts 기준 하루 환산 블록 경보 수 (참값과 오경보 모두)
    cost                                    미탐 × COST_FN_WEIGHT + 오탐
Type 별 재현율·지연은 types(분석 전용, 입력 아님)를 주면 함께 낸다.

모델은 predict_proba 가 있는 sklearn 모델. features 로 입력 열을 고른다
(후보 = C.STREAM_FEATURES, 기준선 B 완성 블록 모델 = C.FEATURES, 기준선 A = model None).
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from training import config as C
from training.block_rules import DEFAULT_RULES, REASON_SILENCE, BlockRules, close_point

REASON_RULE = "rule"
REASON_MODEL = "model"


def close_table(rows: pd.DataFrame, rules: BlockRules = DEFAULT_RULES) -> pd.DataFrame:
    """블록별 종료 지점. rows 는 prefix_rows 결과(줄 순서)."""
    out = []
    for block, g in rows.groupby(C.ID_COLUMN, sort=False):
        cp = close_point(g["event_id"].tolist(), g["ts"].tolist(), rules)
        out.append((block, cp.index, cp.reason, cp.stage, cp.close_ts, cp.late_lines, len(g)))
    return pd.DataFrame(out, columns=[C.ID_COLUMN, "close_index", "close_reason", "close_stage",
                                      "close_ts", "late_lines", "n_lines"]).set_index(C.ID_COLUMN)


class StreamReplay:
    """검증 구간 재생 준비: 종료 지점 계산, 닫힌 뒤 줄 제거, 규칙 일치 표시. 모델·임계값마다 재사용한다."""

    def __init__(self, rows: pd.DataFrame, rule_events, rules: BlockRules = DEFAULT_RULES,
                 types: pd.Series | None = None):
        if rows.empty:
            raise ValueError("재생할 줄이 없습니다")
        rows = rows.reset_index(drop=True)
        self.closes = close_table(rows, rules)
        pos = rows.groupby(C.ID_COLUMN, sort=False).cumcount()
        keep = pos.to_numpy() <= self.closes["close_index"].reindex(rows[C.ID_COLUMN]).to_numpy()
        self.rows = rows[keep].reset_index(drop=True)
        self.pos = pos[keep].to_numpy()
        self.rule_hit = self.rows["event_id"].isin(set(rule_events)).to_numpy()
        first_ts = self.rows.groupby(C.ID_COLUMN, sort=False)["ts"].transform("min")
        self.first_ts = first_ts.to_numpy()
        blocks = self.rows.groupby(C.ID_COLUMN, sort=False)[C.LABEL_COLUMN].first()
        self.blocks = pd.DataFrame({C.LABEL_COLUMN: blocks.astype(int)}).join(self.closes)
        self.blocks["first_ts"] = self.rows.groupby(C.ID_COLUMN, sort=False)["ts"].min()
        last = self.rows.groupby(C.ID_COLUMN, sort=False).tail(1).set_index(C.ID_COLUMN)
        self.blocks["close_n_events"] = last[C.N_EVENTS_COLUMN]
        if types is not None:
            self.blocks["type"] = types.reindex(self.blocks.index)
        span = (self.rows["ts"].max() - self.rows["ts"].min()) / 86400
        self.span_days = float(span) if span > 0 else np.nan

    def with_rules(self, rule_events) -> "StreamReplay":
        """같은 재생에 규칙 목록만 바꾼 사본 (버전마다 rules.json 이 다를 수 있다)."""
        import copy
        other = copy.copy(self)
        other.rule_hit = self.rows["event_id"].isin(set(rule_events)).to_numpy()
        return other

    def proba(self, model, features) -> np.ndarray:
        if model is None:
            return np.zeros(len(self.rows))
        return model.predict_proba(self.rows[list(features)].astype("int64"))[:, 1]

    def block_results(self, proba: np.ndarray, threshold: float | None) -> pd.DataFrame:
        """블록별 판정. threshold None 이면 모델 경보 없음(기준선 A)."""
        hit = self.rule_hit.copy()
        model_hit = np.zeros(len(hit), bool) if threshold is None else (proba >= threshold)
        hit |= model_hit
        r = self.rows[[C.ID_COLUMN, C.N_EVENTS_COLUMN, "ts", "event_id"]].assign(
            hit=hit, rule=self.rule_hit, prob=proba)
        first = r[r["hit"]].groupby(C.ID_COLUMN, sort=False).head(1).set_index(C.ID_COLUMN)
        b = self.blocks.copy()
        b["max_prob"] = r.groupby(C.ID_COLUMN, sort=False)["prob"].max()
        b["alert"] = b.index.isin(first.index)
        b["alert_reason"] = None
        b.loc[first.index, "alert_reason"] = np.where(first["rule"], REASON_RULE, REASON_MODEL)
        b.loc[first.index, "alert_event"] = first["event_id"]
        b.loc[first.index, "alert_n_events"] = first[C.N_EVENTS_COLUMN]
        b.loc[first.index, "alert_ts"] = first["ts"]
        b.loc[first.index, "alert_prob"] = first["prob"]
        silence = (~b["alert"]) & (b["close_reason"] == REASON_SILENCE)
        b.loc[silence, "alert"] = True
        b.loc[silence, "alert_reason"] = REASON_SILENCE
        b.loc[silence, "alert_n_events"] = b.loc[silence, "close_n_events"]
        b.loc[silence, "alert_ts"] = b.loc[silence, "close_ts"]
        b["delay_logs"] = b["alert_n_events"].where(b["alert"])
        b["delay_sec"] = (b["alert_ts"] - b["first_ts"]).where(b["alert"])
        return b

    def metrics(self, b: pd.DataFrame, fn_weight: float = C.COST_FN_WEIGHT) -> dict:
        y, a = b[C.LABEL_COLUMN].astype(bool), b["alert"].astype(bool)
        tp, fp, fn = int((y & a).sum()), int((~y & a).sum()), int((y & ~a).sum())
        normal = int((~y).sum())
        prec = tp / (tp + fp) if tp + fp else 0.0
        rec = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
        det = b[y & a]
        out = {
            "block_recall": rec, "block_precision": prec, "block_f1": f1,
            "detect_delay_logs_p50": float(det["delay_logs"].median()) if len(det) else float("nan"),
            "detect_delay_sec_p50": float(det["delay_sec"].median()) if len(det) else float("nan"),
            "false_alerts_per_1k_normal": fp / normal * 1000 if normal else float("nan"),
            "alerts_per_day": float(a.sum() / self.span_days) if self.span_days == self.span_days else float("nan"),
            "cost": float(fn * fn_weight + fp),
            "tp": tp, "fp": fp, "fn": fn, "blocks": int(len(b)), "anomaly_blocks": int(y.sum()),
            "normal_blocks": normal,
        }
        for reason in (REASON_RULE, REASON_MODEL, REASON_SILENCE):
            out[f"alerts_{reason}"] = int((b["alert_reason"] == reason).sum())
        out["late_line_blocks"] = int((b["late_lines"] > 0).sum())
        out["late_lines"] = int(b["late_lines"].sum())
        return out


def type_table(b: pd.DataFrame) -> pd.DataFrame:
    """이상 Type 별 재현율·지연 (결과 해석용). b 에 type 열이 있어야 한다."""
    if "type" not in b:
        return pd.DataFrame()
    an = b[b[C.LABEL_COLUMN] == 1]
    g = an.groupby(an["type"].astype("Int64").astype(str), dropna=False)
    t = pd.DataFrame({"blocks": g.size(), "detected": g["alert"].sum().astype(int),
                      "delay_logs_p50": g["delay_logs"].median(), "delay_sec_p50": g["delay_sec"].median(),
                      "by_rule": g["alert_reason"].apply(lambda s: int((s == REASON_RULE).sum())),
                      "by_model": g["alert_reason"].apply(lambda s: int((s == REASON_MODEL).sum())),
                      "by_silence": g["alert_reason"].apply(lambda s: int((s == REASON_SILENCE).sum()))})
    t["recall"] = t["detected"] / t["blocks"]
    return t.sort_values("blocks", ascending=False)


def evaluate_stream(replay: StreamReplay, model=None, features=C.STREAM_FEATURES,
                    thresholds=C.STREAM_THRESHOLDS, fn_weight: float = C.COST_FN_WEIGHT) -> tuple[pd.DataFrame, np.ndarray]:
    """임계값별 지표 표와 줄별 확률. model None 이면 기준선 A(규칙 + 무로그) 한 행."""
    proba = replay.proba(model, features)
    rows = []
    for t in ([None] if model is None else thresholds):
        m = replay.metrics(replay.block_results(proba, t), fn_weight)
        rows.append({"threshold": float("nan") if t is None else float(t), **m})
    return pd.DataFrame(rows), proba


def choose_threshold(table: pd.DataFrame, budget: float = C.GATE_MAX_FALSE_ALERTS_PER_1K_NORMAL,
                     fn_weight: float | None = None) -> dict:
    """오경보 예산을 지키는 임계값 중 비용 최소, 같으면 탐지 지연이 짧은 값, 그래도 같으면 DEFAULT_THRESHOLD 에
    가까운 값. 예산을 지키는 값이 없으면 None.
    fn_weight 를 주면 그 가중치로 비용을 다시 계산한다 (민감도 확인)."""
    t = table.copy()
    if fn_weight is not None:
        t["cost"] = t["fn"] * fn_weight + t["fp"]
    ok = t[t["false_alerts_per_1k_normal"] <= budget]
    if ok.empty:
        return {"threshold": None, "reason": f"정상 1,000개당 오경보 {budget:g} 이하인 임계값 없음"}
    # 비용·지연까지 같으면(평평한 구간) 지금 기본 임계값(DEFAULT_THRESHOLD)에 가까운 값: 한쪽 끝 값보다 덜 민감하다
    ok = ok.assign(_dist=(ok["threshold"] - C.DEFAULT_THRESHOLD).abs())
    best = ok.sort_values(["cost", "detect_delay_logs_p50", "_dist", "threshold"], na_position="last").iloc[0]
    return {"threshold": None if pd.isna(best["threshold"]) else float(best["threshold"]),
            "cost": float(best["cost"]), "reason": "예산 안에서 비용 최소"}


# ---------------------------------------------------------------------------
# 준비: 파싱 결과 → 검증 구간 재생 (stream_compare·train·registry 가 같은 방식으로 쓴다)
# ---------------------------------------------------------------------------
def load_types(train_path=None) -> pd.Series | None:
    """블록별 이상 Type (분석·결과 해석 전용. 모델 입력에 절대 넣지 않는다). 열이 없으면 None."""
    train_path = train_path or C.TRAIN_FILE
    head = pd.read_csv(train_path, nrows=0).columns
    if C.RAW_TYPE_COLUMN not in head or C.RAW_ID_COLUMN not in head:
        return None
    t = pd.read_csv(train_path, usecols=[C.RAW_ID_COLUMN, C.RAW_TYPE_COLUMN])
    return t.set_index(C.RAW_ID_COLUMN)[C.RAW_TYPE_COLUMN]


def build_replay(events_path=None, train_path=None, rules_path=None,
                 split: str = C.SPLIT_VALID, rules: BlockRules = DEFAULT_RULES) -> StreamReplay:
    """train_events.parquet + train.csv + rules.json → split 구간 StreamReplay. 경로 생략 시 config 값(호출 시점)."""
    events_path = events_path or C.TRAIN_EVENTS_FILE
    train_path = train_path or C.TRAIN_FILE
    rules_path = rules_path or C.RULES_FILE
    from training.features import load_split
    from training.rules import RuleSet
    from training.snapshot import block_table, prefix_rows

    train = load_split(train_path)
    events = pd.read_parquet(events_path, columns=["line_no", "ts", "block_id", "event_id"])
    rows = prefix_rows(events, block_table(train))
    rows = rows[rows[C.SPLIT_COLUMN] == split]
    return StreamReplay(rows, RuleSet.load(rules_path).events, rules, load_types(train_path))
