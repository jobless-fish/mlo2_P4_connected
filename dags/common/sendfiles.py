"""④ 배치 파일과 같은 블록의 E1~E29 행을 ② 송신기용 파일(send/day_NN.csv)로 만든다 (표준 라이브러리만).

② streamer/send.py 는 E1~E29 열이 든 파일을 보낸다. ④ 배치 파일(data/batches/batch_NN.csv)에는 이벤트 순서만 있어서,
① 이 나눈 data/occurrence_split/test.csv 에서 배치의 row_range 만큼 잘라 같은 블록·같은 순서인지 확인하고 쓴다.
② 송신기에 --batch 가 생기면 이 도구는 필요 없다.

    python3 dags/common/sendfiles.py data send          # → send/day_01.csv … (배치 번호 = 일차 번호)
    python3 streamer/send.py --day 1 --data-dir send   # 배치 1 을 보낸다
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

BAD = {"fail", "1", "anomaly", "true"}


def build(data: Path, out: Path, only: set[int] | None = None) -> list[dict]:
    meta = json.loads((data / "batches" / "batches.json").read_text(encoding="utf-8"))
    plan = sorted((p for p in meta["batches"] if only is None or int(p["batch"]) in only), key=lambda p: p["row_range"][0])
    if not plan:
        raise SystemExit("만들 배치가 없습니다 (batches.json)")
    out.mkdir(parents=True, exist_ok=True)
    done = []
    with (data / "occurrence_split" / "test.csv").open(newline="", encoding="utf-8") as f:
        rows = csv.reader(f)
        header = next(rows)
        if "BlockId" not in header or "E1" not in header:
            raise SystemExit("occurrence_split/test.csv 에 BlockId·E1~E29 열이 없습니다")
        at, i, label = header.index("BlockId"), -1, header.index("Label") if "Label" in header else None
        for p in plan:
            a, b = p["row_range"]
            ids = _column(data / "batches" / p["file"], "BlockId")
            truth = dict(zip(_column(data / "batches" / p["truth_file"], "BlockId"),
                             _column(data / "batches" / p["truth_file"], "Label")))
            target = out / f"day_{int(p['batch']):02d}.csv"
            tmp = target.with_suffix(".tmp")
            n = bad = 0
            with tmp.open("w", newline="", encoding="utf-8") as g:
                w = csv.writer(g, lineterminator="\n")
                w.writerow(header)
                while i < b:
                    row = next(rows)
                    i += 1
                    if i < a:
                        continue
                    block = row[at]
                    if n >= len(ids) or ids[n] != block:
                        tmp.unlink()
                        raise SystemExit(f"배치 {p['batch']}: {n + 1}번째 블록이 다릅니다 ({block} ≠ 배치 파일)")
                    if label is not None and str(row[label]) != str(truth.get(block)):
                        tmp.unlink()
                        raise SystemExit(f"배치 {p['batch']}: {block} 정답이 다릅니다")
                    bad += str(truth.get(block, "")).lower() in BAD
                    w.writerow(row)
                    n += 1
            if n != len(ids):
                tmp.unlink()
                raise SystemExit(f"배치 {p['batch']}: 블록 수가 다릅니다 ({n} ≠ {len(ids)})")
            tmp.replace(target)
            done.append({"batch": int(p["batch"]), "file": str(target), "blocks": n, "anomalies": bad})
            print(f"배치 {p['batch']}: {n:,}블록 · 이상 {bad:,} → {target} (BlockId·정답이 배치 파일과 같음)")
    return done


def _column(path: Path, name: str) -> list[str]:
    with path.open(newline="", encoding="utf-8") as f:
        return [r[name] for r in csv.DictReader(f)]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("data", type=Path, help="데이터 폴더 (batches/·occurrence_split/ 가 있는 곳)")
    p.add_argument("out", type=Path, help="송신 파일을 둘 폴더")
    p.add_argument("--batch", action="append", type=int, help="이 배치만 (여러 번 줄 수 있음)")
    a = p.parse_args(argv)
    build(a.data, a.out, set(a.batch) if a.batch else None)
    return 0


if __name__ == "__main__":
    sys.exit(main())
