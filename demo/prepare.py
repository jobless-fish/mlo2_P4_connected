"""화면에 흘릴 실제 로그 줄을 HDFS.log 에서 뽑는다 (한 번만).  python demo/prepare.py <HDFS.log>"""
import csv, json, re, sys
from pathlib import Path
R = Path(__file__).resolve().parents[1]; EVERY = 300; MAX_LINES = 14
want, pick = set(), {"normal": None, "anomaly": None}
for n in (1, 2, 3, 4):
    truth = list(csv.DictReader(open(R / f"data/batches/batch_{n:02d}_truth.csv", encoding="utf-8")))
    want |= {r["BlockId"] for r in truth[::EVERY]} | {r["BlockId"] for r in [x for x in truth if x["Label"] == "Fail"][::8]}
feats = {r["BlockId"]: r["Features"] for r in csv.DictReader(open(R / "data/batches/batch_01.csv", encoding="utf-8"))}
for r in csv.DictReader(open(R / "data/batches/batch_01_truth.csv", encoding="utf-8")):
    k = "anomaly" if r["Label"] == "Fail" else "normal"; ev = feats[r["BlockId"]].strip("[]").split(",")
    if pick[k] is None and 8 <= len(ev) <= 30: pick[k] = {"block": r["BlockId"], "events": ev}; want.add(r["BlockId"])
rx, out = re.compile(rb"blk_-?\d+"), {}
keep = {w.encode() for w in want}
with open(sys.argv[1], "rb") as f:
    for line in f:
        m = rx.search(line)
        if m and m.group() in keep:
            a = out.setdefault(m.group().decode(), [0, []]); a[0] += 1
            if len(a[1]) < MAX_LINES: a[1].append(line.decode("utf-8", "replace").strip()[:230])
json.dump({"logs": out, "pick": pick}, open(R / "demo/logs.json", "w", encoding="utf-8"), ensure_ascii=False)
print("blocks", len(out), "wanted", len(want), {k: v["block"] for k, v in pick.items()})
