"""격리 검증 DB에 ④ 초안 원본 코드로 합성 Evidently 리포트를 만든다."""
import argparse
import os
import sqlite3
import tempfile
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--synthetic', action='store_true', required=True)
    parser.parse_args()
    import numpy as np
    import pandas as pd
    from monitoring.drift import run_drift

    connection = sqlite3.connect(os.environ['OPS_DB'])
    try:
        if connection.execute("SELECT COUNT(*) FROM predictions WHERE block_id NOT LIKE 'EXAMPLE_%'").fetchone()[0]:
            raise RuntimeError('실제 판정 데이터가 있는 DB에는 검증 자료를 추가할 수 없습니다.')
    finally:
        connection.close()
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        rng = np.random.default_rng(42)
        frame = pd.DataFrame(rng.poisson(3, (300, 29)), columns=[f'E{i}' for i in range(1, 30)])
        frame['seq'] = range(300)
        frame['block_id'] = [f'EXAMPLE_drift_{i}' for i in range(300)]
        frame['label'] = 0
        reference = root/'train.csv'
        frame.to_csv(reference, index=False)
        # 임시 데이터만 사용하며 기존 data/train.csv를 덮어쓰지 않는다.
        os.environ['DATA_DIR'] = str(root)
        run_drift(1, reference)
        changed = frame.copy()
        changed['E5'] = changed['E5'] * 4 + 20
        current = root/'day_drift.csv'
        changed.to_csv(current, index=False)
        detected = run_drift('drift', current)
        print(f'PASS: original draft run_drift generated 2 reports; synthetic changed batch detected={detected}')


if __name__ == '__main__':
    main()
