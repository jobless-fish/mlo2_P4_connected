"""범위를 표시할 수 있는 그래프용 변환. 미확인 값을 정상·0으로 채우지 않는다."""
import re
from pathlib import Path, PurePosixPath

import pandas as pd


def prediction_batches(rows):
    frame = pd.DataFrame(rows)
    if frame.empty:
        return pd.DataFrame()
    frame['batch'] = frame['batch'].map(lambda value: '배치 미지정' if pd.isna(value) else str(value))
    frame['known'] = frame['is_anomaly'].map(lambda value: value if type(value) is bool else None)
    grouped = frame.groupby('batch', sort=False)['known']
    return pd.DataFrame({'전체 행': frame.groupby('batch', sort=False).size(),
                         '판정 확인 행': grouped.count(),
                         '이상 건수': grouped.sum(min_count=1)})


def probability_histogram(rows):
    frame = pd.DataFrame(rows)
    if frame.empty:
        return pd.Series(dtype='int64')
    values = pd.to_numeric(frame['anomaly_prob'], errors='coerce')
    values = values[values.between(0, 1)]
    if values.empty:
        return pd.Series(dtype='int64')
    bins = pd.cut(values, bins=[i / 10 for i in range(11)], include_lowest=True)
    result = bins.value_counts(sort=False)
    result.index = [f'{i/10:.1f}~{(i+1)/10:.1f}' for i in range(10)]
    return result.rename('판정 건수')


def drift_history(rows, threshold):
    frame = pd.DataFrame(list(reversed(rows)))
    if frame.empty:
        return frame
    # 삽입 순서의 검사를 각각 남기고 같은 배치의 기록도 임의로 합치지 않는다.
    result = pd.DataFrame(index=pd.Index(range(1, len(frame) + 1), name='검사 순서'))
    for key, label in [('drift_share', '드리프트 열 비율'), ('recall', '재현율'),
                       ('pred_rate', '예측 이상률'), ('true_rate', '실제 이상률')]:
        values = pd.to_numeric(frame.get(key, pd.Series(dtype=float)), errors='coerce')
        result[label] = values.where(values.between(0, 1)).to_numpy() if len(values) else float('nan')
    result['현재 설정 기준값'] = threshold
    return result


def read_report(stored_path, directory, max_bytes=20 * 1024 * 1024):
    """공유 reports 아래 drift_<batch>.html만 읽고 외부 경로·상위 이동을 거부한다."""
    root = Path(directory).resolve()
    raw = str(stored_path).replace('\\', '/')
    parts = PurePosixPath(raw).parts
    if '..' in parts or not parts:
        raise ValueError('리포트 경로가 올바르지 않습니다.')
    name = parts[-1]
    if not re.fullmatch(r'drift_[A-Za-z0-9_-]+\.html', name):
        raise ValueError('드리프트 HTML 리포트만 열 수 있습니다.')
    # ④의 /opt/project/reports 또는 reports/ 경로를 대시보드 공유 경로에 대응한다.
    original = Path(stored_path).resolve()
    permitted = (len(parts) == 1 or original.is_relative_to(root)
                 or (len(parts) >= 2 and parts[-2] == 'reports'))
    if not permitted:
        raise ValueError('공유 reports 폴더의 리포트가 아닙니다.')
    path = (root / name).resolve()
    if not path.is_relative_to(root):
        raise ValueError('공유 폴더 밖의 리포트는 열 수 없습니다.')
    if path.stat().st_size > max_bytes:
        raise ValueError('리포트가 20MB 상한을 넘었습니다.')
    return path.read_text(encoding='utf-8-sig')
