"""Display contracts; these describe datasets, not model execution commands."""
PARTS = {
    'model': '① 데이터·모델',
    'api': '② API·송신',
    'automation': '③ 자동화',
    'drift': '④ 드리프트',
}

# name, part, required fields, optional fields
KINDS = {
    'training_data': ('학습·분할 데이터', 'model', ['block_id'], ['batch', 'label']),
    'experiments': ('모델 실험 비교', 'model', ['model_name'], ['model_version', 'f1', 'precision', 'recall', 'pr_auc', 'alerts_per_1k']),
    'model_history': ('모델 승격·거부·롤백 이력', 'model', ['model_version', 'action'], ['ts', 'alias', 'reason', 'f1']),
    'predictions': ('블록 판정 결과', 'api', ['block_id', 'anomaly_prob', 'is_anomaly'], ['ts', 'batch', 'model_version']),
    'labels': ('지연 도착 정답', 'api', ['block_id', 'label'], ['batch', 'arrived_ts']),
    'alerts': ('알림 이력', 'automation', ['kind', 'message'], ['ts', 'sent_to']),
    'dag_runs': ('DAG 실행 상태', 'automation', ['dag_id', 'state'], ['run_id', 'ts', 'try_number', 'reason']),
    'drift': ('드리프트·성능 관측', 'drift', ['batch', 'drift_share'], ['ts', 'detected', 'recall', 'pred_rate', 'true_rate', 'report_path']),
}

FIELD_LABELS = {
    'block_id': '블록 ID', 'batch': '재생 배치', 'label': '정답',
    'model_name': '모델 이름', 'model_version': '모델 버전', 'f1': 'F1',
    'precision': '정밀도', 'recall': '재현율', 'pr_auc': 'PR-AUC',
    'alerts_per_1k': '1,000건당 이상 판정 수',
    'action': '변경 종류', 'ts': '기록 시각', 'alias': '모델 별칭',
    'reason': '사유', 'anomaly_prob': '이상 확률', 'is_anomaly': '이상 판정',
    'arrived_ts': '정답 도착 시각', 'kind': '알림 종류', 'message': '알림 내용',
    'sent_to': '전송 대상', 'dag_id': 'DAG 이름', 'state': '실행 상태',
    'run_id': '실행 ID', 'try_number': '시도 횟수', 'drift_share': '드리프트 열 비율',
    'detected': '드리프트 판정', 'pred_rate': '예측 이상 비율',
    'true_rate': '실제 이상 비율', 'report_path': '리포트 경로(표시 전용)',
}
