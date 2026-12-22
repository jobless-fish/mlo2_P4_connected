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
    # ① 로그 단위 평가 결과 (training.stream_compare → reports/part1/stream/)
    'stream_comparison': ('로그 단위 구성 비교 (comparison.csv)', 'model', ['config'],
                          ['model_type', 'threshold', 'block_f1', 'block_recall', 'block_precision',
                           'false_alerts_per_1k_normal', 'detect_delay_logs_p50', 'detect_delay_sec_p50',
                           'alerts_per_day', 'cost', 'within_budget']),
    'stream_thresholds': ('로그 단위 임계값별 비교 (thresholds.csv)', 'model', ['config', 'threshold'],
                          ['block_f1', 'block_recall', 'block_precision', 'false_alerts_per_1k_normal',
                           'detect_delay_logs_p50', 'cost']),
    'stream_types': ('이상 Type별 탐지 (types.csv)', 'model', ['type', 'blocks'],
                     ['detected_blocks', 'recall', 'delay_logs_p50', 'delay_sec_p50', 'by_rule', 'by_model', 'by_silence']),
    'stream_error_cases': ('오탐·미탐 사례 (error_cases.csv)', 'model', ['case_kind', 'block_id'],
                           ['group', 'type', 'decision', 'decision_n_events', 'prob', 'close_reason', 'cause', 'impact']),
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
    'config': '구성', 'model_type': '모델 종류', 'threshold': '임계값',
    'block_f1': '블록 F1', 'block_recall': '블록 재현율', 'block_precision': '블록 정밀도',
    'false_alerts_per_1k_normal': '정상 1,000개당 오경보', 'detect_delay_logs_p50': '탐지 지연 중앙값(로그 수)',
    'detect_delay_sec_p50': '탐지 지연 중앙값(초)', 'alerts_per_day': '하루 경보 수', 'cost': '비용(미탐×10+오탐)',
    'within_budget': '경보 예산 안', 'type': '이상 Type', 'blocks': '블록 수', 'detected_blocks': '탐지 블록 수',
    'delay_logs_p50': '지연 중앙값(로그 수)', 'delay_sec_p50': '지연 중앙값(초)',
    'by_rule': '규칙으로 탐지', 'by_model': '모델로 탐지', 'by_silence': '무로그로 탐지',
    'case_kind': '사례 종류(오탐·미탐)', 'group': '묶음', 'decision': '판정 근거',
    'decision_n_events': '판정 시점(n번째 로그)', 'prob': '이상 확률', 'close_reason': '종료 사유',
    'cause': '원인 추정', 'impact': '영향',
}

# 파일 열 이름이 화면 항목 이름과 다를 때 자동 연결에 쓰는 별칭 (① 결과 파일의 원래 열 이름)
FIELD_ALIASES = {'detected_blocks': ['detected'], 'case_kind': ['kind']}
