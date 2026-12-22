"""Bounded CSV/JSON ingestion and a persistent registry separate from ops.db."""
import csv
import hashlib
import io
import json
import math
import os
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from dashboard.catalog import KINDS

MAX_BYTES = int(os.getenv('DASHBOARD_MAX_UPLOAD_MB', '20')) * 1024 * 1024
MAX_ROWS = int(os.getenv('DASHBOARD_MAX_ROWS', '100000'))
NUMERIC = {'anomaly_prob', 'drift_share', 'f1', 'precision', 'recall', 'pr_auc', 'pred_rate', 'true_rate', 'alerts_per_1k',
           'threshold', 'block_f1', 'block_recall', 'block_precision', 'prob',
           'false_alerts_per_1k_normal', 'detect_delay_logs_p50', 'detect_delay_sec_p50', 'alerts_per_day', 'cost',
           'blocks', 'detected_blocks', 'delay_logs_p50', 'delay_sec_p50', 'by_rule', 'by_model', 'by_silence', 'decision_n_events'}
# 숫자 항목의 상한. 표에 없는 항목은 0~1, None 은 0 이상이면 된다(개수·초·비용).
UPPER = {'alerts_per_1k': 1000, 'false_alerts_per_1k_normal': 1000,
         **{key: None for key in ('detect_delay_logs_p50', 'detect_delay_sec_p50', 'alerts_per_day', 'cost', 'blocks', 'detected_blocks',
                                  'delay_logs_p50', 'delay_sec_p50', 'by_rule', 'by_model', 'by_silence',
                                  'decision_n_events')}}
BOOLEAN = {'is_anomaly', 'label', 'detected', 'within_budget'}


def parse_table(raw, suffix, encoding='utf-8-sig', delimiter=','):
    if not raw or len(raw) > MAX_BYTES:
        raise ValueError(f'빈 파일이거나 업로드 상한({MAX_BYTES // 1024 // 1024}MB)을 넘었습니다.')
    try:
        text = raw.decode(encoding)
        if suffix.lower() == '.csv':
            reader = csv.reader(io.StringIO(text, newline=''), delimiter=delimiter)
            header = next(reader, [])
            if not header or any(not h.strip() for h in header) or len(set(header)) != len(header):
                raise ValueError('CSV 열 이름은 비어 있지 않고 서로 달라야 합니다.')
            records = []
            for cells in reader:
                if not cells:
                    continue
                if len(cells) != len(header):
                    raise ValueError('CSV 행의 열 개수가 헤더와 다릅니다.')
                records.append(dict(zip(header, cells)))
                if len(records) > MAX_ROWS:
                    raise ValueError(f'행 수 상한({MAX_ROWS:,})을 넘었습니다.')
        elif suffix.lower() == '.json':
            records = json.loads(text, parse_constant=lambda value: (_ for _ in ()).throw(ValueError('유효하지 않은 JSON 숫자')))
            if not isinstance(records, list) or not records or not all(isinstance(r, dict) for r in records):
                raise ValueError('JSON은 행 객체를 담은 배열이어야 합니다.')
            if len(records) > MAX_ROWS:
                raise ValueError(f'행 수 상한({MAX_ROWS:,})을 넘었습니다.')
            header = list(dict.fromkeys(key for row in records for key in row))
            if not header or any(not isinstance(k, str) or not k.strip() for k in header):
                raise ValueError('JSON 열 이름이 비어 있습니다.')
            if any(isinstance(value, (dict, list)) for row in records for value in row.values()):
                raise ValueError('중첩 JSON은 지원하지 않습니다. 행과 열 형태로 변환해 주세요.')
        else:
            raise ValueError('CSV와 JSON만 지원합니다.')
    except (UnicodeError, json.JSONDecodeError, csv.Error) as error:
        raise ValueError('파일 형식·문자 인코딩·구분자를 확인해 주세요.') from error
    if not records:
        raise ValueError('데이터 행이 없습니다.')
    return header, records


def validate_mapping(kind, columns, mapping, bool_values):
    if kind not in KINDS:
        raise ValueError('지원하지 않는 데이터 종류입니다.')
    required, optional = KINDS[kind][2:]
    if any(not mapping.get(field) for field in required):
        raise ValueError('필수 항목을 모두 연결해 주세요.')
    selected = [column for column in mapping.values() if column]
    if len(selected) != len(set(selected)):
        raise ValueError('같은 열을 여러 의미에 중복 연결할 수 없습니다.')
    if any(field not in required + optional or column not in columns for field, column in mapping.items()):
        raise ValueError('연결한 열이나 항목이 올바르지 않습니다.')
    for field in set(mapping) & BOOLEAN:
        values = bool_values.get(field, {})
        if not str(values.get('true', '')).strip() or not str(values.get('false', '')).strip():
            raise ValueError('판정·정답의 참/거짓 값은 둘 다 지정해야 합니다.')
        if str(values['true']).strip().casefold() == str(values['false']).strip().casefold():
            raise ValueError('참과 거짓에 같은 값을 사용할 수 없습니다.')


def normalize(records, mapping, bool_values):
    result = []
    for number, row in enumerate(records, 1):
        converted = {}
        for field, column in mapping.items():
            value = row.get(column)
            if value is None or str(value).strip() == '':
                converted[field] = None
                continue
            if field in NUMERIC:
                try:
                    value = float(value)
                except (ValueError, TypeError) as error:
                    raise ValueError(f'{number}행 {column}: 숫자가 필요합니다.') from error
                upper = UPPER.get(field, 1)
                if not math.isfinite(value) or value < 0 or (upper is not None and value > upper):
                    raise ValueError(f'{number}행 {column}: ' + (f'0~{upper} 사이의 값이 필요합니다.' if upper is not None
                                                                 else '0 이상의 값이 필요합니다.'))
            elif field in BOOLEAN:
                token = str(value).strip().casefold()
                pair = bool_values[field]
                if token == str(pair['true']).strip().casefold():
                    value = True
                elif token == str(pair['false']).strip().casefold():
                    value = False
                else:
                    raise ValueError(f'{number}행 {column}: 설정한 참/거짓 값과 다릅니다.')
            converted[field] = value
        result.append(converted)
    return result


class Registry:
    def __init__(self, directory):
        self.directory = Path(directory).resolve()
        self.directory.mkdir(parents=True, exist_ok=True)
        self.uploads = self.directory / 'uploads'
        self.uploads.mkdir(exist_ok=True)
        self.db = self.directory / 'catalog.sqlite3'
        with self.connect() as connection:
            connection.execute('PRAGMA journal_mode=WAL')
            connection.execute('''CREATE TABLE IF NOT EXISTS datasets (
                id TEXT PRIMARY KEY, part TEXT NOT NULL, kind TEXT NOT NULL,
                name TEXT NOT NULL, original_name TEXT NOT NULL, uploaded_at TEXT NOT NULL,
                sha256 TEXT NOT NULL, row_count INTEGER NOT NULL,
                mapping TEXT NOT NULL, bool_values TEXT NOT NULL, columns TEXT NOT NULL,
                encoding TEXT NOT NULL, delimiter TEXT NOT NULL, suffix TEXT NOT NULL,
                note TEXT NOT NULL, file_key TEXT NOT NULL UNIQUE)''')

    @contextmanager
    def connect(self):
        connection = sqlite3.connect(self.db, timeout=30)
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def list(self, part):
        with self.connect() as connection:
            connection.row_factory = sqlite3.Row
            return [dict(row) for row in connection.execute(
                'SELECT * FROM datasets WHERE part=? ORDER BY uploaded_at DESC, id DESC', (part,))]

    def save(self, *, part, kind, name, filename, raw, mapping, bool_values,
             encoding='utf-8-sig', delimiter=',', note=''):
        if kind not in KINDS or KINDS[kind][1] != part:
            raise ValueError('데이터 종류와 담당 파트가 일치하지 않습니다.')
        if not name.strip():
            raise ValueError('데이터 이름을 입력해 주세요.')
        suffix = Path(filename).suffix.lower()
        columns, records = parse_table(raw, suffix, encoding, delimiter)
        validate_mapping(kind, columns, mapping, bool_values)
        converted = normalize(records, mapping, bool_values)
        required = KINDS[kind][2]
        if any(any(row.get(field) is None for field in required) for row in converted):
            raise ValueError('필수 항목에 비어 있는 값이 있습니다.')
        identifier = uuid.uuid4().hex
        # Never use the user-supplied filename as a server path.
        key = identifier + suffix
        destination = self.uploads / key
        with destination.open('xb') as stream:
            stream.write(raw)
        values = (identifier, part, kind, name.strip(), filename.replace('\\', '/').split('/')[-1],
                  datetime.now(timezone.utc).isoformat(), hashlib.sha256(raw).hexdigest(), len(records),
                  json.dumps(mapping, ensure_ascii=False), json.dumps(bool_values, ensure_ascii=False),
                  json.dumps(columns, ensure_ascii=False), encoding, delimiter, suffix, note.strip(), key)
        try:
            with self.connect() as connection:
                placeholders = ','.join('?' for _ in values)
                connection.execute(f'INSERT INTO datasets VALUES ({placeholders})', values)
        except Exception:
            destination.unlink(missing_ok=True)
            raise
        return identifier

    def load(self, identifier):
        with self.connect() as connection:
            connection.row_factory = sqlite3.Row
            row = connection.execute('SELECT * FROM datasets WHERE id=?', (identifier,)).fetchone()
        if row is None:
            raise ValueError('등록 데이터를 찾을 수 없습니다.')
        metadata = dict(row)
        if 'day' in json.loads(metadata['mapping']):   # 일차는 배치와 다른 값이라 바꿔 읽지 않는다
            raise ValueError('옛 일차(day) 기준으로 등록한 자료입니다. 배치 기준 파일로 다시 등록해 주세요. '
                             '원본 파일은 그대로 보관되어 있습니다.')
        raw = (self.uploads / metadata['file_key']).read_bytes()
        _, records = parse_table(raw, metadata['suffix'], metadata['encoding'], metadata['delimiter'])
        return metadata, normalize(records, json.loads(metadata['mapping']), json.loads(metadata['bool_values']))
