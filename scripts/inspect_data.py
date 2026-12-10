"""Inspect the original ZIPs without extracting large raw logs (stdlib only)."""
import argparse
import csv
import hashlib
import io
import json
import zipfile
from collections import Counter
from pathlib import Path

EXPECTED = {
    'HDFS_v1.zip': '76a24b4d9a6164d543fb275f89773260',
    'BGL.zip': '4452953c470f2d95fcb32d5f6e733f7a',
}


def inspect(path):
    with path.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'md5').hexdigest()
    result = {'filename': path.name, 'zip_bytes': path.stat().st_size,
              'md5': digest, 'official_md5': EXPECTED[path.name],
              'official_md5_match': digest == EXPECTED[path.name]}
    with zipfile.ZipFile(path) as archive:
        result['members'] = [{'name': x.filename, 'bytes': x.file_size}
                             for x in archive.infolist()]
        result['readme'] = archive.read('README.md').decode('utf-8-sig')
        raw = 'HDFS.log' if path.name == 'HDFS_v1.zip' else 'BGL.log'
        labels, levels = Counter(), Counter()
        count, malformed, min_time, max_time = 0, 0, None, None
        short_layout_count, short_layout_samples = 0, []
        samples = []
        with archive.open(raw) as stream:
            for line in stream:
                count += 1
                if len(samples) < 3:
                    samples.append(line.decode('utf-8', errors='replace').rstrip())
                if raw == 'BGL.log':
                    fields = line.split(maxsplit=9)
                    if len(fields) < 10:
                        short_layout_count += 1
                        if len(short_layout_samples) < 3:
                            short_layout_samples.append(line.decode('utf-8', errors='replace').rstrip())
                    if len(fields) < 2:
                        malformed += 1
                        continue
                    labels[fields[0].decode('ascii', errors='replace')] += 1
                    try:
                        stamp = int(fields[1])
                    except ValueError:
                        malformed += 1
                        continue
                else:
                    fields = line.split(maxsplit=5)
                    if len(fields) < 6:
                        malformed += 1
                        continue
                    levels[fields[3].decode('ascii', errors='replace')] += 1
                    stamp = (fields[0] + b' ' + fields[1]).decode('ascii')
                min_time = stamp if min_time is None else min(min_time, stamp)
                max_time = stamp if max_time is None else max(max_time, stamp)
        result.update(raw_lines=count, short_or_bad_timestamp_lines=malformed,
                      time_min=min_time, time_max=max_time,
                      severity_counts=dict(levels), samples=samples,
                      raw_crc_verified_by_complete_read=True)
        if raw == 'BGL.log':
            result.pop('severity_counts')
            result['fewer_than_10_tokens_lines'] = short_layout_count
            result['short_layout_samples'] = short_layout_samples
            result['label_counts'] = dict(labels)
            result['non_alert_lines'] = labels['-']
            result['alert_lines'] = sum(labels.values()) - labels['-']
            result['alert_ratio'] = result['alert_lines'] / count
            assert sum(labels.values()) == count, 'Some BGL lines have no readable label'
        else:
            with archive.open('preprocessed/anomaly_label.csv') as stream:
                reader = csv.DictReader(io.TextIOWrapper(stream, encoding='utf-8-sig'))
                result['label_columns'] = reader.fieldnames
                block_ids = set()
                duplicates = 0
                for row in reader:
                    labels[row['Label']] += 1
                    duplicates += row['BlockId'] in block_ids
                    block_ids.add(row['BlockId'])
            result.update(label_counts=dict(labels), labeled_blocks=sum(labels.values()),
                          duplicate_label_block_ids=duplicates,
                          anomaly_block_ratio=labels['Anomaly'] / sum(labels.values()))
            result['preprocessed_headers'] = {}
            for name in ['Event_occurrence_matrix.csv', 'Event_traces.csv', 'HDFS.log_templates.csv']:
                with archive.open('preprocessed/' + name) as stream:
                    result['preprocessed_headers'][name] = stream.readline().decode('utf-8-sig').rstrip()
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--source-dir', type=Path, default=Path.home() / 'Downloads')
    parser.add_argument('--output', type=Path, default=Path('reports/data_inventory.json'))
    args = parser.parse_args()
    results = []
    for name in EXPECTED:
        result = inspect(args.source_dir / name)
        results.append(result)
        print(json.dumps({k: v for k, v in result.items() if k not in
                          ['members', 'readme', 'samples', 'preprocessed_headers']}, ensure_ascii=False), flush=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({'inspection_date': '2026-12-09', 'datasets': results},
                                     ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    if not all(x['official_md5_match'] for x in results):
        raise SystemExit('Official checksum mismatch')


if __name__ == '__main__':
    main()
