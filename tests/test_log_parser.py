"""① 로그 파서 시험 (기획안 v2 「로그 한 줄 처리」). 원본 데이터 없이 1초 안에 끝난다.

    python -m unittest tests.test_log_parser -v
"""
from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

# training 은 setUpModule 에서 불러온다. 모듈을 읽는 시점에 training.config 를 먼저 불러 버리면
# test_part1_contract 가 DATA_DIR·MLFLOW_TRACKING_URI 를 임시 폴더로 바꾸지 못해 실제 data/·mlflow.db 를 덮어쓴다.
C = LogParser = parse_train_logs = template_dict_version = ts_seconds = validate_parse = None


def setUpModule():
    global C, LogParser, parse_train_logs, template_dict_version, ts_seconds, validate_parse
    from training import config as C
    from training.log_parser import LogParser, parse_train_logs, template_dict_version, ts_seconds, validate_parse

# Loghub HDFS_v1 HDFS.log_templates.csv 와 같은 29개 (시험이 원본 파일에 기대지 않도록 여기 둔다)
TEMPLATES = """EventId,EventTemplate
E1,[*]Adding an already existing block[*]
E2,[*]Verification succeeded for[*]
E3,[*]Served block[*]to[*]
E4,[*]Got exception while serving[*]to[*]
E5,[*]Receiving block[*]src:[*]dest:[*]
E6,[*]Received block[*]src:[*]dest:[*]of size[*]
E7,[*]writeBlock[*]received exception[*]
E8,[*]PacketResponder[*]for block[*]Interrupted[*]
E9,[*]Received block[*]of size[*]from[*]
E10,[*]PacketResponder[*]Exception[*]
E11,[*]PacketResponder[*]for block[*]terminating[*]
E12,[*]:Exception writing block[*]to mirror[*]
E13,[*]Receiving empty packet for block[*]
E14,[*]Exception in receiveBlock for block[*]
E15,[*]Changing block file offset of block[*]from[*]to[*]meta file offset to[*]
E16,[*]:Transmitted block[*]to[*]
E17,[*]:Failed to transfer[*]to[*]got[*]
E18,[*]Starting thread to transfer block[*]to[*]
E19,[*]Reopen Block[*]
E20,[*]Unexpected error trying to delete block[*]BlockInfo not found in volumeMap[*]
E21,[*]Deleting block[*]file[*]
E22,[*]BLOCK* NameSystem[*]allocateBlock:[*]
E23,[*]BLOCK* NameSystem[*]delete:[*]is added to invalidSet of[*]
E24,[*]BLOCK* Removing block[*]from neededReplications as it does not belong to any file[*]
E25,[*]BLOCK* ask[*]to replicate[*]to[*]
E26,[*]BLOCK* NameSystem[*]addStoredBlock: blockMap updated:[*]is added to[*]size[*]
E27,[*]BLOCK* NameSystem[*]addStoredBlock: Redundant addStoredBlock request received for[*]on[*]size[*]
E28,[*]BLOCK* NameSystem[*]addStoredBlock: addStoredBlock request received for[*]on[*]size[*]But it does not belong to any file[*]
E29,[*]PendingReplicationMonitor timed out block[*]
"""

# 원본 HDFS.log 에서 가져온 실제 줄 (이벤트별 하나)
SAMPLES = {
    "E2": "081109 203552 13 INFO dfs.DataBlockScanner: Verification succeeded for blk_-9073992586687739851",
    "E3": "081109 203523 148 INFO dfs.DataNode$DataXceiver: 10.250.11.100:50010 Served block blk_-3544583377289625738 to /10.250.19.102",
    "E5": "081109 203518 143 INFO dfs.DataNode$DataXceiver: Receiving block blk_-1608999687919862906 src: /10.250.19.102:54106 dest: /10.250.19.102:50010",
    "E7": "081109 203633 147 INFO dfs.DataNode$DataXceiver: writeBlock blk_-3102267849859399193 received exception java.net.SocketTimeoutException",
    "E9": "081109 203519 145 INFO dfs.DataNode$PacketResponder: Received block blk_-1608999687919862906 of size 91178 from /10.250.10.6",
    "E11": "081109 203519 145 INFO dfs.DataNode$PacketResponder: PacketResponder 1 for block blk_-1608999687919862906 terminating",
    "E13": "081109 204530 526 INFO dfs.DataNode$BlockReceiver: Receiving empty packet for block blk_-3842070622043972712",
    "E20": "081109 213815 19 WARN dfs.FSDataset: Unexpected error trying to delete block blk_-1067131609371010449. BlockInfo not found in volumeMap.",
    "E21": "081109 204524 19 INFO dfs.FSDataset: Deleting block blk_-8213344449220111733 file /mnt/hadoop/dfs/data/current/subdir39/blk_-8213344449220111733",
    "E22": "081109 203518 35 INFO dfs.FSNamesystem: BLOCK* NameSystem.allocateBlock: /mnt/hadoop/mapred/system/job_200811092030_0001/job.jar. blk_-1608999687919862906",
    "E23": "081109 213809 32 INFO dfs.FSNamesystem: BLOCK* NameSystem.delete: blk_-1608999687919862906 is added to invalidSet of 10.250.10.6:50010",
    "E26": "081109 203519 29 INFO dfs.FSNamesystem: BLOCK* NameSystem.addStoredBlock: blockMap updated: 10.250.10.6:50010 is added to blk_-1608999687919862906 size 91178",
    "E27": "081109 204917 35 WARN dfs.FSNamesystem: BLOCK* NameSystem.addStoredBlock: Redundant addStoredBlock request received for blk_3888635850409849568 on 10.251.107.227:50010 size 67108864",
    "E28": "081109 213823 29 INFO dfs.FSNamesystem: BLOCK* NameSystem.addStoredBlock: addStoredBlock request received for blk_5398314277015661293 on 10.251.199.86:50010 size 67108864 But it does not belong to any file.",
}


class LogParserTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="log_parser_test_"))
        cls.template_file = cls.tmp / "HDFS.log_templates.csv"
        cls.template_file.write_text(TEMPLATES, encoding="utf-8")
        cls.parser = LogParser.load(cls.template_file)

    def test_real_lines_map_to_their_event(self):
        for event_id, line in SAMPLES.items():
            with self.subTest(event_id=event_id):
                p = self.parser.parse_line(line + "\n", check_ambiguous=True)
                self.assertEqual(p.event_id, event_id)
                self.assertEqual(p.n_matches, 1, "두 템플릿에 동시에 맞으면 안 된다")
                self.assertEqual(p.n_blocks, 1)

    def test_header_fields(self):
        p = self.parser.parse_line(SAMPLES["E5"])
        self.assertEqual(p.block_id, "blk_-1608999687919862906")
        self.assertEqual((p.level, p.component), ("INFO", "dfs.DataNode$DataXceiver"))
        self.assertEqual(p.ts, int(datetime(2008, 11, 9, 20, 35, 18, tzinfo=timezone.utc).timestamp()))

    def test_ts_seconds(self):
        self.assertEqual(ts_seconds("081110", "000000") - ts_seconds("081109", "235959"), 1)

    def test_unknown_and_partial_lines_are_e_unk(self):
        # src/dest 가 없는 "Receiving block" 은 E5 의 일부만 맞으므로 E_UNK (본문 전체가 맞아야 한다)
        partial = "081109 203518 143 INFO dfs.DataNode$DataXceiver: Receiving block blk_1"
        self.assertEqual(self.parser.parse_line(partial).event_id, C.UNKNOWN_EVENT)
        odd = "081109 203518 143 INFO dfs.Foo: something new happened to blk_42"
        p = self.parser.parse_line(odd)
        self.assertEqual((p.event_id, p.block_id, p.n_matches), (C.UNKNOWN_EVENT, "blk_42", 0))

    def test_line_without_block(self):
        p = self.parser.parse_line("081109 203518 143 INFO dfs.DataNode: Verification succeeded for nothing")
        self.assertIsNone(p.block_id)
        self.assertEqual(p.n_blocks, 0)

    def test_broken_header_keeps_event(self):
        p = self.parser.parse_line("garbage Verification succeeded for blk_7")
        self.assertIsNone(p.ts)
        self.assertEqual((p.event_id, p.block_id), ("E2", "blk_7"))

    def test_two_block_ids_are_counted(self):
        p = self.parser.parse_line("081109 203518 1 INFO x: Verification succeeded for blk_1 blk_2 blk_1")
        self.assertEqual((p.block_id, p.n_blocks), ("blk_1", 2))

    def test_version_follows_file_not_line_endings(self):
        crlf = TEMPLATES.replace("\n", "\r\n").encode()
        self.assertEqual(template_dict_version(crlf), template_dict_version(TEMPLATES.encode()))
        self.assertEqual(self.parser.version, template_dict_version(TEMPLATES.encode()))
        changed = TEMPLATES.replace("Reopen Block", "Reopen block").encode()
        self.assertNotEqual(template_dict_version(changed), self.parser.version)

    def test_regex_json(self):
        data = json.loads(self.parser.regex_json())
        self.assertEqual(len(data["patterns"]), 29)
        self.assertEqual((data["name"], data["version"], data["unknown"]),
                         (C.TEMPLATE_DICT_NAME, self.parser.version, C.UNKNOWN_EVENT))


class ParseAndValidateTests(unittest.TestCase):
    """parse_train_logs → validate_parse: train 블록 줄만 골라, traces 순서와 맞는지 본다."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="log_parser_val_"))
        tf = self.tmp / "templates.csv"
        tf.write_text(TEMPLATES, encoding="utf-8")
        self.parser = LogParser.load(tf)
        b = "blk_-1608999687919862906"
        lines = [SAMPLES["E5"], SAMPLES["E22"], SAMPLES["E7"],          # E7 줄은 다른 블록(test 쪽)
                 SAMPLES["E9"], SAMPLES["E11"], SAMPLES["E26"], SAMPLES["E23"]]
        self.log = self.tmp / "HDFS.log"
        self.log.write_text("\n".join(lines) + "\n", encoding="utf-8")
        self.block = b
        self.traces = self.tmp / "traces.csv"

    def _write_traces(self, seq: str):
        self.traces.write_text(f'BlockId,Label,Type,Features,TimeInterval,Latency\n{self.block},Success,,"[{seq}]","[]",0\n',
                               encoding="utf-8")

    def test_selects_by_block_id_and_passes(self):
        self._write_traces("E5,E22,E9,E11,E26,E23")
        events, stats = parse_train_logs(self.log, [self.block], self.parser)
        self.assertEqual(events["line_no"].tolist(), [1, 2, 4, 5, 6, 7])   # 3번째 줄(다른 블록)은 빠진다
        self.assertEqual(list(events.columns), ["line_no", "ts", "block_id", "event_id", "level", "component"])
        result = validate_parse(events, stats, self.traces)
        self.assertTrue(result["passed"], result)

    def test_order_mismatch_fails(self):
        self._write_traces("E22,E5,E9,E11,E26,E23")
        events, stats = parse_train_logs(self.log, [self.block], self.parser)
        result = validate_parse(events, stats, self.traces)
        self.assertFalse(result["passed"])
        self.assertFalse(result["checks"]["order_match_100"])
        self.assertEqual(result["order"]["mismatched"], 1)

    def test_unknown_line_fails(self):
        self._write_traces("E5,E22,E9,E11,E26,E23,E_UNK")
        with open(self.log, "a", encoding="utf-8") as f:
            f.write(f"081109 213900 1 INFO dfs.Foo: brand new message {self.block}\n")
        events, stats = parse_train_logs(self.log, [self.block], self.parser)
        result = validate_parse(events, stats, self.traces)
        self.assertEqual(stats["unknown"], 1)
        self.assertFalse(result["checks"]["unknown_zero"])
        self.assertFalse(result["passed"])

    def test_missing_block_fails(self):
        self.traces.write_text('BlockId,Label,Type,Features,TimeInterval,Latency\n'
                               f'{self.block},Success,,"[E5,E22,E9,E11,E26,E23]","[]",0\n'
                               'blk_999,Success,,"[E5]","[]",0\n', encoding="utf-8")
        events, stats = parse_train_logs(self.log, [self.block, "blk_999"], self.parser)
        result = validate_parse(events, stats, self.traces)
        self.assertFalse(result["checks"]["all_blocks_found"])
        self.assertEqual(result["order"]["examples_missing"], ["blk_999"])


if __name__ == "__main__":
    unittest.main()
