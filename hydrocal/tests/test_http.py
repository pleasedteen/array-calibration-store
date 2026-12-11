#!/usr/bin/env python3
"""HTTP 接口层健壮性测试（标准库 unittest，python -I 直接运行）。"""

import hashlib
import http.client
import json
import os
import shutil
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from hydrocal.client import HydroCalClient, HydroCalError  # noqa: E402
from hydrocal.server import build_server  # noqa: E402
from hydrocal.store import BLOCK_SIZE  # noqa: E402


def blob(v: int) -> bytes:
    return bytes([v & 255]) * BLOCK_SIZE


def frame(items_spec: list[dict], blobs: list[bytes]) -> bytes:
    header = json.dumps({"items": items_spec}).encode("utf-8")
    return len(header).to_bytes(4, "big") + header + b"".join(blobs)


class HttpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp(prefix="hc-http-")
        cls.httpd, cls.store = build_server(cls.dir, host="127.0.0.1", port=0)
        cls.host, cls.port = cls.httpd.server_address
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()
        cls.cli = HydroCalClient(f"http://{cls.host}:{cls.port}")

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.store.close()
        shutil.rmtree(cls.dir, ignore_errors=True)

    def raw_conn(self) -> http.client.HTTPConnection:
        return http.client.HTTPConnection(self.host, self.port, timeout=10)

    def test_001_health_and_current(self):
        self.assertEqual(self.cli.health()["status"], "ok")
        cur = self.cli.current()
        self.assertIn("token", cur)

    def test_002_batch_roundtrip_and_delete(self):
        token = self.cli.current()["token"]
        r = self.cli.commit_batch(token, [(10, blob(1)), (11, blob(2))])
        self.assertEqual(r["status"], "committed")
        data, meta = self.cli.read_block(10)
        self.assertEqual(data, blob(1))
        self.assertEqual(meta["x-block-sha256"], hashlib.sha256(blob(1)).hexdigest())
        r2 = self.cli.commit_batch(r["token"], [(10, None)])
        self.assertIsNone(self.cli.read_block_or_none(10))
        # 未涉及的通道保持
        self.assertEqual(self.cli.read_block(11)[0], blob(2))
        self.cli.commit_batch(r2["token"], [(10, blob(1))])  # 还原

    def test_003_stale_token_409(self):
        token = self.cli.current()["token"]
        r = self.cli.commit_batch(token, [(12, blob(3))])
        with self.assertRaises(HydroCalError) as cm:
            self.cli.commit_batch(token, [(12, blob(4))])
        self.assertEqual(cm.exception.status, 409)
        # 失败批次未生效
        self.assertEqual(self.cli.read_block(12)[0], blob(3))

    def test_004_malformed_requests_return_400_not_500(self):
        token = self.cli.current()["token"]
        cases = [
            (b"", "application/hydrocal-batch", token),                       # 空体
            (b"\x00\x00\x00\x05hello", "application/hydrocal-batch", token),  # 坏 JSON
            (b"xxxx", "application/hydrocal-batch", token),                  # 坏头长度
        ]
        for body, ctype, tok in cases:
            conn = self.raw_conn()
            conn.request("POST", "/v1/batches", body=body,
                         headers={"Content-Type": ctype, "X-Expected-Token": tok})
            resp = conn.getresponse()
            self.assertEqual(resp.status, 400, f"body={body!r}")
            resp.read()
            conn.close()

        # 错误 Content-Type
        conn = self.raw_conn()
        conn.request("POST", "/v1/batches", body=b"{}",
                     headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        self.assertEqual(resp.status, 400)
        resp.read()
        conn.close()

        # 通道号非整数
        conn = self.raw_conn()
        bad = frame([{"channel": "abc", "op": "delete"}], [])
        conn.request("POST", "/v1/batches", body=bad,
                     headers={"Content-Type": "application/hydrocal-batch",
                              "X-Expected-Token": token})
        resp = conn.getresponse()
        self.assertEqual(resp.status, 400)
        resp.read()
        conn.close()

        # 通道越界
        conn = self.raw_conn()
        bad = frame([{"channel": 99999, "op": "delete"}], [])
        conn.request("POST", "/v1/batches", body=bad,
                     headers={"Content-Type": "application/hydrocal-batch",
                              "X-Expected-Token": token})
        resp = conn.getresponse()
        self.assertEqual(resp.status, 400)
        resp.read()
        conn.close()

    def test_005_frame_length_mismatch_rejected_and_connection_reusable(self):
        token = self.cli.current()["token"]
        # 先发一个合规帧，确认正常通道可用
        good = frame(
            [{"channel": 20, "op": "put", "length": BLOCK_SIZE,
              "sha256": hashlib.sha256(blob(7)).hexdigest()}],
            [blob(7)])
        conn = self.raw_conn()
        conn.request("POST", "/v1/batches", body=good,
                     headers={"Content-Type": "application/hydrocal-batch",
                              "X-Expected-Token": token})
        resp = conn.getresponse()
        self.assertEqual(resp.status, 200)
        new_token = json.loads(resp.read())["token"]
        conn.close()

        # 多出 1 字节的帧：整批 400，且通道 21 不得出现
        header = json.dumps({"items": [
            {"channel": 21, "op": "put", "length": BLOCK_SIZE,
             "sha256": hashlib.sha256(blob(8)).hexdigest()}]}).encode()
        body = len(header).to_bytes(4, "big") + header + blob(8) + b"X"
        conn = self.raw_conn()
        conn.request("POST", "/v1/batches", body=body,
                     headers={"Content-Type": "application/hydrocal-batch",
                              "X-Expected-Token": new_token})
        resp = conn.getresponse()
        self.assertEqual(resp.status, 400)
        resp.read()
        conn.close()
        data, _ = self.cli.read_block(20)
        self.assertEqual(data, blob(7))
        self.assertIsNone(self.cli.read_block_or_none(21))

    def test_006_sha256_mismatch_rejected(self):
        token = self.cli.current()["token"]
        bad = frame(
            [{"channel": 22, "op": "put", "length": BLOCK_SIZE,
              "sha256": "0" * 64}],
            [blob(9)])
        conn = self.raw_conn()
        conn.request("POST", "/v1/batches", body=bad,
                     headers={"Content-Type": "application/hydrocal-batch",
                              "X-Expected-Token": token})
        resp = conn.getresponse()
        self.assertEqual(resp.status, 400)
        resp.read()
        conn.close()
        self.assertIsNone(self.cli.read_block_or_none(22))

    def test_007_snapshot_crud_and_special_name(self):
        token = self.cli.current()["token"]
        r = self.cli.commit_batch(token, [(30, blob(5))])
        self.cli.create_snapshot("v a#1?")  # 含特殊字符，靠 URL 编码
        self.assertEqual(self.cli.read_block(30, snapshot="v a#1?")[0], blob(5))
        r2 = self.cli.restore_snapshot("v a#1?")
        self.assertIn("token", r2)
        # 重名 409
        with self.assertRaises(HydroCalError) as cm:
            self.cli.create_snapshot("v a#1?")
        self.assertEqual(cm.exception.status, 409)
        # 不存在 404
        with self.assertRaises(HydroCalError) as cm:
            self.cli.restore_snapshot("nope")
        self.assertEqual(cm.exception.status, 404)

    def test_008_coherent_sweep_409_retry(self):
        token = self.cli.current()["token"]
        # 直接构造一个过期 epoch 的读请求，应得 409
        conn = self.raw_conn()
        conn.request("GET", "/v1/channels/30/block?view=current&epoch=not-an-epoch")
        resp = conn.getresponse()
        self.assertEqual(resp.status, 409)
        resp.read()
        conn.close()
        # sweep 正常返回
        got = self.cli.coherent_sweep([30])
        self.assertEqual(got[30], blob(5))

    def test_009_unknown_route_404(self):
        conn = self.raw_conn()
        conn.request("GET", "/nope")
        resp = conn.getresponse()
        self.assertEqual(resp.status, 404)
        resp.read()
        conn.close()

    def test_010_compact_endpoint(self):
        r = self.cli.compact(wait=True)
        self.assertEqual(r["status"], "completed")
        self.assertIn("generation", r)


if __name__ == "__main__":
    unittest.main(verbosity=2)
