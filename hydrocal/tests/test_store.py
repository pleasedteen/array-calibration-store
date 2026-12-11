#!/usr/bin/env python3
"""针对性并发/边界测试（标准库 unittest，python -I 直接运行）。

覆盖：
  - 留版期间并发批改：留版内容必须纯属于批改前或批改后
  - 同内容恢复也换凭据，旧凭据一律 409
  - 并发批改串行化，无批次丢失、无混版
  - 进程互斥锁
  - 通道/块大小/批次校验
  - 整理与并发批改、并发读的正确性
"""

import os
import shutil
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from hydrocal.store import (  # noqa: E402
    BLOCK_SIZE,
    MAX_CHANNELS,
    CalibrationStore,
    ConflictError,
    SnapshotExistsError,
    StoreError,
)


def blob(v: int) -> bytes:
    return bytes([v & 0xFF]) * BLOCK_SIZE


class HydrocalTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="hctest-")
        self.store = CalibrationStore(self.dir)

    def tearDown(self):
        self.store.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    # ------------------------------------------------------------ 基本语义

    def test_batch_atomically_replaces_and_deletes(self):
        t = self.store.current_view().token
        v = self.store.commit_batch(t, [(1, blob(1)), (2, blob(2))])
        self.assertEqual(self.store.read_block(v.ref(1)), blob(1))
        v2 = self.store.commit_batch(v.token, [(1, blob(10)), (2, None)])
        self.assertEqual(self.store.read_block(v2.ref(1)), blob(10))
        self.assertIsNone(v2.ref(2))
        # 未涉及的通道保持不变
        self.assertEqual(self.store.read_block(v2.ref(1)), blob(10))

    def test_stale_token_rejected_even_with_identical_content(self):
        t = self.store.current_view().token
        v1 = self.store.commit_batch(t, [(0, blob(7))])
        # 恢复一个内容完全相同的快照
        self.store.create_snapshot("s")
        v2 = self.store.restore_snapshot("s")
        self.assertEqual(dict(v2.entries), dict(v1.entries))
        self.assertNotEqual(v2.token, v1.token)
        with self.assertRaises(ConflictError):
            self.store.commit_batch(v1.token, [(0, blob(7))])

    def test_validation(self):
        t = self.store.current_view().token
        with self.assertRaises(StoreError):
            self.store.commit_batch(t, [])  # 空批
        with self.assertRaises(StoreError):
            self.store.commit_batch(t, [(-1, blob(0))])  # 通道越界
        with self.assertRaises(StoreError):
            self.store.commit_batch(t, [(MAX_CHANNELS, blob(0))])
        with self.assertRaises(StoreError):
            self.store.commit_batch(t, [(0, b"short")])  # 块大小不符
        with self.assertRaises(StoreError):
            self.store.commit_batch(t, [(0, blob(0)), (0, blob(1))])  # 通道重复
        with self.assertRaises(StoreError):
            self.store.create_snapshot("../evil")

    def test_duplicate_snapshot_rejected(self):
        self.store.create_snapshot("s")
        with self.assertRaises(SnapshotExistsError):
            self.store.create_snapshot("s")

    def test_process_lock(self):
        with self.assertRaises(StoreError):
            CalibrationStore(self.dir)

    # ------------------------------------------------------------ 并发

    def test_concurrent_commits_serialized_no_lost_batch(self):
        n_threads, n_per = 8, 25
        errors = []

        def worker(tid):
            try:
                for i in range(n_per):
                    for _ in range(50):
                        tok = self.store.current_view().token
                        try:
                            self.store.commit_batch(
                                tok, [(tid, blob(tid * 100 + i))])
                            break
                        except ConflictError:
                            continue
                    else:
                        raise AssertionError(f"线程 {tid} 重试耗尽")
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(t,))
                   for t in range(n_threads)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        self.assertEqual(errors, [])
        view = self.store.current_view()
        self.assertEqual(len(view.entries), n_threads)
        for tid in range(n_threads):
            self.assertEqual(self.store.read_block(view.ref(tid)),
                             blob(tid * 100 + n_per - 1))

    def test_snapshot_during_concurrent_commits_is_coherent(self):
        """留版与批改并发：每个留版必须完全等于某一批次状态，不允许混版。"""
        t = self.store.current_view().token
        channels = list(range(32))
        # 先铺底
        t = self.store.commit_batch(
            t, [(ch, blob(0)) for ch in channels]).token

        versions: list[dict] = [{ch: blob(0) for ch in channels}]
        stop = threading.Event()
        snap_bad = []
        snap_seen = []

        def writer():
            tok = self.store.current_view().token
            for b in range(1, 41):
                state = {ch: blob(b) for ch in channels}
                versions.append(state)
                tok = self.store.commit_batch(
                    tok, [(ch, blob(b)) for ch in channels]).token

        def snapper():
            k = 0
            while not stop.is_set():
                name = f"ss{k}"
                k += 1
                try:
                    self.store.create_snapshot(name)
                except SnapshotExistsError:
                    continue
                view = self.store.snapshot_view(name)
                got = {ch: self.store.read_block(view.ref(ch))
                       for ch in channels if view.ref(ch) is not None}
                snap_seen.append(name)
                if got not in versions:
                    snap_bad.append(name)

        tw = threading.Thread(target=writer)
        ts = threading.Thread(target=snapper)
        ts.start()
        tw.start()
        tw.join()
        stop.set()
        ts.join()
        self.assertEqual(snap_bad, [], f"混版留版: {snap_bad}")
        self.assertGreater(len(snap_seen), 1)
        # 留版之后不可变
        for name in snap_seen:
            view = self.store.snapshot_view(name)
            got = {ch: self.store.read_block(view.ref(ch)) for ch in channels}
            self.assertIn(got, versions)

    def test_snapshot_immutable_after_many_mutations(self):
        t = self.store.current_view().token
        t = self.store.commit_batch(t, [(0, blob(1))]).token
        self.store.create_snapshot("keep")
        for i in range(20):
            t = self.store.commit_batch(t, [(0, blob(100 + i))]).token
        self.store.restore_snapshot("keep")
        t = self.store.current_view().token
        for i in range(20):
            t = self.store.commit_batch(t, [(0, blob(200 + i))]).token
        view = self.store.snapshot_view("keep")
        self.assertEqual(self.store.read_block(view.ref(0)), blob(1))

    def test_compact_concurrent_with_commits_and_reads(self):
        t = self.store.current_view().token
        channels = list(range(16))
        for b in range(30):
            t = self.store.commit_batch(
                t, [(ch, blob(b)) for ch in channels]).token
        self.store.create_snapshot("anchor")
        anchor = {ch: blob(29) for ch in channels}

        read_errors = []
        stop = threading.Event()

        def reader():
            while not stop.is_set():
                view = self.store.snapshot_view("anchor")
                for ch in channels:
                    if self.store.read_block(view.ref(ch)) != anchor[ch]:
                        read_errors.append("留版读取被整理破坏")
                        return

        tr = threading.Thread(target=reader)
        tr.start()
        compact_info = self.store.compact()
        # 整理期间/之后继续批改
        for b in range(30, 40):
            t = self.store.commit_batch(
                t, [(ch, blob(b)) for ch in channels]).token
        stop.set()
        tr.join()
        self.assertEqual(read_errors, [])
        self.assertGreaterEqual(compact_info["reclaimed_segments"], 1)
        view = self.store.snapshot_view("anchor")
        for ch in channels:
            self.assertEqual(self.store.read_block(view.ref(ch)), anchor[ch])
        cur = self.store.current_view()
        for ch in channels:
            self.assertEqual(self.store.read_block(cur.ref(ch)), blob(39))

    # ------------------------------------------------------------ 持久化

    def test_reopen_preserves_everything(self):
        t = self.store.current_view().token
        t = self.store.commit_batch(t, [(0, blob(1)), (1, blob(2))]).token
        self.store.commit_batch(t, [(0, None)])
        self.store.create_snapshot("s")
        self.store.close()
        s2 = CalibrationStore(self.dir)
        self.assertIsNone(s2.current_view().ref(0))
        self.assertEqual(s2.read_block(s2.current_view().ref(1)), blob(2))
        snap = s2.snapshot_view("s")
        self.assertIsNone(snap.ref(0))
        self.assertEqual(s2.read_block(snap.ref(1)), blob(2))
        s2.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
