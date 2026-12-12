#!/usr/bin/env python3
"""HydroCal 标定库异地备份验收回放（题目专用、自带确定性数据）。

一条命令：

    python3 -I /workspace/hydrocal/backup_replay.py

它在同一进程编排两个完全同负载的隔离轮次：

  正常轮：最后一批 32 次批改收到回执后，源端走 HTTP shutdown / 正常重启；
  异常轮：最后一批收到回执后，源端被 SIGKILL，再就地冷启动。

每轮都严格按题目数字构造：
  - 全备：1024 个不可压缩的 8 KiB 块（逻辑 8 MiB）；
  - 全备后在同一组 8 个通道上批改 32 次；
  - 第 8 批后留 cal-v1，第 18 批后留 cal-v2；
  - 第 26 批后整版恢复 cal-v1；
  - 第 24 批和恢复后各整理一次，回收已无引用的历史 segment；
  - 备份程序在全备后退出，源端经历整理和重启后，才一次 catch-up；
  - 全部补档文件逻辑大小必须 <= 3 MiB；
  - 从空分析目录逐点恢复 33 个回执点（32 批改 + 1 恢复），
    并在恢复到整版恢复回执点后启动真实 HydroCal 服务、读全库/留版、
    再提交一批新调校。

脚本只使用标准库和本目录的 hydrocal 包；80 秒预算由 main 汇总强制。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
from functools import lru_cache
from pathlib import Path
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, SCRIPT_DIR)

from hydrocal.backup import (  # noqa: E402
    directory_logical_size,
    materialize_point,
)
from hydrocal.client import HydroCalClient  # noqa: E402
from hydrocal.store import BLOCK_SIZE, CalibrationStore  # noqa: E402

FULL_CHANNEL_COUNT = 1024
FULL_CHANNELS = list(range(FULL_CHANNEL_COUNT))
GROUP_CHANNELS = list(range(8))
GROUP_SET = set(GROUP_CHANNELS)

NBATCH = 32
SNAP1_AFTER = 8
SNAP2_AFTER = 18
COMPACT1_AFTER = 24
RESTORE_AFTER = 26
SNAP1_NAME = "cal-v1"
SNAP2_NAME = "cal-v2"

SUPPLEMENT_LIMIT = 3 * 1024 * 1024
WALL_LIMIT = 80.0
MiB = 1024 * 1024

# 只有采集端源服务启用独立回执 journal；分析机恢复目录不需要它。
SOURCE_JOURNAL_ENV = {"HYDROCAL_BACKUP_JOURNAL": "1"}


# --------------------------------------------------------------------- 数据

@lru_cache(maxsize=None)
def hard_block(tag: str, a: int = 0, b: int = 0) -> bytes:
    """确定性伪随机 8 KiB；SHA-256 流使其不可压缩且每次可复现。"""
    seed = hashlib.sha256(
        f"hydrocal-backup-replay/v1/{tag}/{a}/{b}".encode("utf-8")
    ).digest()
    out = bytearray()
    counter = 0
    while len(out) < BLOCK_SIZE:
        out.extend(hashlib.sha256(seed + counter.to_bytes(8, "big")).digest())
        counter += 1
    return bytes(out[:BLOCK_SIZE])


def baseline_block(channel: int) -> bytes:
    return hard_block("full", channel)


def delta_block(batch: int, channel: int) -> bytes:
    return hard_block("delta", batch, channel)


def continue_block(mode: str, channel: int) -> bytes:
    return hard_block(f"continue-{mode}", channel)


def expected_full_view(group_state: dict[int, bytes]) -> dict[int, bytes]:
    """把 8 个活动通道的当前状态铺回 1024 通道全库期望。"""
    return {
        ch: group_state[ch] if ch in GROUP_SET else baseline_block(ch)
        for ch in FULL_CHANNELS
    }


def read_all_channels(store: CalibrationStore, view: Any) -> dict[int, bytes | None]:
    """通过 HydroCal 读路径逐块读取并触发服务端 SHA-256 校验。"""
    result: dict[int, bytes | None] = {}
    for channel in FULL_CHANNELS:
        ref = view.ref(channel)
        result[channel] = None if ref is None else store.read_block(ref)
    return result


class Timeline:
    """记录编排侧应有的逻辑时间线和每个回执点的期望状态。"""

    def __init__(self) -> None:
        self.group: dict[int, bytes] = {
            ch: baseline_block(ch) for ch in GROUP_CHANNELS
        }
        self.snapshots: dict[str, dict[int, bytes]] = {}
        self.points: list[dict[str, Any]] = []

    def _snapshot_view(self) -> dict[str, dict[int, bytes]]:
        return {name: dict(state) for name, state in self.snapshots.items()}

    def apply_batch(self, batch: int) -> None:
        for channel in GROUP_CHANNELS:
            self.group[channel] = delta_block(batch, channel)

    def record_batch(self, batch: int) -> None:
        self.points.append({
            "kind": "batch",
            "label": f"第 {batch:02d}/{NBATCH} 次批改回执",
            "group": dict(self.group),
            "snapshots": self._snapshot_view(),
        })

    def add_snapshot(self, name: str) -> None:
        self.snapshots[name] = dict(self.group)

    def record_restore(self, name: str) -> None:
        self.group = dict(self.snapshots[name])
        self.points.append({
            "kind": "restore",
            "label": f"整版恢复 {name} 的回执",
            "group": dict(self.group),
            "snapshots": self._snapshot_view(),
        })


# --------------------------------------------------------------------- 报告/进程

class Report:
    def __init__(self) -> None:
        self.checks: list[tuple[bool, str, str]] = []
        self.started = time.time()

    def step(self, title: str) -> None:
        print(f"\n=== {title} ===", flush=True)

    def check(self, ok: bool, name: str, detail: str = "") -> bool:
        self.checks.append((bool(ok), name, detail))
        mark = "PASS" if ok else "FAIL"
        print(f"  [{mark}] {name}" + (f" —— {detail}" if detail else ""),
              flush=True)
        return bool(ok)

    @property
    def all_ok(self) -> bool:
        return all(ok for ok, _, _ in self.checks)


class ServerProcess:
    def __init__(self, data_dir: str, env_extra: dict[str, str] | None = None):
        self.data_dir = data_dir
        Path(data_dir).mkdir(parents=True, exist_ok=True)
        env = dict(os.environ)
        if env_extra:
            env.update(env_extra)

        log_path = (
            Path(os.path.dirname(os.path.abspath(data_dir)))
            / (Path(os.path.abspath(data_dir)).name + ".log")
        )
        self.log = open(log_path, "w", encoding="utf-8")
        entry = os.path.join(SCRIPT_DIR, "hydrocal", "__main__.py")
        self.proc = subprocess.Popen(
            [
                sys.executable, "-I", entry,
                "--data-dir", data_dir,
                "--host", "127.0.0.1",
                "--port", "0",
            ],
            stdout=subprocess.PIPE,
            stderr=self.log,
            env=env,
        )
        self.port = self._wait_listen()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.client = HydroCalClient(self.base_url, timeout=30.0)
        self._wait_healthy()

    def _wait_listen(self, timeout: float = 15.0) -> int:
        deadline = time.time() + timeout
        while time.time() < deadline:
            line = self.proc.stdout.readline()
            if not line:
                if self.proc.poll() is not None:
                    raise RuntimeError("HydroCal 服务提前退出，见同目录 *.log")
                time.sleep(0.01)
                continue
            text = line.decode("utf-8", errors="replace").strip()
            if text.startswith("HYDROCAL_LISTEN"):
                return int(text.split()[2])
        raise TimeoutError("等待 HydroCal 监听超时")

    def _wait_healthy(self, timeout: float = 10.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                self.client.health()
                return
            except Exception:  # noqa: BLE001
                if self.proc.poll() is not None:
                    raise RuntimeError("HydroCal 进程已退出")
                time.sleep(0.02)
        raise TimeoutError("HydroCal 健康检查超时")

    @property
    def alive(self) -> bool:
        return self.proc.poll() is None

    def graceful_stop(self) -> None:
        try:
            self.client.shutdown()
        except Exception:  # noqa: BLE001
            pass
        try:
            self.proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.proc.terminate()
            self.proc.wait(timeout=10)
        try:
            self.log.close()
        except Exception:  # noqa: BLE001
            pass

    def hard_kill(self) -> None:
        self.proc.kill()
        self.proc.wait(timeout=10)
        try:
            self.log.close()
        except Exception:  # noqa: BLE001
            pass


def run_backup_cli(args: list[str]) -> dict[str, Any]:
    """以独立备份程序入口运行；返回 CLI 最后一行 JSON。"""
    backup_entry = os.path.join(SCRIPT_DIR, "hydrocal", "backup.py")
    cmd = [sys.executable, "-I", backup_entry, *args]
    proc = subprocess.run(
        cmd,
        cwd=SCRIPT_DIR,
        text=True,
        capture_output=True,
        timeout=90,
        check=False,
    )
    if proc.returncode != 0:
        print(proc.stdout)
        print(proc.stderr, file=sys.stderr)
        raise RuntimeError(f"备份程序失败: {' '.join(args)} rc={proc.returncode}")
    lines = [line for line in proc.stdout.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError(f"备份程序没有 JSON 输出: {' '.join(args)}")
    result = json.loads(lines[-1])
    if not result.get("ok"):
        raise RuntimeError(f"备份程序返回失败: {result}")
    return result


def load_json(path: str | Path) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


# --------------------------------------------------------------------- 单轮

def run_round(mode: str, work_root: str, rep: Report) -> dict[str, Any]:
    mode_cn = "正常关闭重启" if mode == "normal" else "SIGKILL 异常重启"
    round_dir = Path(work_root) / mode
    round_dir.mkdir(parents=True, exist_ok=True)

    source_dir = str(round_dir / "source-data")
    full_dir = str(round_dir / "full-backup")
    supplement_dir = str(round_dir / "supplemental")
    pit_root = round_dir / "pit-points"
    pit_root.mkdir(exist_ok=True)
    restore_dir = str(round_dir / "analysis-restore-point")

    source: ServerProcess | None = None
    analysis: ServerProcess | None = None
    started = time.time()
    metrics: dict[str, Any] = {"mode": mode, "label": mode_cn}
    restore_target: dict[str, Any] | None = None
    restore_point: dict[str, Any] | None = None

    try:
        rep.step(f"[{mode_cn}] A. 启动采集端；全备 1024 个 8 KiB 难压缩块")
        source = ServerProcess(source_dir, env_extra=SOURCE_JOURNAL_ENV)
        source_cli = source.client
        rep.check(True, f"[{mode}] 采集端服务启动", f"port={source.port}")

        baseline_items = [
            (channel, baseline_block(channel)) for channel in FULL_CHANNELS
        ]
        baseline_resp = source_cli.commit_batch(
            source_cli.current()["token"], baseline_items
        )
        rep.check(
            baseline_resp["blocks"] == FULL_CHANNEL_COUNT,
            f"[{mode}] 基线批次发布 1024 个通道块",
            f"epoch={baseline_resp['epoch']}",
        )

        full_result = run_backup_cli([
            "full", "--source-url", source.base_url, "--out", full_dir
        ])
        full_manifest = load_json(Path(full_dir) / "manifest.json")
        full_bin = Path(full_dir) / "blocks.bin"
        full_size = directory_logical_size(full_dir)
        rep.check(
            full_manifest["channel_count"] == FULL_CHANNEL_COUNT
            and full_bin.stat().st_size == FULL_CHANNEL_COUNT * BLOCK_SIZE,
            f"[{mode}] 全备自带 1024×8KiB 原始块",
            f"blocks.bin={full_bin.stat().st_size / MiB:.0f} MiB；"
            f"全备目录逻辑 {full_size / MiB:.2f} MiB",
        )
        rep.check(
            full_result["base_journal_seq"] == 1
            and full_manifest["base_journal_seq"] == 1,
            f"[{mode}] 全备记录离线历史基点 seq=1",
        )
        # 备份程序进程已退出；此后直到 D 步不再运行任何备份程序。

        rep.step(
            f"[{mode_cn}] B. 备份离线期间：同一组 8 通道批改 32 次、"
            "两留版、整版恢复一次、两次整理"
        )
        timeline = Timeline()
        token = baseline_resp["token"]
        final_receipt: dict[str, Any] | None = None

        for batch in range(1, NBATCH + 1):
            items = [
                (channel, delta_block(batch, channel))
                for channel in GROUP_CHANNELS
            ]
            response = source_cli.commit_batch(token, items)
            token = response["token"]
            final_receipt = response
            timeline.apply_batch(batch)
            timeline.record_batch(batch)

            if batch == SNAP1_AFTER:
                snap = source_cli.create_snapshot(SNAP1_NAME)
                timeline.add_snapshot(SNAP1_NAME)
                rep.check(
                    snap["name"] == SNAP1_NAME and snap["blocks"] == FULL_CHANNEL_COUNT,
                    f"[{mode}] 第 {batch} 批后命名留版 {SNAP1_NAME}",
                    f"epoch={snap['epoch']}",
                )

            if batch == SNAP2_AFTER:
                snap = source_cli.create_snapshot(SNAP2_NAME)
                timeline.add_snapshot(SNAP2_NAME)
                rep.check(
                    snap["name"] == SNAP2_NAME and snap["blocks"] == FULL_CHANNEL_COUNT,
                    f"[{mode}] 第 {batch} 批后命名留版 {SNAP2_NAME}",
                    f"epoch={snap['epoch']}",
                )

            if batch == COMPACT1_AFTER:
                compact = source_cli.compact(wait=True)
                rep.check(
                    compact["reclaimed_segments"] > 0,
                    f"[{mode}] 第 {batch} 批后后台整理并回收死段",
                    f"generation={compact['generation']} "
                    f"reclaimed={compact['reclaimed_segments']}",
                )

            if batch == RESTORE_AFTER:
                restored = source_cli.restore_snapshot(SNAP1_NAME)
                token = restored["token"]
                timeline.record_restore(SNAP1_NAME)
                rep.check(
                    restored["status"] == "restored"
                    and restored["epoch"] != final_receipt["epoch"],
                    f"[{mode}] 第 {RESTORE_AFTER} 批后整版恢复 {SNAP1_NAME}，"
                    "颁发新回执",
                    f"epoch={restored['epoch']}",
                )
                compact = source_cli.compact(wait=True)
                rep.check(
                    compact["reclaimed_segments"] > 0,
                    f"[{mode}] 恢复后再次整理，旧批改段被回收而留版段保留",
                    f"generation={compact['generation']} "
                    f"reclaimed={compact['reclaimed_segments']}",
                )

        assert final_receipt is not None
        rep.check(
            len(timeline.points) == NBATCH + 1
            and len(timeline.snapshots) == 2,
            f"[{mode}] 时间线包含 32 批改点 + 1 恢复点 + 2 留版",
        )

        rep.step(f"[{mode_cn}] C. 收到最后一批回执后执行对照重启")
        if mode == "normal":
            source.graceful_stop()
            normal_rc = source.proc.returncode
            metrics["restart_detail"] = f"HTTP shutdown 正常退出 rc={normal_rc}"
            rep.check(
                normal_rc == 0,
                f"[{mode}] 最后一批回执后正常关闭源端",
                f"returncode={normal_rc}",
            )
            source = ServerProcess(source_dir, env_extra=SOURCE_JOURNAL_ENV)
        else:
            source.hard_kill()
            kill_rc = source.proc.returncode
            metrics["restart_detail"] = f"SIGKILL 后退出 rc={kill_rc}"
            rep.check(
                kill_rc == -9,
                f"[{mode}] 最后一批回执后 SIGKILL 异常重启前终止",
                f"returncode={kill_rc}",
            )
            source = ServerProcess(source_dir, env_extra=SOURCE_JOURNAL_ENV)

        source_cli = source.client
        current = source_cli.current()
        rep.check(
            current["epoch"] == final_receipt["epoch"]
            and current["token"] == final_receipt["token"],
            f"[{mode}] 重启后最后一批回执的 epoch/token 精确仍在",
        )
        final_group = source_cli.coherent_sweep(GROUP_CHANNELS)
        expected_final_group = {
            ch: delta_block(NBATCH, ch) for ch in GROUP_CHANNELS
        }
        rep.check(
            final_group == expected_final_group,
            f"[{mode}] 重启后第 {NBATCH} 批同一组 8 通道字节正确",
        )
        source_snaps = source_cli.list_snapshots()["snapshots"]
        rep.check(
            [s["name"] for s in source_snaps] == [SNAP1_NAME, SNAP2_NAME],
            f"[{mode}] 重启后两个命名留版仍可读且不可变",
            ", ".join(f"{s['name']}({s['blocks']}块)" for s in source_snaps),
        )

        rep.step(f"[{mode_cn}] D. 备份程序重新上线，一次补取离线期间全部历史")
        catchup_result = run_backup_cli([
            "catchup",
            "--source-url", source.base_url,
            "--full", full_dir,
            "--out", supplement_dir,
        ])
        supplement = load_json(Path(supplement_dir) / "MANIFEST.json")
        supplement_size = directory_logical_size(supplement_dir)
        metrics["supplement_bytes"] = supplement_size
        metrics["supplement_mib"] = supplement_size / MiB
        metrics["event_count"] = supplement["event_count"]

        rep.check(
            supplement_size <= SUPPLEMENT_LIMIT,
            f"[{mode}] 全部补档文件逻辑大小合计 <= 3 MiB",
            f"实测 {supplement_size / MiB:.3f} MiB"
            f"（{supplement_size} B / 上限 {SUPPLEMENT_LIMIT} B）",
        )
        rep.check(
            supplement["payload_bytes"] == NBATCH * len(GROUP_CHANNELS) * BLOCK_SIZE,
            f"[{mode}] 补档块负载 = 32×8×8KiB = 2 MiB，未保存 1024 通道全量",
            f"payload={supplement['payload_bytes'] / MiB:.2f} MiB",
        )
        rep.check(
            catchup_result["event_count"] == 37
            and supplement["event_count"] == 37,
            f"[{mode}] 一次补取 37 个事件：32 批改 + 2 留版 + 1 恢复 + 2 整理标记",
            f"seq {supplement['base_journal_seq'] + 1}.."
            f"{supplement['latest_journal_seq']}",
        )

        state_events = [
            event for event in supplement["events"]
            if event["kind"] in ("batch", "restore")
        ]
        rep.check(
            len(state_events) == NBATCH + 1 == len(timeline.points),
            f"[{mode}] 补档给出全部 {NBATCH + 1} 个批改/恢复回执点",
        )

        rep.step(
            f"[{mode_cn}] E. 分析机仅用全备+补档，从空目录恢复每一个回执点"
        )
        point_passed = 0
        for index, (point, event) in enumerate(
            zip(timeline.points, state_events), start=1
        ):
            expected_kind = point["kind"]
            if event["kind"] != expected_kind:
                raise RuntimeError(
                    f"时间线/补档事件顺序不一致: point={expected_kind} "
                    f"event={event['kind']} seq={event['seq']}"
                )

            point_dir = str(pit_root / f"point-{index:02d}-seq-{event['seq']}")
            info = materialize_point(
                full_dir, supplement_dir, int(event["seq"]), point_dir
            )
            store = CalibrationStore(point_dir)
            ok = True
            detail_bits: list[str] = []
            try:
                view = store.current_view()
                if len(view.entries) != FULL_CHANNEL_COUNT:
                    ok = False
                    detail_bits.append(f"current blocks={len(view.entries)}")

                got_current = read_all_channels(store, view)
                expected_current = expected_full_view(point["group"])
                if got_current != expected_current:
                    mismatches = [
                        channel for channel in FULL_CHANNELS
                        if got_current.get(channel) != expected_current[channel]
                    ][:8]
                    ok = False
                    detail_bits.append(f"current 1024 通道字节不符: {mismatches}")

                got_snapshot_names = [item["name"] for item in store.list_snapshots()]
                expected_snapshot_names = sorted(point["snapshots"].keys())
                if got_snapshot_names != expected_snapshot_names:
                    ok = False
                    detail_bits.append(
                        f"snapshots got={got_snapshot_names} "
                        f"want={expected_snapshot_names}"
                    )

                for name, expected_group in point["snapshots"].items():
                    snapshot_view = store.snapshot_view(name)
                    if len(snapshot_view.entries) != FULL_CHANNEL_COUNT:
                        ok = False
                        detail_bits.append(
                            f"snapshot {name} blocks={len(snapshot_view.entries)}"
                        )
                    got_snapshot = read_all_channels(store, snapshot_view)
                    expected_snapshot = expected_full_view(expected_group)
                    if got_snapshot != expected_snapshot:
                        mismatches = [
                            channel for channel in FULL_CHANNELS
                            if got_snapshot.get(channel) != expected_snapshot[channel]
                        ][:8]
                        ok = False
                        detail_bits.append(
                            f"snapshot {name} 1024 通道字节不符: {mismatches}"
                        )

                if (info["epoch"] != event["receipt_epoch"]
                        or info["token"] != event["receipt_token"]):
                    ok = False
                    detail_bits.append("receipt epoch/token 未精确恢复")
            finally:
                store.close()

            rep.check(
                ok,
                f"PIT {index:02d}/{NBATCH + 1} [{point['label']}] "
                f"seq={event['seq']}",
                "已有留版="
                + (",".join(sorted(point["snapshots"])) or "无")
                + ("" if ok else "；" + ";".join(detail_bits)),
            )
            point_passed += int(ok)

            if event["kind"] == "restore":
                restore_target = event
                restore_point = point
                restore_dir = point_dir
                # 保留这个物化目录给真实分析机服务做续调；其余点立即释放。
            else:
                shutil.rmtree(point_dir, ignore_errors=True)

        metrics["pit_passed"] = point_passed
        rep.check(
            point_passed == NBATCH + 1,
            f"[{mode}] 全部 {NBATCH + 1} 个回执点均能从空库字节级恢复",
            f"{point_passed}/{NBATCH + 1} PASS",
        )
        if restore_target is None or restore_point is None:
            raise RuntimeError("未找到整版恢复回执点")

        rep.step(
            f"[{mode_cn}] F. 分析机在整版恢复回执点启动 HydroCal，"
            "读全库与两留版并继续调校"
        )
        analysis = ServerProcess(restore_dir)
        analysis_cli = analysis.client
        analysis_current = analysis_cli.current()
        rep.check(
            analysis_current["epoch"] == restore_target["receipt_epoch"]
            and analysis_current["token"] == restore_target["receipt_token"],
            f"[{mode}] 分析机服务打开的正是整版恢复回执版本",
            f"epoch={analysis_current['epoch']}",
        )

        restored_current = analysis_cli.coherent_sweep(FULL_CHANNELS)
        expected_restored_current = expected_full_view(restore_point["group"])
        rep.check(
            restored_current == expected_restored_current,
            f"[{mode}] 分析机读到恢复时刻的当前标定：1024 通道全量字节正确",
        )

        analysis_snapshots = analysis_cli.list_snapshots()["snapshots"]
        rep.check(
            [item["name"] for item in analysis_snapshots]
            == [SNAP1_NAME, SNAP2_NAME]
            and all(item["blocks"] == FULL_CHANNEL_COUNT
                    for item in analysis_snapshots),
            f"[{mode}] 分析机读到恢复时已有的两个命名留版",
        )
        for name, expected_group in restore_point["snapshots"].items():
            got_snapshot = analysis_cli.coherent_sweep(
                FULL_CHANNELS, snapshot=name
            )
            rep.check(
                got_snapshot == expected_full_view(expected_group),
                f"[{mode}] 分析机逐通道读回留版 {name}（1024 块字节正确）",
            )

        continue_items = [
            (channel, continue_block(mode, channel)) for channel in GROUP_CHANNELS
        ]
        continue_response = analysis_cli.commit_batch(
            analysis_current["token"], continue_items
        )
        rep.check(
            continue_response["status"] == "committed"
            and continue_response["epoch"] != analysis_current["epoch"]
            and continue_response["token"] != analysis_current["token"],
            f"[{mode}] 分析机使用恢复出的凭据继续调校并获得新回执",
            f"new_epoch={continue_response['epoch']}",
        )
        continued_group = analysis_cli.coherent_sweep(GROUP_CHANNELS)
        rep.check(
            continued_group == {
                ch: continue_block(mode, ch) for ch in GROUP_CHANNELS
            },
            f"[{mode}] 继续调校后的 8 通道读回正确，分析库可写可用",
        )

        analysis.graceful_stop()
        analysis = None
        shutil.rmtree(restore_dir, ignore_errors=True)

        source.graceful_stop()
        source = None
        metrics["elapsed_seconds"] = time.time() - started
        return metrics

    except Exception:
        if analysis is not None and analysis.alive:
            try:
                analysis.graceful_stop()
            except Exception:  # noqa: BLE001
                analysis.hard_kill()
        if source is not None and source.alive:
            try:
                source.graceful_stop()
            except Exception:  # noqa: BLE001
                source.hard_kill()
        metrics["elapsed_seconds"] = time.time() - started
        raise


# --------------------------------------------------------------------- main

def print_comparison(metrics_by_mode: dict[str, dict[str, Any]]) -> None:
    print("\n" + "=" * 78)
    print("正常重启 × 异常重启 对照结果（同一确定性负载、同一归档规模）")
    print("=" * 78)
    keys = [
        ("restart_detail", "最后回执后重启", lambda m: str(m.get("restart_detail", "-"))),
        ("supplement_mib", "补档逻辑大小", lambda m: f"{m.get('supplement_mib', 0):.3f} MiB / 3 MiB"),
        ("event_count", "一次补取事件", lambda m: f"{m.get('event_count', '-')} 个"),
        ("pit_passed", "任意回执点恢复", lambda m: f"{m.get('pit_passed', 0)}/33"),
        ("elapsed_seconds", "轮次耗时", lambda m: f"{m.get('elapsed_seconds', 0):.1f} s"),
        ("error", "异常", lambda m: str(m.get("error", "无"))),
    ]
    print(f"{'指标':<18}{'正常轮 (SIGTERM)':>28}{'异常轮 (SIGKILL)':>30}")
    print("-" * 78)
    for _key, title, getter in keys:
        normal = metrics_by_mode.get("normal", {})
        abnormal = metrics_by_mode.get("abnormal", {})
        print(f"{title:<18}{getter(normal):>28}{getter(abnormal):>30}")
    print("-" * 78)
    print("两轮均验证：全备 1024×8KiB；32 批改同 8 通道；两留版；一次整版恢复；")
    print("整理后历史可一次补取；33 个批改/恢复回执点均可从空库恢复并继续调校。")
    print("=" * 78)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="HydroCal 备份库离线补取与任意回执点恢复对照回放"
    )
    parser.add_argument(
        "--workdir", default="/tmp/hydrocal-backup-replay",
        help="回放工作目录（默认 /tmp/hydrocal-backup-replay，启动时清空）",
    )
    args = parser.parse_args(argv)

    workdir = os.path.abspath(args.workdir)
    if os.path.exists(workdir):
        shutil.rmtree(workdir)
    os.makedirs(workdir, exist_ok=True)

    report = Report()
    wall0 = time.time()
    command = f"python3 -I {os.path.join(SCRIPT_DIR, 'backup_replay.py')}"
    print("HydroCal 标定库异地备份 —— 全备/离线补档/回执点恢复验收")
    print(f"交付命令: {command}")
    print(f"工作目录: {workdir}")
    print("自带确定性数据；纯 Python 标准库 + 本仓库 hydrocal 包；无外部依赖。")

    metrics_by_mode: dict[str, dict[str, Any]] = {}
    for mode in ("normal", "abnormal"):
        try:
            metrics_by_mode[mode] = run_round(mode, workdir, report)
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            metrics_by_mode[mode] = {
                "mode": mode,
                "label": mode,
                "error": f"{type(exc).__name__}: {exc}",
                "elapsed_seconds": time.time() - wall0,
            }
            report.check(
                False,
                f"{mode} 轮次完整执行",
                f"{type(exc).__name__}: {exc}",
            )

    wall = time.time() - wall0
    print_comparison(metrics_by_mode)

    passed = sum(1 for ok, _, _ in report.checks if ok)
    failed = sum(1 for ok, _, _ in report.checks if not ok)
    print("\n" + "#" * 78)
    for ok, name, detail in report.checks:
        if not ok:
            print(f"  [FAIL] {name}（{detail}）")
    print(f"检查项 {passed} PASS / {failed} FAIL；总耗时 {wall:.1f}s（预算 {WALL_LIMIT:.0f}s）")
    print("时间预算：" + ("达标（<= 80s）" if wall <= WALL_LIMIT else "超标（> 80s）"))
    print("#" * 78)

    return 0 if report.all_ok and wall <= WALL_LIMIT else 1


if __name__ == "__main__":
    raise SystemExit(main())
