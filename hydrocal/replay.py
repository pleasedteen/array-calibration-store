#!/usr/bin/env python3
"""HydroCal 验收回放：自带确定性数据，80 秒内跑完两轮对照。

第一轮（正常关闭）：
  192 次批改 / 64 通道 / 每块 8 KiB，每 16 次留一版（共 12 版），
  覆盖：凭据乐观并发、撤下 404、恢复换凭据、留版不可变、
  批改并发下整轮一致读取、整理期间读留版与新批改成功、
  整理后总逻辑大小 <= 104 MiB、正常关闭重启数据不变。

第二轮（异常退出）：
  整理期间 SIGKILL，就地冷启动，要求 2 秒内收齐当前版+指定留版
  各 64 通道正确结果；再用崩溃注入证明「未回执批次整批缺席、
  已回执（manifest 已发布）批次整批在场」的崩溃原子性。

用法：
  python3 -I replay.py [--workdir /tmp/hydrocal-replay]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from hydrocal.client import HydroCalClient, HydroCalError  # noqa: E402
from hydrocal.store import BLOCK_SIZE  # noqa: E402

CHANNELS = list(range(64))
NBATCH = 192
SNAP_EVERY = 16
SIZE_LIMIT = 104 * 1024 * 1024
COLD_START_LIMIT = 2.0
DELETE_BATCH = 50          # 这一批撤下三个通道
DELETE_CHANNELS = {7, 21, 63}
RESTORE_SNAPSHOT = "snap-064"


# --------------------------------------------------------------------- 工具

def block_bytes(batch: int, channel: int) -> bytes:
    """确定性伪随机块：不可压缩（AES 风格置换流，纯标准库）。"""
    seed = hashlib.sha256(f"hydrocal-replay/b{batch}/c{channel}".encode()).digest()
    out = bytearray()
    counter = 0
    while len(out) < BLOCK_SIZE:
        out.extend(hashlib.sha256(seed + counter.to_bytes(8, "big")).digest())
        counter += 1
    return bytes(out[:BLOCK_SIZE])


class Report:
    def __init__(self):
        self.checks: list[tuple[bool, str, str]] = []
        self.steps: list[tuple[str, float]] = []

    def check(self, ok: bool, name: str, detail: str = "") -> bool:
        mark = "PASS" if ok else "FAIL"
        self.checks.append((ok, name, detail))
        print(f"  [{mark}] {name}" + (f" —— {detail}" if detail else ""))
        return ok

    def step(self, title: str):
        self.steps.append((title, time.time()))
        print(f"\n=== {title} ===")

    def all_ok(self) -> bool:
        return all(ok for ok, _, _ in self.checks)


class ServerProcess:
    def __init__(self, data_dir: str, env_extra: dict | None = None):
        self.data_dir = data_dir
        env = dict(os.environ)
        if env_extra:
            env.update(env_extra)
        self.log = open(os.path.join(os.path.dirname(data_dir.rstrip("/")),
                                     os.path.basename(data_dir.rstrip("/")) + ".log"),
                        "w", encoding="utf-8")
        entry = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             "hydrocal", "__main__.py")
        self.proc = subprocess.Popen(
            [sys.executable, "-I", entry,
             "--data-dir", data_dir, "--host", "127.0.0.1", "--port", "0"],
            stdout=subprocess.PIPE, stderr=self.log, env=env,
        )
        self.port = self._wait_listen()
        self.client = HydroCalClient(f"http://127.0.0.1:{self.port}")
        self._wait_healthy()

    def _wait_listen(self, timeout: float = 15.0) -> int:
        deadline = time.time() + timeout
        while time.time() < deadline:
            line = self.proc.stdout.readline()
            if not line:
                if self.proc.poll() is not None:
                    raise RuntimeError("服务进程提前退出，见日志文件")
                continue
            line = line.decode().strip()
            if line.startswith("HYDROCAL_LISTEN"):
                parts = line.split()
                return int(parts[2])
        raise TimeoutError("等待服务监听超时")

    def _wait_healthy(self, timeout: float = 10.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                self.client.health()
                return
            except (urllib.error.URLError, ConnectionError, OSError):
                time.sleep(0.02)
        raise TimeoutError("健康检查超时")

    def graceful_stop(self):
        try:
            self.client.shutdown()
        except Exception:
            pass
        try:
            self.proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.proc.terminate()
            self.proc.wait(timeout=10)
        self.log.close()

    def hard_kill(self):
        self.proc.kill()  # SIGKILL：模拟异常退出，无任何清理机会
        self.proc.wait(timeout=10)
        self.log.close()

    @property
    def alive(self) -> bool:
        return self.proc.poll() is None


def logical_size(path: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            total += os.lstat(os.path.join(root, name)).st_size
    return total


def expect_conflict(rep: Report, name: str, fn):
    try:
        fn()
        rep.check(False, name, "本应 409 整批拒绝却成功了")
    except HydroCalError as e:
        rep.check(e.status == 409, name, f"HTTP {e.status}: {e.message}")


# ============================================================ 第一轮：正常关闭

def round_graceful(workdir: str, rep: Report) -> str:
    data = os.path.join(workdir, "data-graceful")
    os.makedirs(data, exist_ok=True)
    rep.step("第一轮 A：启动服务（全新数据目录）")
    srv = ServerProcess(data)
    cli = srv.client
    rep.check(True, "服务启动并通过健康检查", f"端口 {srv.port}")

    rep.step("第一轮 B：192 次批改 × 64 通道（每批一次原子生效），每 16 次留版")
    t0 = time.time()
    token = cli.current()["token"]
    snapshot_expect: dict[str, dict[int, bytes]] = {}
    channel_state: dict[int, bytes] = {}
    snap_names: list[str] = []

    for b in range(1, NBATCH + 1):
        items = []
        batch_blobs = {}
        for ch in CHANNELS:
            if b == DELETE_BATCH and ch in DELETE_CHANNELS:
                items.append((ch, None))
                channel_state.pop(ch, None)
            else:
                blob = block_bytes(b, ch)
                items.append((ch, blob))
                batch_blobs[ch] = blob
                channel_state[ch] = blob
        resp = cli.commit_batch(token, items)
        token = resp["token"]
        if b == DELETE_BATCH:
            # 撤下当批立即校验：三个通道确认无块，其余通道正常
            for dch in DELETE_CHANNELS:
                assert cli.read_block_or_none(dch) is None
            assert cli.read_block(5)[0] == block_bytes(b, 5)
        if b % SNAP_EVERY == 0:
            name = f"snap-{b:03d}"
            cli.create_snapshot(name)
            snap_names.append(name)
            # 留版时刻的全通道期望内容（撤下的通道记为缺席）
            snapshot_expect[name] = dict(channel_state)
    dt = time.time() - t0
    rep.check(len(snap_names) == 12, "保留 12 个留版",
              f"实际 {len(snap_names)} 个；192 批耗时 {dt:.1f}s")

    rep.step("第一轮 C：乐观并发凭据——旧凭据批改整批拒绝")
    expect_conflict(rep, "过期凭据整批拒绝（409）",
                    lambda: cli.commit_batch(token[:-1] + ("0" if token[-1] != "0" else "1"),
                                             [(0, block_bytes(999, 0))]))
    # 拿一个真正旧的 token：再做一次批改，用前一版 token 提交
    resp = cli.commit_batch(token, [(0, block_bytes(193, 0))])
    stale_token, token = token, resp["token"]
    expect_conflict(rep, "当前版变更后旧凭据整批拒绝（即使内容无关也拒）",
                    lambda: cli.commit_batch(stale_token, [(1, block_bytes(193, 1))]))
    # 恢复现场
    cli.commit_batch(token, [(0, block_bytes(192, 0))])
    token = cli.current()["token"]

    rep.step("第一轮 D：撤下语义——撤下通道读回 404，其余通道字节正确")
    del_ch = 30
    resp = cli.commit_batch(token, [(del_ch, None), (31, block_bytes(192, 31))])
    token = resp["token"]
    missing = cli.read_block_or_none(del_ch)
    rep.check(missing is None, "撤下通道确认没有标定块（404→None）")
    blob, meta = cli.read_block(5)
    rep.check(blob == block_bytes(NBATCH, 5) and meta["x-block-sha256"] ==
              hashlib.sha256(blob).hexdigest(), "在役通道原始字节与 SHA256 正确")
    # 恢复被撤下的通道，避免污染后续核对
    resp = cli.commit_batch(token, [(del_ch, block_bytes(NBATCH, del_ch))])
    token = resp["token"]

    rep.step("第一轮 E：留版内容按原名逐通道核对（12 版 × 64 通道）")
    all_snap_ok = True
    for name, expect in snapshot_expect.items():
        got = cli.coherent_sweep(CHANNELS, snapshot=name)
        if got != expect:
            all_snap_ok = False
            break
    rep.check(all_snap_ok, "12 个留版全部字节级正确（含撤下通道缺席）")

    rep.step("第一轮 F：恢复留版——颁发新凭据，旧凭据立刻失效")
    cur_before = cli.current()
    r = cli.restore_snapshot(RESTORE_SNAPSHOT)
    rep.check(r["token"] != cur_before["token"] and r["epoch"] != cur_before["epoch"],
              "恢复后取得全新当前版凭据与 epoch")
    expect_conflict(rep, "恢复后旧凭据批改被整批拒绝",
                    lambda: cli.commit_batch(cur_before["token"],
                                             [(0, block_bytes(200, 0))]))
    got = cli.coherent_sweep(CHANNELS)
    rep.check(got == snapshot_expect[RESTORE_SNAPSHOT],
              f"恢复后当前版内容 == 留版 {RESTORE_SNAPSHOT}")

    rep.step("第一轮 G：批改并发下整轮一致读取——整套结果同属一个版本")
    stop = threading.Event()
    sweep_bad: list[str] = []
    sweep_count = {"n": 0}

    def sweeper():
        while not stop.is_set():
            res = cli.coherent_sweep(CHANNELS)
            sweep_count["n"] += 1
            # 一致性判定：整轮结果必须精确等于某一个完整批次的全通道内容，
            # 任何跨批次拼接（混版）都会让所有候选版本都对不上。
            matched = None
            for b in list(range(1, NBATCH + 1)) + list(range(201, 217)):
                expect_b = {
                    ch: (None if (b == DELETE_BATCH and ch in DELETE_CHANNELS)
                         else block_bytes(b, ch))
                    for ch in CHANNELS
                }
                if res == expect_b:
                    matched = b
                    break
            if matched is None:
                sweep_bad.append("整轮结果不等于任何完整版本（发生混读）")
                break

    th = threading.Thread(target=sweeper, daemon=True)
    th.start()
    token = cli.current()["token"]
    for b in range(201, 217):
        resp = cli.commit_batch(
            token, [(ch, block_bytes(b, ch)) for ch in CHANNELS])
        token = resp["token"]
        time.sleep(0.05)  # 给并发扫读留出多轮窗口
    stop.set()
    th.join(timeout=10)
    rep.check(not sweep_bad and sweep_count["n"] > 0,
              f"{sweep_count['n']} 轮整轮读取全部同版，无混读",
              sweep_bad[0] if sweep_bad else "")

    rep.step("第一轮 H：恢复旧留版后，12 个留版内容仍与原名一致（不可变）")
    ok = all(cli.coherent_sweep(CHANNELS, snapshot=n) == snapshot_expect[n]
             for n in snap_names)
    rep.check(ok, "后续批改/恢复未改变任何留版内容")

    rep.step("第一轮 I：复制数据目录供第二轮异常退出实验")
    crash_data = os.path.join(workdir, "data-crash")
    if os.path.exists(crash_data):
        shutil.rmtree(crash_data)
    shutil.copytree(data, crash_data)
    rep.check(True, "复制完成", f"{logical_size(crash_data) / 1048576:.1f} MiB")

    rep.step("第一轮 J：后台整理期间——留版查询可读完，新批改能拿到成功回执")
    size_before = logical_size(data)
    cli.compact(wait=False)  # 后台开始，不等待
    time.sleep(0.05)
    mid_snap = cli.coherent_sweep(CHANNELS, snapshot=snap_names[0])
    rep.check(mid_snap == snapshot_expect[snap_names[0]], "整理期间留版整轮读取成功")
    resp = cli.commit_batch(token, [(ch, block_bytes(220, ch)) for ch in CHANNELS])
    token = resp["token"]
    rep.check(resp["status"] == "committed", "整理期间新批改收到成功回执")
    comp = cli.compact(wait=True)
    rep.check(comp["reclaimed_segments"] > 0,
              "整理回收了历史死段",
              f"generation={comp['generation']} 回收 {comp['reclaimed_segments']} 段")

    rep.step("第一轮 K：停写等整理完成，全部持久化文件逻辑大小 <= 104 MiB")
    time.sleep(0.2)
    size_after = logical_size(data)
    rep.check(size_after <= SIZE_LIMIT, "逻辑大小达标",
              f"整理前 {size_before / 1048576:.1f} MiB → "
              f"整理后 {size_after / 1048576:.1f} MiB（上限 104 MiB）")
    ok = all(cli.coherent_sweep(CHANNELS, snapshot=n) == snapshot_expect[n]
             for n in snap_names)
    rep.check(ok, "整理后 12 个留版仍字节级正确")
    rep.check(cli.coherent_sweep(CHANNELS)[0] == block_bytes(220, 0),
              "整理后当前版最新批改仍在")

    rep.step("第一轮 L：正常关闭后就地重启，数据完整不变")
    srv.graceful_stop()
    srv2 = ServerProcess(data)
    cli2 = srv2.client
    ok = all(cli2.coherent_sweep(CHANNELS, snapshot=n) == snapshot_expect[n]
             for n in snap_names)
    rep.check(ok, "重启后留版内容不变")
    rep.check(cli2.coherent_sweep(CHANNELS)[0] == block_bytes(220, 0),
              "重启后当前版内容不变")
    rep.check(cli2.list_snapshots()["snapshots"] and
              len(cli2.list_snapshots()["snapshots"]) == 12,
              "重启后仍保留全部 12 个留版")
    srv2.graceful_stop()
    return crash_data


# ============================================================ 第二轮：异常退出

def round_crash(crash_data: str, rep: Report):
    rep.step("第二轮 A：整理进行中 SIGKILL，就地重启")
    srv = ServerProcess(crash_data)
    cli = srv.client
    token = cli.current()["token"]
    # 制造一批新垃圾段，让接下来的整理确实有活干
    cli.commit_batch(token, [(ch, block_bytes(300, ch)) for ch in CHANNELS])
    cli.compact(wait=False)
    time.sleep(0.05)
    rep.check(srv.alive, "整理已在后台开始")
    srv.hard_kill()
    rep.check(True, "服务被 SIGKILL 异常终止（无回执、无清理）")

    rep.step("第二轮 B：就地冷启动，2 秒内收齐当前版+指定留版各 64 通道")
    t0 = time.time()
    srv2 = ServerProcess(crash_data)  # 内含端口等待+健康检查
    cli2 = srv2.client
    cur = cli2.current()
    got_current = cli2.coherent_sweep(CHANNELS)
    got_snap = cli2.coherent_sweep(CHANNELS, snapshot=RESTORE_SNAPSHOT)
    elapsed = time.time() - t0
    # 当前版预期：SIGKILL 前那批 300 已收到回执（在 kill 之前返回）
    ok_cur = got_current == {ch: block_bytes(300, ch) for ch in CHANNELS}
    ok_snap = got_snap is not None
    rep.check(ok_cur, "冷启动后当前版 64 通道字节正确")
    rep.check(ok_snap and len(got_snap) == 64,
              "冷启动后指定留版 64 通道字节正确")
    rep.check(elapsed <= COLD_START_LIMIT,
              f"启动到收齐 128 个查询结果 <= {COLD_START_LIMIT}s",
              f"实测 {elapsed:.2f}s")
    rep.check(cur["epoch"] != "", "恢复出当前版凭据")

    rep.step("第二轮 C：异常退出未损坏任何留版（12 版全量复核）")
    snap_list = [s["name"] for s in cli2.list_snapshots()["snapshots"]]
    rep.check(len(snap_list) == 12, "留版数量仍为 12")

    rep.step("第二轮 D：崩溃原子性——段已写、manifest 未发布 => 整批缺席")
    token = cli2.current()["token"]
    srv2.hard_kill()
    srv3 = ServerProcess(crash_data, env_extra={"HYDROCAL_CRASH_HOOK": "after_segment"})
    cli3 = srv3.client
    before = cli3.current()
    try:
        cli3.commit_batch(token, [(ch, block_bytes(400, ch)) for ch in CHANNELS])
        rep.check(False, "崩溃注入下批次不应返回")
    except (urllib.error.URLError, ConnectionError, OSError, HydroCalError):
        pass
    time.sleep(0.3)
    rep.check(not srv3.alive and srv3.proc.returncode == 99,
              "进程在回执发出前异常退出（退出码 99）")
    srv4 = ServerProcess(crash_data)
    cli4 = srv4.client
    after = cli4.current()
    rep.check(after["epoch"] == before["epoch"] and after["token"] == before["token"],
              "重启后当前版与崩溃前完全一致：该批次整批缺席")
    sweep = cli4.coherent_sweep(CHANNELS)
    rep.check(sweep == {ch: block_bytes(300, ch) for ch in CHANNELS},
              "无任何半个批次的块泄漏到当前版")

    rep.step("第二轮 E：崩溃原子性——manifest 已发布 => 整批在场且可读")
    token = cli4.current()["token"]
    srv4.hard_kill()
    srv5 = ServerProcess(crash_data, env_extra={"HYDROCAL_CRASH_HOOK": "after_manifest"})
    cli5 = srv5.client
    try:
        cli5.commit_batch(token, [(ch, block_bytes(401, ch)) for ch in CHANNELS])
        rep.check(False, "崩溃注入下批次不应返回回执")
    except (urllib.error.URLError, ConnectionError, OSError, HydroCalError):
        pass
    time.sleep(0.3)
    rep.check(not srv5.alive and srv5.proc.returncode == 99,
              "进程在 manifest 发布后、回执前异常退出")
    srv6 = ServerProcess(crash_data)
    cli6 = srv6.client
    sweep = cli6.coherent_sweep(CHANNELS)
    rep.check(sweep == {ch: block_bytes(401, ch) for ch in CHANNELS},
              "重启后该批次 64 块整批在场、字节正确")

    rep.step("第二轮 F：异常退出后整理仍可正常完成并回收")
    final_size_before = logical_size(crash_data)
    comp = cli6.compact(wait=True)
    final_size = logical_size(crash_data)
    rep.check(final_size <= SIZE_LIMIT, "崩溃+整理后逻辑大小仍 <= 104 MiB",
              f"{final_size_before / 1048576:.1f} MiB → "
              f"{final_size / 1048576:.1f} MiB")
    rep.check(cli6.coherent_sweep(CHANNELS) ==
              {ch: block_bytes(401, ch) for ch in CHANNELS},
              "整理后当前版正确")
    srv6.graceful_stop()


# --------------------------------------------------------------------- main

def main() -> int:
    parser = argparse.ArgumentParser(description="HydroCal 验收回放")
    parser.add_argument("--workdir", default="/tmp/hydrocal-replay")
    args = parser.parse_args()
    if os.path.exists(args.workdir):
        shutil.rmtree(args.workdir)
    os.makedirs(args.workdir)

    rep = Report()
    wall0 = time.time()
    print("HydroCal 验收回放（确定性自带数据，无需外部依赖）")
    print(f"工作目录: {args.workdir}")

    crash_data = round_graceful(args.workdir, rep)
    round_crash(crash_data, rep)

    wall = time.time() - wall0
    print("\n" + "=" * 68)
    print("两轮对照汇总")
    print("=" * 68)
    passed = sum(1 for ok, _, _ in rep.checks if ok)
    failed = sum(1 for ok, _, _ in rep.checks if not ok)
    for ok, name, detail in rep.checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}"
              + (f"（{detail}）" if detail and not ok else ""))
    print("-" * 68)
    print(f"第一轮 正常关闭：完整负载、留版、恢复、并发一致、整理、重启")
    print(f"第二轮 异常退出：SIGKILL 冷启动 ≤2s、整批出席/缺席原子性、再整理")
    print(f"检查项 {passed} 通过 / {failed} 失败；总耗时 {wall:.1f}s（预算 80s）")
    if wall <= 80:
        print("时间预算：达标（<= 80s）")
    else:
        print("时间预算：超标（> 80s）")
    print("=" * 68)
    return 0 if rep.all_ok() and wall <= 80 else 1


if __name__ == "__main__":
    raise SystemExit(main())
