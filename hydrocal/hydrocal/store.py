"""本地标定存储引擎：内容寻址块 + 不可变 manifest + 原子提交。

目录布局::

    <data>/
      current/<epoch>.manifest.json   当前版不可变视图（全量映射）
      snapshot/<name>.snapshot.json   留版不可变视图
      segment/<segid>.seg             追加式段文件，一次批改写一个段
      trash/<gen>/                    整理中判死的段，两代之后清理
      compact.log                     整理代际标记（崩溃安全）
      LOCK                            进程互斥锁

并发模型：单进程、多线程。提交路径（批改/留版/恢复/整理）持全局锁；
读路径完全无锁，只引用不可变快照对象。
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import threading
import time
import uuid
from typing import Callable, Optional

from .backup import BackupJournal, NullBackupJournal

BLOCK_SIZE = 8 * 1024
MAX_CHANNELS = 8192
SCHEMA_VERSION = 1


class StoreError(Exception):
    """存储层错误基类。"""


class ConflictError(StoreError):
    """凭据过期（乐观并发冲突），整批拒绝。"""


class SnapshotExistsError(StoreError):
    """留版名已存在。"""


class SnapshotNotFoundError(StoreError):
    """留版不存在。"""


def new_token() -> str:
    """当前版凭据：每次提交/恢复全新生成，不可推导。"""
    return uuid.uuid4().hex + uuid.uuid4().hex


def new_epoch() -> str:
    """单调递增的版本号（时间戳+随机，字典序即时间序）。"""
    return f"{time.time_ns():020d}-{uuid.uuid4().hex[:8]}"


def validate_channel(ch: int) -> int:
    if not isinstance(ch, int) or isinstance(ch, bool):
        raise StoreError(f"通道号必须是整数: {ch!r}")
    if not (0 <= ch < MAX_CHANNELS):
        raise StoreError(f"通道号越界 [0,{MAX_CHANNELS}): {ch}")
    return ch


def validate_snapshot_name(name: str) -> str:
    if not isinstance(name, str) or not name:
        raise StoreError("留版名必须是非空字符串")
    if len(name) > 128:
        raise StoreError("留版名最长 128 字符")
    if any(c in name for c in "/\\\0") or name in (".", ".."):
        raise StoreError("留版名不得包含路径分隔符")
    return name


@dataclasses.dataclass(frozen=True)
class BlockRef:
    """manifest 中的块定位记录（全部为不可变信息）。"""

    block_id: str       # 内容 SHA256，兼作完整性校验值
    segment: str        # 段文件名（basename）
    offset: int
    length: int

    def to_json(self) -> dict:
        return {
            "block_id": self.block_id,
            "segment": self.segment,
            "offset": self.offset,
            "length": self.length,
        }

    @classmethod
    def from_json(cls, d: dict) -> "BlockRef":
        return cls(d["block_id"], d["segment"], int(d["offset"]), int(d["length"]))


@dataclasses.dataclass(frozen=True)
class View:
    """某个版本的不可变全量视图：通道 -> 块定位。"""

    epoch: str
    token: str
    entries: dict[int, BlockRef]
    snapshot_name: Optional[str] = None

    def ref(self, channel: int) -> Optional[BlockRef]:
        return self.entries.get(channel)


def _fsync_dir(path: str) -> None:
    """目录项变更（create/rename/unlink）需要 fsync 目录才崩溃安全。"""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_all(fd: int, data: bytes) -> None:
    """阻塞写满全部字节，处理 os.write 的短写返回。"""
    view = memoryview(data)
    while view:
        n = os.write(fd, view)
        if n <= 0:
            raise StoreError("写入失败：磁盘写入返回 0 字节")
        view = view[n:]


def atomic_write(path: str, data: bytes) -> None:
    """临时文件 + fsync + rename + 目录 fsync：要么旧文件要么新文件。"""
    d = os.path.dirname(path)
    tmp = os.path.join(d, f".tmp-{uuid.uuid4().hex}-{os.path.basename(path)}")
    fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
    try:
        if data:
            write_all(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.rename(tmp, path)
    _fsync_dir(d)


class CalibrationStore:
    """标定存储引擎。一个数据目录同一时间只允许一个服务进程打开。"""

    def __init__(
        self,
        data_dir: str,
        crash_hooks: Optional[dict[str, Callable[[], None]]] = None,
        journal_enabled: Optional[bool] = None,
    ):
        self.data_dir = os.path.abspath(data_dir)
        self.dir_current = os.path.join(self.data_dir, "current")
        self.dir_snapshot = os.path.join(self.data_dir, "snapshot")
        self.dir_segment = os.path.join(self.data_dir, "segment")
        self.dir_trash = os.path.join(self.data_dir, "trash")
        self.dir_history = os.path.join(self.data_dir, "history")
        for d in (
            self.data_dir,
            self.dir_current,
            self.dir_snapshot,
            self.dir_segment,
            self.dir_trash,
            self.dir_history,
        ):
            os.makedirs(d, exist_ok=True)

        self._lock = threading.RLock()
        # 独立于 segment 整理的回执历史：备份程序离线后仍可一次补取。
        # 默认关闭以保持纯标定库的原有空间语义；备份验收/生产备份可通过
        # HYDROCAL_BACKUP_JOURNAL=1 或 journal_enabled=True 开启。
        if journal_enabled is None:
            journal_enabled = os.environ.get(
                "HYDROCAL_BACKUP_JOURNAL", ""
            ).strip().lower() in {"1", "true", "yes", "on"}
        self.journal = (
            BackupJournal(self.dir_history)
            if journal_enabled
            else NullBackupJournal()
        )
        # 崩溃注入钩子（测试用）：
        #   after_segment  段落盘后、manifest 提交前 -> 整批缺席
        #   after_manifest manifest 改名后、回执前   -> 整批在场
        self._crash_hooks = crash_hooks or {}

        self._lock_path = os.path.join(self.data_dir, "LOCK")
        self._lock_fd = os.open(self._lock_path, os.O_CREAT | os.O_RDWR, 0o644)
        try:
            import fcntl

            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except ImportError:  # 平台兜底
            pass
        except BlockingIOError:
            raise StoreError(f"数据目录已被其他服务进程占用: {self.data_dir}")

        self._view: View
        self._snapshots: dict[str, View] = {}
        self._compact_running = False
        self._compact_generation = 0
        self._recover()

    # ------------------------------------------------------------------ 恢复

    def _recover(self) -> None:
        """启动恢复：只扫 manifest/snapshot 元数据，不扫块，保证冷启动快。"""
        # 1) 段目录里的临时段（kill 在段写一半）：直接判孤儿删除。
        for name in os.listdir(self.dir_segment):
            if name.startswith(".tmp-"):
                self._unlink_quiet(os.path.join(self.dir_segment, name))
        # current 目录里的临时 manifest：改名未发生 => 该批缺席，删掉。
        for name in os.listdir(self.dir_current):
            if name.startswith(".tmp-"):
                self._unlink_quiet(os.path.join(self.dir_current, name))
        for name in os.listdir(self.dir_snapshot):
            if name.startswith(".tmp-"):
                self._unlink_quiet(os.path.join(self.dir_snapshot, name))

        # 2) 重放 current manifests，epoch 最大者为当前版。
        current: Optional[View] = None
        for name in os.listdir(self.dir_current):
            if not name.endswith(".manifest.json"):
                continue
            view = self._load_view(os.path.join(self.dir_current, name))
            if current is None or view.epoch > current.epoch:
                current = view
        if current is None:
            current = self._write_initial_manifest()
        self._view = current

        # 3) 装载全部留版（只读 header，entries 全量但文件小）。
        self._snapshots = {}
        for name in os.listdir(self.dir_snapshot):
            if not name.endswith(".snapshot.json"):
                continue
            view = self._load_view(os.path.join(self.dir_snapshot, name))
            # 文件名与内部名必须一致
            self._snapshots[view.snapshot_name] = view  # type: ignore[attr-defined]

        # 4) 整理崩溃后的垃圾处理：trash 中最旧一代可安全清理，
        #    其余保留（两代延迟，保护崩溃瞬间可能仍在读的段）。
        gens = sorted(
            int(g) for g in os.listdir(self.dir_trash) if g.isdigit()
        )
        if gens:
            self._purge_trash_generation(gens[0])
        log_path = os.path.join(self.data_dir, "compact.log")
        if os.path.exists(log_path):
            with open(log_path, "r", encoding="utf-8") as f:
                try:
                    self._compact_generation = int((f.read().strip() or "0"))
                except ValueError:
                    self._compact_generation = 0

        # 5) 完整性校验：当前版与留版引用的每个块必须可读且哈希相符。
        #    只校验元数据引用集合，块按需打开（12 留版场景下去重后仅 ~64 段）。
        self._verify_references()

    def _write_initial_manifest(self) -> View:
        view = View(epoch=new_epoch(), token=new_token(), entries={})
        self._persist_manifest(view)
        return view

    def _load_view(self, path: str) -> View:
        with open(path, "rb") as f:
            doc = json.loads(f.read().decode("utf-8"))
        if doc.get("schema_version") != SCHEMA_VERSION:
            raise StoreError(f"不支持的存储格式版本: {path}")
        entries = {int(ch): BlockRef.from_json(ref) for ch, ref in doc["entries"].items()}
        return View(epoch=doc["epoch"], token=doc["token"], entries=entries,
                    snapshot_name=doc.get("snapshot_name"))

    def _verify_references(self) -> None:
        seen: set[str] = set()
        refs: list[BlockRef] = []
        for ref in self._view.entries.values():
            if ref.segment not in seen:
                seen.add(ref.segment)
                refs.append(ref)
        for snap in self._snapshots.values():
            for ref in snap.entries.values():
                if ref.segment not in seen:
                    seen.add(ref.segment)
                    refs.append(ref)
        for ref in refs:
            path = os.path.join(self.dir_segment, ref.segment)
            if not os.path.exists(path):
                raise StoreError(f"持久化数据缺失段文件: {ref.segment}")
            with open(path, "rb") as f:
                f.seek(ref.offset)
                blob = f.read(ref.length)
            if hashlib.sha256(blob).hexdigest() != ref.block_id:
                raise StoreError(f"段 {ref.segment} 偏移 {ref.offset} 校验失败")

    # ------------------------------------------------------------- 持久化原语

    def _persist_manifest(self, view: View, snapshot_name: Optional[str] = None) -> str:
        doc = {
            "schema_version": SCHEMA_VERSION,
            "epoch": view.epoch,
            "token": view.token,
            "entries": {str(ch): ref.to_json() for ch, ref in sorted(view.entries.items())},
        }
        if snapshot_name is not None:
            doc["snapshot_name"] = snapshot_name
            path = os.path.join(self.dir_snapshot, f"{snapshot_name}.snapshot.json")
        else:
            path = os.path.join(self.dir_current, f"{view.epoch}.manifest.json")
        atomic_write(path, json.dumps(doc, ensure_ascii=False).encode("utf-8"))
        return path

    @staticmethod
    def _unlink_quiet(path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass

    # ------------------------------------------------------------------ 读路径

    def current_view(self) -> View:
        """当前版不可变视图（无锁）。"""
        return self._view

    def snapshot_view(self, name: str) -> View:
        validate_snapshot_name(name)
        view = self._snapshots.get(name)
        if view is None:
            raise SnapshotNotFoundError(f"留版不存在: {name}")
        return view

    def list_snapshots(self) -> list[dict]:
        with self._lock:
            return [
                {
                    "name": name,
                    "epoch": view.epoch,
                    "blocks": len(view.entries),
                }
                for name, view in sorted(self._snapshots.items())
            ]

    def read_block(self, ref: BlockRef) -> bytes:
        """按不可变定位记录读取原始字节，并校验 SHA256。"""
        path = os.path.join(self.dir_segment, ref.segment)
        with open(path, "rb") as f:
            f.seek(ref.offset)
            blob = f.read(ref.length)
        if len(blob) != ref.length:
            raise StoreError(f"块读取长度不符: {ref.segment}@{ref.offset}")
        digest = hashlib.sha256(blob).hexdigest()
        if digest != ref.block_id:
            raise StoreError(f"块内容校验失败: {ref.segment}@{ref.offset}")
        return blob

    # ------------------------------------------------------------------ 批改

    def commit_batch(
        self,
        expected_token: str,
        items: list[tuple[int, Optional[bytes]]],
    ) -> View:
        """成批改写/撤下，整批原子生效。

        items: (通道号, 数据)；数据为 None 表示撤下该通道标定块。
        expected_token 必须等于提交前当前版凭据，否则整批拒绝。
        """
        if not isinstance(expected_token, str) or not expected_token:
            raise ConflictError("缺少当前版凭据")
        if not items:
            raise StoreError("空批次拒绝提交")
        if len(items) > MAX_CHANNELS:
            raise StoreError("单批通道数超限")

        with self._lock:
            base = self._view
            if expected_token != base.token:
                # 凭据对不上：当前版自客户端开始工作后已发生过变化，
                # 即使内容恰好相同也整批拒绝。
                raise ConflictError("当前版凭据已过期，整批拒绝")

            # 1) 校验全部输入（任何一项非法则整批不落任何东西）。
            norm: list[tuple[int, Optional[bytes]]] = []
            journal_items: list[dict] = []
            seen_ch: set[int] = set()
            for ch, data in items:
                ch = validate_channel(ch)
                if ch in seen_ch:
                    raise StoreError(f"批次内通道重复: {ch}")
                seen_ch.add(ch)
                if data is not None:
                    if not isinstance(data, (bytes, bytearray)):
                        raise StoreError(f"通道 {ch} 数据必须是字节串")
                    if len(data) != BLOCK_SIZE:
                        raise StoreError(
                            f"通道 {ch} 块大小必须为 {BLOCK_SIZE} 字节，实际 {len(data)}"
                        )
                    data = bytes(data)
                    journal_items.append({
                        "channel": ch,
                        "op": "put",
                        "length": BLOCK_SIZE,
                        "sha256": hashlib.sha256(data).hexdigest(),
                    })
                else:
                    journal_items.append({"channel": ch, "op": "delete"})
                norm.append((ch, data))

            journal_payload = b"".join(data for _ch, data in norm if data is not None)

            # 2) 新段顺序写入全部块，一次 fsync 保证段整体落盘。
            seg_id = uuid.uuid4().hex
            seg_name = f"{seg_id}.seg"
            seg_path = os.path.join(self.dir_segment, seg_name)
            new_refs: dict[int, BlockRef] = {}
            fd = os.open(seg_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
            try:
                offset = 0
                for ch, data in norm:
                    if data is None:
                        continue
                    block_id = hashlib.sha256(data).hexdigest()
                    write_all(fd, data)
                    new_refs[ch] = BlockRef(block_id, seg_name, offset, len(data))
                    offset += len(data)
                os.fsync(fd)
            finally:
                os.close(fd)

            hook = self._crash_hooks.get("after_segment")
            if hook is not None:
                hook()  # 测试：此刻 kill -> 重启后整批缺席（段为孤儿）

            # 3) 构造新视图并原子发布 manifest。
            entries = dict(base.entries)
            for ch, data in norm:
                if data is None:
                    entries.pop(ch, None)
                else:
                    entries[ch] = new_refs[ch]
            new_view = View(epoch=new_epoch(), token=new_token(), entries=entries)
            self._persist_manifest(new_view)

            hook = self._crash_hooks.get("after_manifest")
            if hook is not None:
                hook()  # 测试：此刻 kill -> 重启后整批在场且可读

            # 回执历史在 HTTP 响应发出前 fsync；备份程序稍后可一次补取。
            self.journal.append(
                "batch",
                payload=journal_payload,
                receipt_epoch=new_view.epoch,
                receipt_token=new_view.token,
                current_epoch=new_view.epoch,
                current_token=new_view.token,
                items=journal_items,
            )
            self._view = new_view
            return new_view

    # ------------------------------------------------------------------ 留版

    def create_snapshot(self, name: str) -> View:
        """给当前整套标定命名留版；留版内容永久不可变。"""
        validate_snapshot_name(name)
        with self._lock:
            if name in self._snapshots:
                raise SnapshotExistsError(f"留版名已存在: {name}")
            # 留版引用当前版同一份块定位，不复制字节。
            snap = View(epoch=new_epoch(), token=new_token(),
                        entries=dict(self._view.entries), snapshot_name=name)
            self._persist_manifest(snap, snapshot_name=name)
            self._snapshots[name] = snap
            self.journal.append(
                "snapshot",
                name=name,
                snapshot_epoch=snap.epoch,
                snapshot_token=snap.token,
                current_epoch=self._view.epoch,
                current_token=self._view.token,
                items=[],
            )
            return snap

    # ------------------------------------------------------------------ 恢复

    def restore_snapshot(self, name: str) -> View:
        """把任一留版恢复为当前标定，颁发全新当前版凭据。"""
        validate_snapshot_name(name)
        with self._lock:
            snap = self._snapshots.get(name)
            if snap is None:
                raise SnapshotNotFoundError(f"留版不存在: {name}")
            # 即使内容与当前完全相同，也产生新 epoch + 新 token，
            # 使旧凭据一律失效。
            new_view = View(
                epoch=new_epoch(),
                token=new_token(),
                entries=dict(snap.entries),
            )
            self._persist_manifest(new_view)
            self._view = new_view
            self.journal.append(
                "restore",
                name=name,
                receipt_epoch=new_view.epoch,
                receipt_token=new_view.token,
                current_epoch=new_view.epoch,
                current_token=new_view.token,
                items=[],
            )
            return new_view

    # ------------------------------------------------------------------ 整理

    def compact(self, progress: Optional[Callable[[str], None]] = None) -> dict:
        """后台整理：回收任何版本（当前+全部留版）都不再引用的段。

        分段加锁：只在拍快照和移动死段两个瞬间持锁，不搬活数据，
        因此整理进行中分析程序的留版读取不受阻塞，采集程序的批改
        最多排队一个很短的临界区即可拿到成功回执。
        """
        with self._lock:
            if self._compact_running:
                raise StoreError("已有整理在进行中")
            self._compact_running = True
        try:
            with self._lock:
                generation = self._compact_generation + 1
                self._compact_generation = generation
            atomic_write(
                os.path.join(self.data_dir, "compact.log"),
                str(generation).encode("utf-8"),
            )

            # 阶段 1：锁内拍引用快照，锁外做计算（计算无需持锁）。
            with self._lock:
                live_segments = {
                    ref.segment for ref in self._view.entries.values()
                }
                snapshot_snapshot = dict(self._snapshots)
                on_disk = {
                    n for n in os.listdir(self.dir_segment) if n.endswith(".seg")
                }
            for snap in snapshot_snapshot.values():
                for ref in snap.entries.values():
                    live_segments.add(ref.segment)
            dead = sorted(on_disk - live_segments)
            if progress:
                progress(f"活段 {len(live_segments)} / 磁盘段 {len(on_disk)}，"
                         f"待回收 {len(dead)}")

            # 阶段 2：锁内移动死段（rename 很快），锁外清理旧 trash。
            with self._lock:
                if dead:
                    trash_gen_dir = os.path.join(self.dir_trash, str(generation))
                    os.makedirs(trash_gen_dir, exist_ok=True)
                    _fsync_dir(self.dir_trash)
                    for name in dead:
                        # unlink/rename 后已打开的读 fd 在 Linux 上仍可读完；
                        # 链接保留在 trash 一代，崩溃重启后再清。
                        os.rename(
                            os.path.join(self.dir_segment, name),
                            os.path.join(trash_gen_dir, name),
                        )
                    _fsync_dir(self.dir_segment)
                    _fsync_dir(trash_gen_dir)

            for g in sorted(
                int(x) for x in os.listdir(self.dir_trash) if x.isdigit()
            ):
                if g < generation:
                    self._purge_trash_generation(g)

            if progress:
                progress("整理完成")
            compact_result = {
                "generation": generation,
                "live_segments": len(live_segments),
                "reclaimed_segments": len(dead),
            }
            self.journal.append(
                "compact",
                generation=generation,
                reclaimed_segments=len(dead),
                live_segments=len(live_segments),
                current_epoch=self._view.epoch,
                current_token=self._view.token,
                items=[],
            )
            return compact_result
        finally:
            with self._lock:
                self._compact_running = False

    def _purge_trash_generation(self, generation: int) -> None:
        gdir = os.path.join(self.dir_trash, str(generation))
        if not os.path.isdir(gdir):
            return
        for name in os.listdir(gdir):
            self._unlink_quiet(os.path.join(gdir, name))
        try:
            os.rmdir(gdir)
        except OSError:
            pass
        _fsync_dir(self.dir_trash)

    # ------------------------------------------------------------------ 统计

    def logical_size_bytes(self) -> int:
        """全部持久化文件的逻辑大小合计（st_size，非磁盘占用）。"""
        total = 0
        for root, _dirs, files in os.walk(self.data_dir):
            for name in files:
                try:
                    total += os.lstat(os.path.join(root, name)).st_size
                except FileNotFoundError:
                    pass
        return total

    def stats(self) -> dict:
        with self._lock:
            seg_count = sum(1 for n in os.listdir(self.dir_segment)
                            if n.endswith(".seg"))
            return {
                "epoch": self._view.epoch,
                "token": self._view.token,
                "current_blocks": len(self._view.entries),
                "snapshots": list(sorted(self._snapshots)),
                "segments": seg_count,
                "logical_size_bytes": self.logical_size_bytes(),
                "compact_running": self._compact_running,
            }

    def close(self) -> None:
        try:
            self.journal.close()
        except Exception:  # noqa: BLE001
            pass
        fd = getattr(self, "_lock_fd", -1)
        if fd < 0:
            return
        try:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_UN)
        except (ImportError, OSError):
            pass
        try:
            os.close(fd)
        except OSError:
            pass
        self._lock_fd = -1
