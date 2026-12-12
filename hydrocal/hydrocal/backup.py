"""HydroCal 全备 / 离线补档 / 任意回执点恢复。

本模块只依赖 Python 标准库。它定义两类可移植归档：

1. 全备目录 ``full/``：
   - ``manifest.json``：1024 个通道的顺序、SHA-256、偏移和源端凭据；
   - ``blocks.bin``：按通道顺序拼接的 1024 个 8 KiB 原始块（逻辑 8 MiB）。

2. 补档目录 ``supplemental/``：
   - ``MANIFEST.json``：事件索引；
   - ``events/<seq>.hbevent``：源端 ``history/journal.log`` 中一个不可变
     回执事件帧。批改帧携带本批全部 put 块；留版/恢复/整理只携带元数据。

源端存储引擎把每个已发布并即将回执的操作追加到独立 journal。后台整理只
回收 calibration segment，绝不删除 journal，因此备份程序离线期间即使源端
整理过、最后一批回执后被 SIGKILL，之后一次 catch-up 仍能取齐全部历史。

事件帧格式::

    b"HCBK" + uint32 BE header_len + uint32 BE payload_len
           + UTF-8 JSON header + raw payload

恢复时按事件序号前缀重放引用关系，可把空目录物化为任意一个批改或整版恢复
回执时刻的 HydroCal 数据目录；随后可直接用 HydroCal 服务打开并继续调校。
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import shutil
import struct
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Iterable

# 支持 `python3 -I /path/to/hydrocal/backup.py ...` 直接运行：
# 把包父目录加入 sys.path，随后才能 import hydrocal.client。
if __package__ in (None, ""):
    sys.path.insert(
        0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    )

BLOCK_SIZE = 8 * 1024
FULL_FORMAT = "hydrocal-full-backup/1"
SUPPLEMENT_FORMAT = "hydrocal-supplemental/1"
JOURNAL_FORMAT = "hydrocal-journal-event/1"
FRAME_MAGIC = b"HCBK"
FRAME_PREFIX = struct.Struct(">4sII")


# --------------------------------------------------------------------- 帧

def encode_frame(header: dict[str, Any], payload: bytes = b"") -> bytes:
    """编码一个带 JSON 头和原始负载的事件帧。"""
    header_bytes = json.dumps(
        header, ensure_ascii=False, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")
    if len(header_bytes) > 0xFFFFFFFF or len(payload) > 0xFFFFFFFF:
        raise ValueError("事件帧过大")
    return FRAME_PREFIX.pack(
        FRAME_MAGIC, len(header_bytes), len(payload)
    ) + header_bytes + payload


def iter_frames(data: bytes) -> Iterable[tuple[dict[str, Any], bytes]]:
    """顺序解析帧字节；调用方负责输入完整且来自可信备份。"""
    pos = 0
    while pos < len(data):
        if len(data) - pos < FRAME_PREFIX.size:
            raise ValueError("事件帧前缀被截断")
        magic, header_len, payload_len = FRAME_PREFIX.unpack_from(data, pos)
        if magic != FRAME_MAGIC:
            raise ValueError(f"事件帧魔数错误: {magic!r}")
        body_start = pos + FRAME_PREFIX.size
        header_end = body_start + header_len
        payload_end = header_end + payload_len
        if payload_end > len(data):
            raise ValueError("事件帧体被截断")
        header = json.loads(data[body_start:header_end].decode("utf-8"))
        payload = data[header_end:payload_end]
        yield header, payload
        pos = payload_end


def frame_size(header: dict[str, Any], payload: bytes = b"") -> int:
    return len(encode_frame(header, payload))


# ----------------------------------------------------------------- 源端日志

class BackupJournal:
    """只追加、逐帧 fsync 的操作历史；不受 segment compact 影响。"""

    def __init__(self, directory: str | os.PathLike[str]):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.path = self.dir / "journal.log"
        self._lock = threading.Lock()
        self._seq = 0

        if self.path.exists() and self.path.stat().st_size:
            with open(self.path, "rb") as f:
                data = f.read()
            for header, _payload in iter_frames(data):
                self._seq = max(self._seq, int(header["seq"]))

        self._fd = os.open(
            self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644
        )

    @property
    def seq(self) -> int:
        with self._lock:
            return self._seq

    def append(self, kind: str, *, payload: bytes = b"", **header: Any) -> dict[str, Any]:
        """追加一个已完成发布的回执事件，并在返回前落盘。"""
        with self._lock:
            self._seq += 1
            seq = self._seq
            event = {
                "format": JOURNAL_FORMAT,
                "seq": seq,
                "kind": kind,
                "ts_ns": time.time_ns(),
                "payload_length": len(payload),
                "payload_sha256": hashlib.sha256(payload).hexdigest(),
                **header,
            }
            frame = encode_frame(event, payload)
            view = memoryview(frame)
            while view:
                written = os.write(self._fd, view)
                if written <= 0:
                    raise OSError("journal 写入返回 0")
                view = view[written:]
            os.fsync(self._fd)
            return event

    def records_after(
        self, after_seq: int
    ) -> list[tuple[dict[str, Any], bytes]]:
        """返回序号严格大于 after_seq 的全部事件（一次补取使用）。"""
        with self._lock:
            if not self.path.exists():
                return []
            with open(self.path, "rb") as f:
                data = f.read()
        return [
            (header, payload)
            for header, payload in iter_frames(data)
            if int(header["seq"]) > int(after_seq)
        ]

    def close(self) -> None:
        fd = getattr(self, "_fd", -1)
        if fd >= 0:
            try:
                os.fsync(fd)
            except OSError:
                pass
            try:
                os.close(fd)
            except OSError:
                pass
            self._fd = -1


class NullBackupJournal:
    """未启用备份历史时的空实现，保持 Store 调用路径不变。"""

    seq = 0

    def append(self, kind: str, *, payload: bytes = b"", **header: Any) -> dict[str, Any]:
        return {"format": JOURNAL_FORMAT, "seq": 0, "kind": kind}

    def records_after(self, after_seq: int) -> list[tuple[dict[str, Any], bytes]]:
        return []

    def close(self) -> None:
        return None


# ------------------------------------------------------------- 归档工具

def directory_logical_size(path: str | os.PathLike[str]) -> int:
    """目录内所有普通文件的 st_size 合计（逻辑大小，非块分配占用）。"""
    total = 0
    root = Path(path)
    if not root.exists():
        return 0
    for item in root.rglob("*"):
        if item.is_file() or item.is_symlink():
            total += item.lstat().st_size
    return total


def _write_json_atomic(path: Path, doc: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".tmp-{uuid.uuid4().hex}-{path.name}")
    tmp.write_text(
        json.dumps(doc, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    os.replace(tmp, path)


def _load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _serialize_entries(entries: dict[int, dict[str, Any]]) -> dict[str, dict]:
    return {
        str(channel): {
            "block_id": ref["block_id"],
            "segment": ref["segment"],
            "offset": int(ref["offset"]),
            "length": int(ref["length"]),
        }
        for channel, ref in sorted(entries.items())
    }


# ------------------------------------------------------------- 备份程序 API

def backup_full(source_url: str, out_dir: str | os.PathLike[str],
                channels: list[int] | None = None) -> dict[str, Any]:
    """通过 HydroCal HTTP 接口做一次全备，写出可移植 full/ 目录。"""
    # 延迟导入，避免 hydrocal.store -> hydrocal.backup 的循环导入。
    from hydrocal.client import HydroCalClient

    channels = list(range(1024)) if channels is None else list(channels)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    client = HydroCalClient(source_url, timeout=60.0)

    current = client.current()
    # 全备期间源端空闲；coherent_sweep 仍按同一 epoch 整轮读取。
    sweep = client.coherent_sweep(channels)

    blocks_path = out / "blocks.bin"
    block_records: list[dict[str, Any]] = []
    with open(blocks_path, "wb") as f:
        for offset, channel in enumerate(channels):
            blob = sweep.get(channel)
            if blob is None:
                raise RuntimeError(f"全备缺少通道 {channel} 的块")
            if len(blob) != BLOCK_SIZE:
                raise RuntimeError(
                    f"通道 {channel} 块长度 {len(blob)} != {BLOCK_SIZE}"
                )
            digest = hashlib.sha256(blob).hexdigest()
            f.write(blob)
            block_records.append({
                "channel": int(channel),
                "offset": offset * BLOCK_SIZE,
                "length": BLOCK_SIZE,
                "sha256": digest,
            })

    state = client._request("GET", "/v1/backup/state")  # noqa: SLF001
    manifest = {
        "format": FULL_FORMAT,
        "created_unix_ns": time.time_ns(),
        "source_url": source_url,
        "schema_version": 1,
        "block_size": BLOCK_SIZE,
        "channel_count": len(channels),
        "channels": channels,
        "epoch": current["epoch"],
        "token": current["token"],
        "base_journal_seq": int(state["journal_seq"]),
        "blocks": block_records,
    }
    _write_json_atomic(out / "manifest.json", manifest)
    return manifest


def backup_catchup(source_url: str, full_dir: str | os.PathLike[str],
                   out_dir: str | os.PathLike[str]) -> dict[str, Any]:
    """备份程序重新上线后，一次拉取全备基点之后的全部 journal 事件。"""
    from hydrocal.client import HydroCalClient

    full_path = Path(full_dir)
    full = _load_json(full_path / "manifest.json")
    after_seq = int(full["base_journal_seq"])

    out = Path(out_dir)
    events_dir = out / "events"
    events_dir.mkdir(parents=True, exist_ok=True)
    client = HydroCalClient(source_url, timeout=60.0)

    body, _meta = client._request(  # noqa: SLF001
        "GET", f"/v1/backup/events?after={after_seq}", raw=True
    )
    records = list(iter_frames(body))
    index_events: list[dict[str, Any]] = []
    payload_bytes = 0

    for header, payload in records:
        seq = int(header["seq"])
        filename = f"{seq:06d}.hbevent"
        # 重新规范化编码；恢复端只依赖本归档，不依赖源 journal 的字节布局。
        frame = encode_frame(header, payload)
        (events_dir / filename).write_bytes(frame)
        payload_bytes += len(payload)
        index_events.append({
            "seq": seq,
            "kind": header["kind"],
            "frame_file": f"events/{filename}",
            "frame_size": len(frame),
            "payload_length": len(payload),
            "payload_sha256": header.get("payload_sha256"),
            "name": header.get("name"),
            "receipt_epoch": header.get("receipt_epoch"),
            "receipt_token": header.get("receipt_token"),
            "snapshot_epoch": header.get("snapshot_epoch"),
            "snapshot_token": header.get("snapshot_token"),
            "items": header.get("items", []),
        })

    if not index_events:
        latest = after_seq
    else:
        latest = max(int(e["seq"]) for e in index_events)

    manifest = {
        "format": SUPPLEMENT_FORMAT,
        "created_unix_ns": time.time_ns(),
        "full_dir": str(full_path),
        "base_journal_seq": after_seq,
        "latest_journal_seq": latest,
        "event_count": len(index_events),
        "payload_bytes": payload_bytes,
        "events": index_events,
    }
    _write_json_atomic(out / "MANIFEST.json", manifest)
    return manifest


def materialize_point(
    full_dir: str | os.PathLike[str],
    supplement_dir: str | os.PathLike[str],
    target_seq: int,
    out_dir: str | os.PathLike[str],
) -> dict[str, Any]:
    """从全备+补档把空目录物化到 target_seq 对应的回执点。

    target_seq 必须是 ``batch`` 或 ``restore`` 事件（题目要求的任一批改或
    整版恢复回执）。物化结果是标准 HydroCal 数据目录，可直接由服务打开。
    """
    full_path = Path(full_dir)
    supp_path = Path(supplement_dir)
    out = Path(out_dir)
    target_seq = int(target_seq)

    full = _load_json(full_path / "manifest.json")
    supp = _load_json(supp_path / "MANIFEST.json")

    if out.exists():
        shutil.rmtree(out)
    for sub in ("current", "snapshot", "segment", "trash"):
        (out / sub).mkdir(parents=True, exist_ok=True)

    expected_full_bytes = int(full["channel_count"]) * int(full["block_size"])
    full_blocks = full_path / "blocks.bin"
    if full_blocks.stat().st_size != expected_full_bytes:
        raise RuntimeError("全备 blocks.bin 逻辑大小与 manifest 不符")

    # 1) 全备作为一个不可变 HydroCal segment 铺底；通道顺序即偏移顺序。
    full_segment = f"full-{uuid.uuid4().hex}.seg"
    shutil.copyfile(full_blocks, out / "segment" / full_segment)
    entries: dict[int, dict[str, Any]] = {}
    for rec in full["blocks"]:
        ch = int(rec["channel"])
        entries[ch] = {
            "block_id": rec["sha256"],
            "segment": full_segment,
            "offset": int(rec["offset"]),
            "length": int(rec["length"]),
        }

    base_epoch = str(full["epoch"])
    base_doc = {
        "schema_version": 1,
        "epoch": base_epoch,
        "token": str(full["token"]),
        "entries": _serialize_entries(entries),
    }
    _write_json_atomic(
        out / "current" / f"{_safe_filename(base_epoch)}.manifest.json", base_doc
    )

    # 2) 按序号重放补档前缀。留版事件物化不可变 snapshot 文件；恢复切换引用。
    snapshot_entries: dict[str, dict[int, dict[str, Any]]] = {}
    target_header: dict[str, Any] | None = None
    target_doc: dict[str, Any] | None = None
    reached = False

    for event_index in supp["events"]:
        seq = int(event_index["seq"])
        frame_path = supp_path / event_index["frame_file"]
        with open(frame_path, "rb") as f:
            frame_data = f.read()
        header, payload = next(iter_frames(frame_data))
        if int(header["seq"]) != seq:
            raise RuntimeError(f"补档索引与帧序号不一致: {seq} != {header['seq']}")

        kind = header["kind"]

        if kind == "batch":
            segment_name = f"event-{seq:06d}.seg"
            (out / "segment" / segment_name).write_bytes(payload)
            cursor = 0
            put_count = 0
            for item in header.get("items", []):
                ch = int(item["channel"])
                op = item["op"]
                if op == "put":
                    length = int(item.get("length", BLOCK_SIZE))
                    blob = payload[cursor:cursor + length]
                    if len(blob) != length:
                        raise RuntimeError(f"事件 {seq} 通道 {ch} 负载截断")
                    actual_sha = hashlib.sha256(blob).hexdigest()
                    if actual_sha != item["sha256"]:
                        raise RuntimeError(
                            f"事件 {seq} 通道 {ch} SHA-256 校验失败"
                        )
                    entries[ch] = {
                        "block_id": item["sha256"],
                        "segment": segment_name,
                        "offset": cursor,
                        "length": length,
                    }
                    cursor += length
                    put_count += 1
                elif op == "delete":
                    entries.pop(ch, None)
                else:
                    raise RuntimeError(f"未知事件操作: {op}")
            if cursor != len(payload):
                raise RuntimeError(f"事件 {seq} 负载长度不匹配")
            if put_count and header.get("payload_sha256"):
                if hashlib.sha256(payload).hexdigest() != header["payload_sha256"]:
                    raise RuntimeError(f"事件 {seq} 整帧负载 SHA-256 失败")

            if seq == target_seq:
                target_header = header
                target_doc = {
                    "schema_version": 1,
                    "epoch": header["receipt_epoch"],
                    "token": header["receipt_token"],
                    "entries": _serialize_entries(entries),
                }
                reached = True
                break

        elif kind == "snapshot":
            name = str(header["name"])
            if not name or name in snapshot_entries:
                raise RuntimeError(f"补档中留版事件异常或重名: {name}")
            snapshot_entries[name] = copy.deepcopy(entries)
            snap_doc = {
                "schema_version": 1,
                "epoch": header["snapshot_epoch"],
                "token": header["snapshot_token"],
                "entries": _serialize_entries(entries),
                "snapshot_name": name,
            }
            _write_json_atomic(
                out / "snapshot" / f"{_safe_filename(name)}.snapshot.json", snap_doc
            )

        elif kind == "restore":
            name = str(header["name"])
            if name not in snapshot_entries:
                raise RuntimeError(f"恢复事件 {seq} 引用了补档中不存在的留版 {name}")
            entries = copy.deepcopy(snapshot_entries[name])
            if seq == target_seq:
                target_header = header
                target_doc = {
                    "schema_version": 1,
                    "epoch": header["receipt_epoch"],
                    "token": header["receipt_token"],
                    "entries": _serialize_entries(entries),
                }
                reached = True
                break

        elif kind == "compact":
            # 整理不改变逻辑视图；恢复点只需忽略其标记。
            continue
        else:
            raise RuntimeError(f"未知补档事件类型: {kind}")

    if not reached or target_doc is None or target_header is None:
        raise RuntimeError(f"补档中找不到回执点 seq={target_seq}")

    target_epoch = str(target_doc["epoch"])
    _write_json_atomic(
        out / "current" / f"{_safe_filename(target_epoch)}.manifest.json", target_doc
    )

    return {
        "target_seq": target_seq,
        "target_kind": target_header["kind"],
        "epoch": target_epoch,
        "token": str(target_doc["token"]),
        "snapshots": sorted(snapshot_entries.keys()),
        "data_dir": str(out),
    }


def _safe_filename(name: str) -> str:
    # HydroCal 自己的 epoch/token/留版名均已限定字符；这里再做防御。
    return "".join(c if c.isalnum() or c in ".-_" else "_" for c in str(name))


# --------------------------------------------------------------------- CLI

def _print_json(obj: dict[str, Any]) -> None:
    print(json.dumps(obj, ensure_ascii=False, sort_keys=True))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="HydroCal 全备/补档/恢复工具")
    sub = parser.add_subparsers(dest="command", required=True)

    p_full = sub.add_parser("full", help="从运行中的 HydroCal 做全备")
    p_full.add_argument("--source-url", required=True)
    p_full.add_argument("--out", required=True)

    p_cat = sub.add_parser("catchup", help="一次拉取全备后的全部离线事件")
    p_cat.add_argument("--source-url", required=True)
    p_cat.add_argument("--full", required=True)
    p_cat.add_argument("--out", required=True)

    p_restore = sub.add_parser("restore-point", help="把全备+补档物化到指定 seq")
    p_restore.add_argument("--full", required=True)
    p_restore.add_argument("--supplemental", required=True)
    p_restore.add_argument("--seq", type=int, required=True)
    p_restore.add_argument("--out", required=True)

    args = parser.parse_args(argv)
    try:
        if args.command == "full":
            manifest = backup_full(args.source_url, args.out)
            _print_json({
                "ok": True,
                "command": "full",
                "out": args.out,
                "channels": manifest["channel_count"],
                "base_journal_seq": manifest["base_journal_seq"],
                "full_logical_bytes": directory_logical_size(args.out),
            })
        elif args.command == "catchup":
            manifest = backup_catchup(args.source_url, args.full, args.out)
            _print_json({
                "ok": True,
                "command": "catchup",
                "out": args.out,
                "event_count": manifest["event_count"],
                "latest_journal_seq": manifest["latest_journal_seq"],
                "payload_bytes": manifest["payload_bytes"],
                "supplemental_logical_bytes": directory_logical_size(args.out),
            })
        elif args.command == "restore-point":
            result = materialize_point(
                args.full, args.supplemental, args.seq, args.out
            )
            result["ok"] = True
            _print_json(result)
        return 0
    except Exception as exc:  # noqa: BLE001
        _print_json({"ok": False, "error": f"{type(exc).__name__}: {exc}"})
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
