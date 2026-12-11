"""HTTP 客户端，供独立运行的采集程序/分析程序直接 import 使用。

仅依赖标准库。示例::

    from hydrocal.client import HydroCalClient

    c = HydroCalClient("http://127.0.0.1:8721")
    cur = c.current()                       # 拿到当前版凭据
    c.commit_batch(cur["token"], [(3, blob), (4, None)])  # 批改/撤下
    c.create_snapshot("exp-2026-12-v1")     # 留版
    data = c.read_block(3)                  # 读当前版原始字节
    data = c.read_block(3, snapshot="v1")   # 读留版原始字节
    c.restore_snapshot("v1")                # 恢复，取得新凭据
"""

from __future__ import annotations

import hashlib
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Optional

from .store import BLOCK_SIZE


class HydroCalError(RuntimeError):
    def __init__(self, status: int, message: str):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.message = message


class HydroCalClient:
    def __init__(self, base_url: str, timeout: float = 30.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    # ------------------------------------------------------------- 基础操作

    def _request(self, method: str, path: str, data: Optional[bytes] = None,
                 headers: Optional[dict] = None, raw: bool = False):
        req = urllib.request.Request(
            self.base_url + path, data=data, method=method,
            headers=headers or {},
        )
        try:
            resp = urllib.request.urlopen(req, timeout=self.timeout)
        except urllib.error.HTTPError as e:
            try:
                payload = json.loads(e.read().decode("utf-8"))
                raise HydroCalError(e.code, payload.get("error", str(e))) from None
            except (ValueError, UnicodeDecodeError):
                raise HydroCalError(e.code, str(e)) from None
        body = resp.read()
        if raw:
            meta = {k.lower(): v for k, v in resp.headers.items()}
            return body, meta
        return json.loads(body.decode("utf-8"))

    def health(self) -> dict:
        return self._request("GET", "/health")

    def current(self) -> dict:
        """返回 {epoch, token, blocks}。"""
        return self._request("GET", "/v1/current")

    def stats(self) -> dict:
        return self._request("GET", "/v1/stats")

    def list_snapshots(self) -> dict:
        return self._request("GET", "/v1/snapshots")

    # ------------------------------------------------------------- 批改

    def commit_batch(self, expected_token: str,
                     items: list[tuple[int, Optional[bytes]]]) -> dict:
        """成批提交。item=(通道, 字节) 替换；(通道, None) 撤下。整批原子。"""
        if not items:
            raise ValueError("空批次")
        header_items = []
        blobs = []
        for ch, data in items:
            if data is None:
                header_items.append({"channel": ch, "op": "delete"})
            else:
                if len(data) != BLOCK_SIZE:
                    raise ValueError(f"通道 {ch} 块必须为 {BLOCK_SIZE} 字节")
                header_items.append({
                    "channel": ch,
                    "op": "put",
                    "length": BLOCK_SIZE,
                    "sha256": hashlib.sha256(data).hexdigest(),
                })
                blobs.append(data)
        header = json.dumps({"items": header_items}, ensure_ascii=False).encode("utf-8")
        body = len(header).to_bytes(4, "big") + header + b"".join(blobs)
        return self._request("POST", "/v1/batches", data=body, headers={
            "Content-Type": "application/hydrocal-batch",
            "X-Expected-Token": expected_token,
        })

    # ------------------------------------------------------------- 留版/恢复

    def create_snapshot(self, name: str) -> dict:
        return self._request(
            "POST", "/v1/snapshots",
            data=json.dumps({"name": name}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )

    def restore_snapshot(self, name: str) -> dict:
        return self._request(
            "POST",
            f"/v1/snapshots/{urllib.parse.quote(name, safe='')}/restore",
            data=b"{}",
            headers={"Content-Type": "application/json"},
        )

    # ------------------------------------------------------------- 读

    def read_block(self, channel: int, snapshot: Optional[str] = None,
                   epoch: Optional[str] = None):
        """返回 (原始字节, 响应头dict)。无块抛 HydroCalError(404)。

        epoch 仅用于当前版整轮一致性读取：带上开始时的 epoch，
        版本变化时服务端返回 409，调用方应整轮重试。
        """
        view = "current" if snapshot is None else (
            "snapshot:" + urllib.parse.quote(snapshot, safe=""))
        path = f"/v1/channels/{channel}/block?view={view}"
        if snapshot is None and epoch is not None:
            path += f"&epoch={urllib.parse.quote(epoch, safe='')}"
        return self._request("GET", path, raw=True)

    def read_block_or_none(self, channel: int, snapshot: Optional[str] = None,
                           epoch: Optional[str] = None):
        """确认通道没有标定块时返回 None，而不是抛异常。"""
        try:
            return self.read_block(channel, snapshot=snapshot, epoch=epoch)
        except HydroCalError as e:
            if e.status == 404:
                return None
            raise

    def coherent_sweep(self, channels: list[int],
                       snapshot: Optional[str] = None,
                       max_retries: int = 100) -> dict:
        """对一组通道做整轮一致性读取，返回 {通道: 字节或 None}。

        当前版读取全程锁定同一个 epoch，遇 409 整轮重试；
        留版读取天然不可变，不会发生重试。
        """
        for _ in range(max_retries):
            epoch = None if snapshot is not None else self.current()["epoch"]
            try:
                result = {}
                for ch in channels:
                    got = self.read_block_or_none(ch, snapshot=snapshot, epoch=epoch)
                    result[ch] = None if got is None else got[0]
                return result
            except HydroCalError as e:
                if e.status == 409:
                    continue
                raise
        raise HydroCalError(409, "整轮一致性读取重试次数耗尽")

    # ------------------------------------------------------------- 整理/关闭

    def compact(self, wait: bool = True) -> dict:
        return self._request(
            "POST", "/v1/compact",
            data=json.dumps({"wait": wait}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )

    def shutdown(self) -> dict:
        return self._request("POST", "/shutdown", data=b"{}",
                             headers={"Content-Type": "application/json"})
