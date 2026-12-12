"""HTTP 接口层：仅依赖标准库，绑定 localhost，线程化处理。

接口约定见 README.md。写批采用「JSON 头 + 原始字节体」自定帧：

    请求头:
      Content-Type: application/hydrocal-batch
      X-Expected-Token: <当前版凭据>
    请求体:
      前 4 字节大端无符号整数 = JSON 头长度 N
      接下来 N 字节 = UTF-8 JSON 头:
        {"items": [{"channel": 3, "op": "put", "length": 8192, "sha256": "..."},
                   {"channel": 4, "op": "delete"}]}
      其余字节 = 各 put 块按头中顺序拼接的原始字节（每块恰好 8192）

读单通道原始字节:
    GET /v1/channels/<ch>/block?view=current|snapshot:<name>
    有块: 200，响应头 X-Epoch/X-Token/X-Block-Sha256，体为原始字节
    无块: 404 JSON
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs, unquote

from .backup import encode_frame
from .store import (
    BLOCK_SIZE,
    CalibrationStore,
    ConflictError,
    SnapshotExistsError,
    SnapshotNotFoundError,
    StoreError,
    validate_channel,
    validate_snapshot_name,
)

log = logging.getLogger("hydrocal.server")


class _Handler(BaseHTTPRequestHandler):
    server_version = "HydroCal/1.0"
    protocol_version = "HTTP/1.1"
    timeout = 30  # 套接字读写超时，防止异常客户端长期占用线程

    # 由 ThreadingHTTPServer 注入
    store: CalibrationStore

    def log_message(self, fmt, *args):  # 静默默认访问日志，走 logging
        log.debug("%s - %s", self.address_string(), fmt % args)

    # ---------------------------------------------------------- 工具方法

    def _json_error(self, code: int, message: str, **extra) -> None:
        body = json.dumps({"error": message, **extra}, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _json_ok(self, obj: dict, code: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_exact(self, n: int) -> bytes:
        chunks = []
        remain = n
        while remain > 0:
            chunk = self.rfile.read(min(remain, 1 << 20))
            if not chunk:
                raise StoreError("请求体提前结束")
            chunks.append(chunk)
            remain -= len(chunk)
        return b"".join(chunks)

    @staticmethod
    def _int_field(raw, field: str) -> int:
        try:
            return int(raw)
        except (TypeError, ValueError):
            raise StoreError(f"字段 {field} 必须是整数，实际 {raw!r}")

    def _resolve_view(self, qs: dict[str, list[str]]):
        spec = (qs.get("view", ["current"])[0])
        if spec == "current":
            return self.store.current_view(), "current"
        if spec.startswith("snapshot:"):
            name = spec.split(":", 1)[1]
            return self.store.snapshot_view(name), spec
        raise StoreError(f"未知 view 取值: {spec}")

    def _handle_backup_events(self, qs: dict[str, list[str]]) -> None:
        """一次性导出 after_seq 之后的全部回执事件帧（备份补取）。"""
        try:
            after_seq = int(qs.get("after", ["0"])[0])
        except (TypeError, ValueError) as e:
            raise StoreError("after 必须是整数序号") from e
        records = self.store.journal.records_after(after_seq)
        body = b"".join(encode_frame(header, payload)
                         for header, payload in records)
        self.send_response(200)
        self.send_header("Content-Type", "application/hydrocal-backup-events")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    # ---------------------------------------------------------- 路由

    def do_GET(self) -> None:  # noqa: N802
        try:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_qs(parsed.query)
            if path == "/health":
                self._json_ok({"status": "ok"})
            elif path == "/v1/current":
                v = self.store.current_view()
                self._json_ok({"epoch": v.epoch, "token": v.token,
                               "blocks": len(v.entries)})
            elif path == "/v1/snapshots":
                self._json_ok({"snapshots": self.store.list_snapshots()})
            elif path == "/v1/stats":
                self._json_ok(self.store.stats())
            elif path == "/v1/backup/state":
                self._json_ok({"journal_seq": self.store.journal.seq})
            elif path == "/v1/backup/events":
                self._handle_backup_events(qs)
            elif path.startswith("/v1/channels/") and path.endswith("/block"):
                self._handle_read_block(path, qs)
            else:
                self._json_error(404, "未知接口")
        except SnapshotNotFoundError as e:
            self._json_error(404, str(e))
        except StoreError as e:
            self._json_error(400, str(e))
        except Exception:
            log.exception("GET 处理失败")
            self._json_error(500, "服务内部错误")

    def do_POST(self) -> None:  # noqa: N802
        try:
            path = urlparse(self.path).path
            if path == "/v1/batches":
                self._handle_batch()
            elif path == "/v1/snapshots":
                self._handle_create_snapshot()
            elif path.startswith("/v1/snapshots/") and path.endswith("/restore"):
                name = unquote(path[len("/v1/snapshots/"): -len("/restore")])
                self._handle_restore(name)
            elif path == "/v1/compact":
                self._handle_compact()
            elif path == "/shutdown":
                self._json_ok({"status": "shutting_down"})
                threading.Thread(target=self.server.shutdown, daemon=True).start()
            else:
                self._json_error(404, "未知接口")
        except ConflictError as e:
            self._json_error(409, str(e))
        except SnapshotExistsError as e:
            self._json_error(409, str(e))
        except SnapshotNotFoundError as e:
            self._json_error(404, str(e))
        except StoreError as e:
            self._json_error(400, str(e))
        except Exception:
            log.exception("POST 处理失败")
            self._json_error(500, "服务内部错误")

    # ---------------------------------------------------------- 读块

    def _handle_read_block(self, path: str, qs) -> None:
        ch_str = path[len("/v1/channels/"): -len("/block")]
        ch = validate_channel(self._int_field(ch_str, "channel"))
        view, spec = self._resolve_view(qs)
        # 当前版整 Sweep 一致性：客户端带上开始读取时的 epoch，
        # 中途若发生批改/恢复，统一 409，由客户端整轮重试，
        # 保证拿到的整套结果全部属于同一个版本。留版不可变，无需校验。
        if spec == "current" and "epoch" in qs:
            wanted = qs["epoch"][0]
            if wanted != view.epoch:
                self._json_error(409, "当前版在整轮读取期间发生变化，请整轮重试",
                                 channel=ch, view=spec,
                                 expected_epoch=wanted, actual_epoch=view.epoch)
                return
        ref = view.ref(ch)
        if ref is None:
            self._json_error(404, f"视图 {spec} 通道 {ch} 没有标定块",
                             channel=ch, view=spec)
            return
        data = self.store.read_block(ref)
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Epoch", view.epoch)
        self.send_header("X-Token", view.token)
        self.send_header("X-Block-Sha256", ref.block_id)
        self.end_headers()
        self.wfile.write(data)

    # ---------------------------------------------------------- 批改

    def _handle_batch(self) -> None:
        ctype = self.headers.get("Content-Type", "")
        if ctype != "application/hydrocal-batch":
            raise StoreError("Content-Type 必须是 application/hydrocal-batch")
        token = self.headers.get("X-Expected-Token", "")
        length = self._int_field(self.headers.get("Content-Length", "0"),
                                 "Content-Length")
        if length < 4:
            raise StoreError("请求体过短")

        header_len = int.from_bytes(self._read_exact(4), "big")
        if header_len <= 0 or header_len > 16 * 1024 * 1024:
            raise StoreError("JSON 头长度非法")
        try:
            header = json.loads(self._read_exact(header_len).decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as e:
            raise StoreError(f"JSON 头解析失败: {e}")
        items_spec = header.get("items")
        if not isinstance(items_spec, list):
            raise StoreError("头字段 items 必须是数组")

        items = []
        for it in items_spec:
            if not isinstance(it, dict) or "channel" not in it:
                raise StoreError(f"items 元素必须含 channel 字段: {it!r}")
            ch = validate_channel(self._int_field(it["channel"], "channel"))
            op = it.get("op")
            if op == "put":
                ln = self._int_field(it.get("length", BLOCK_SIZE), "length")
                if ln != BLOCK_SIZE:
                    raise StoreError(f"通道 {ch} 块长度必须为 {BLOCK_SIZE}")
                sha = it.get("sha256")
                if sha is not None and (not isinstance(sha, str) or len(sha) != 64):
                    raise StoreError(f"通道 {ch} sha256 字段非法")
                items.append((ch, b"__PENDING__", sha))
            elif op == "delete":
                items.append((ch, None, None))
            else:
                raise StoreError(f"通道 {ch} op 非法: {op!r}")

        # 按顺序消费原始字节，保持批次内通道顺序
        resolved: list[tuple[int, bytes | None]] = []
        consumed = 4 + header_len

        for ch, marker, sha in items:
            if marker is None:
                resolved.append((ch, None))  # delete
                continue
            blob = self._read_exact(BLOCK_SIZE)
            consumed += BLOCK_SIZE
            if sha:
                actual = hashlib.sha256(blob).hexdigest()
                if actual != sha:
                    raise StoreError(f"通道 {ch} sha256 不符: 期望 {sha} 实际 {actual}")
            resolved.append((ch, blob))
        # 请求体声明长度必须与帧完全一致，避免污染同一连接上的下一请求
        if consumed != length:
            raise StoreError(
                f"请求体长度不符：帧消费 {consumed} 字节，Content-Length {length}")

        view = self.store.commit_batch(token, resolved)
        self._json_ok({
            "status": "committed",
            "epoch": view.epoch,
            "token": view.token,
            "blocks": len(view.entries),
        })

    # ---------------------------------------------------------- 留版/恢复

    def _handle_create_snapshot(self) -> None:
        length = self._int_field(self.headers.get("Content-Length", "0"),
                                 "Content-Length")
        body = self._read_exact(length) if length else b"{}"
        try:
            payload = json.loads(body.decode("utf-8") or "{}")
        except (ValueError, UnicodeDecodeError) as e:
            raise StoreError(f"请求体 JSON 解析失败: {e}")
        if not isinstance(payload, dict):
            raise StoreError("请求体必须是 JSON 对象")
        name = validate_snapshot_name(str(payload.get("name", "")))
        view = self.store.create_snapshot(name)
        self._json_ok({
            "status": "snapshot_created",
            "name": name,
            "epoch": view.epoch,
            "blocks": len(view.entries),
        }, code=201)

    def _handle_restore(self, name: str) -> None:
        validate_snapshot_name(name)
        view = self.store.restore_snapshot(name)
        self._json_ok({
            "status": "restored",
            "name": name,
            "epoch": view.epoch,
            "token": view.token,
            "blocks": len(view.entries),
        })

    # ---------------------------------------------------------- 整理

    def _handle_compact(self) -> None:
        length = self._int_field(self.headers.get("Content-Length", "0"),
                                 "Content-Length")
        body = self._read_exact(length) if length else b"{}"
        try:
            payload = json.loads(body.decode("utf-8") or "{}")
        except (ValueError, UnicodeDecodeError) as e:
            raise StoreError(f"请求体 JSON 解析失败: {e}")
        if not isinstance(payload, dict):
            raise StoreError("请求体必须是 JSON 对象")
        wait = bool(payload.get("wait", True))
        done = threading.Event()
        result: dict = {}
        err: list[Exception] = []

        def runner():
            try:
                result.update(self.store.compact(
                    progress=lambda m: log.info("compact: %s", m)))
            except Exception as e:  # noqa: BLE001
                err.append(e)
            finally:
                done.set()

        threading.Thread(target=runner, daemon=True).start()
        if wait:
            done.wait()
            if err:
                raise err[0]
            self._json_ok({"status": "completed", **result})
        else:
            self._json_ok({"status": "started"})


def build_server(data_dir: str, host: str = "127.0.0.1", port: int = 0,
                 crash_hooks=None) -> tuple[ThreadingHTTPServer, CalibrationStore]:
    store = CalibrationStore(data_dir, crash_hooks=crash_hooks)
    handler = _Handler
    handler.store = store  # 类属性注入（单 store 实例）
    httpd = ThreadingHTTPServer((host, port), handler)
    # 服务关闭时不等待在途请求线程，避免 shutdown 挂住
    httpd.daemon_threads = True
    httpd.store = store  # type: ignore[attr-defined]
    return httpd, store


def serve(data_dir: str, host: str = "127.0.0.1", port: int = 0,
          crash_hooks=None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    # 回放测试用崩溃注入：HYDROCAL_CRASH_HOOK=after_segment|after_manifest
    # 生产环境不设置该环境变量即可，钩子永不触发。
    if crash_hooks is None:
        hook_name = os.environ.get("HYDROCAL_CRASH_HOOK", "")
        if hook_name in ("after_segment", "after_manifest"):
            def _die():
                log.error("崩溃注入触发（%s），立即异常退出，不发任何回执", hook_name)
                os._exit(99)

            crash_hooks = {hook_name: _die}
    httpd, store = build_server(data_dir, host, port, crash_hooks)
    actual_host, actual_port = httpd.server_address
    log.info("HydroCal 服务启动: http://%s:%s 数据目录=%s",
             actual_host, actual_port, os.path.abspath(data_dir))
    print(f"HYDROCAL_LISTEN {actual_host} {actual_port}", flush=True)

    # SIGTERM/SIGINT 都走正常关闭路径（flush 日志、释放锁）
    import signal

    def _graceful(_signum, _frame):
        log.info("收到信号 %s，开始正常关闭", _signum)
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _graceful)
        except (ValueError, OSError):
            pass

    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()
        store.close()
        log.info("HydroCal 服务已正常关闭")
    return 0
