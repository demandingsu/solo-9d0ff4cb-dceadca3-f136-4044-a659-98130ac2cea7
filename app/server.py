# -*- coding: utf-8 -*-
"""
采样台波形档案室 HTTP 服务（仅依赖 Python 标准库）。

接口：
    GET  /                          单页前端
    GET  /api/overview              概览（含 WAL 占用、回收状态）
    POST /api/upload                multipart 上传波形（字段 batch, revision, file）
    GET  /api/waveforms             全部波形帧
    GET  /api/batches               按批号+版次汇总（含 need_resubmit 补交标记）
    GET  /api/receipts              回执清单
    POST /api/receipts              录入回执（JSON: batch/revision/sha256/archive_id）
    GET  /api/events                回收与封段事件
    GET  /api/reclaim               最近回收任务状态
    POST /api/reclaim               发起回收（后台线程执行，立即返回 job）
    GET  /api/download/<entry_id>   下载波形正文（已回收则 410）
"""

from __future__ import annotations

import json
import os
import re
import shutil
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from .store import BodyReclaimed, ReclaimRunning, Store

MAX_UPLOAD_BYTES = int(os.environ.get("MAX_UPLOAD_BYTES", 512 * 1024 * 1024))
SAFE_TOKEN = re.compile(r"^[A-Za-z0-9_.\-/]{1,128}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".svg": "image/svg+xml",
    ".ico": "image/x-icon",
}


# ---------------------------------------------------------------- multipart 解析

class MultipartError(Exception):
    pass


def parse_multipart(rfile, content_length: int, boundary: str,
                    max_bytes: int) -> dict:
    """
    解析 multipart/form-data。

    按 Content-Length 定长读取后用边界字节序列切片，二进制波形中的
    换行/任意字节都不会破坏解析；边界本身由客户端保证在正文中不出现。
    返回 {字段名: 字符串 或 {"filename":..., "content_type":..., "data": bytes}}。
    """
    if content_length <= 0:
        raise MultipartError("请求体为空")
    if content_length > max_bytes:
        raise MultipartError("上传体超过上限 %d 字节" % max_bytes)

    body = rfile.read(content_length)
    if len(body) != content_length:
        raise MultipartError("请求体不完整（期望 %d 字节，实得 %d）"
                             % (content_length, len(body)))

    delim = b"--" + boundary.encode("latin-1")
    fields: dict = {}
    # split 后：首段为前导（通常为空），末段为结束标记 "--\r\n"
    parts = body.split(delim)
    if len(parts) < 3 or not parts[-1].strip(b"\r\n").startswith(b"--"):
        raise MultipartError("multipart 结束边界不正确")

    for chunk in parts[1:-1]:
        # 每段形如 b"\r\n头...\r\n\r\n正文\r\n"
        if chunk.startswith(b"\r\n"):
            chunk = chunk[2:]
        sep = chunk.find(b"\r\n\r\n")
        if sep < 0:
            raise MultipartError("multipart 分片头不完整")
        header_blob = chunk[:sep].decode("latin-1")
        data = chunk[sep + 4:]
        if data.endswith(b"\r\n"):
            data = data[:-2]

        field_name = None
        filename = None
        content_type = "application/octet-stream"
        for hline in header_blob.splitlines():
            low = hline.lower()
            if low.startswith("content-disposition:"):
                for part in hline.split(";")[1:]:
                    part = part.strip()
                    if part.startswith("name="):
                        field_name = part[5:].strip('"')
                    elif part.startswith("filename="):
                        filename = part[9:].strip('"')
            elif low.startswith("content-type:"):
                content_type = hline.split(":", 1)[1].strip()
        if not field_name:
            raise MultipartError("multipart 分片缺少 name")
        if len(data) > max_bytes:
            raise MultipartError("分片超过大小上限")

        if filename is not None:
            fields[field_name] = {
                "filename": os.path.basename(filename),
                "content_type": content_type,
                "data": data,
            }
        else:
            fields[field_name] = data.decode("utf-8", errors="replace")
    return fields


# ---------------------------------------------------------------- 回收后台线程

class ReclaimWorker(threading.Thread):
    def __init__(self, store: Store):
        super().__init__(name="reclaim-worker", daemon=True)
        self.store = store

    def run(self) -> None:
        try:
            plan = self.store.start_reclaim()
        except ReclaimRunning:
            # 并发下另一个任务已在运行，本轮直接放弃
            return
        job = plan["job"]
        try:
            for seg in plan["segment_names"]:
                result = self.store.compact_segment(seg, plan["matched_ids"])
                job["scanned_segments"] += 1
                job["removed_frames"] += result["removed_frames"]
                job["freed_bytes"] += result["freed_bytes"]
                job["segments"].append(result)
            self.store.finish_reclaim(job)
        except Exception as exc:  # 段级失败不影响已落盘的数据
            self.store.mark_reclaim_failed(job, exc)
            raise


# ---------------------------------------------------------------- HTTP Handler

def make_handler(store: Store):
    class Handler(BaseHTTPRequestHandler):
        server_version = "WaveformArchive/1.0"

        def log_message(self, fmt, *args):
            print("[%s] %s" % (self.log_date_time_string(), fmt % args))

        # ---- 基础工具 ----
        def _json(self, obj, status: int = 200):
            payload = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def _error(self, status: int, message: str):
            self._json({"error": message}, status)

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length", 0))
            if length <= 0 or length > 1_048_576:
                raise MultipartError("请求体缺失或过大")
            raw = self.rfile.read(length)
            return json.loads(raw.decode("utf-8"))

        # ---- 路由 ----
        def do_GET(self):
            try:
                path = urlparse(self.path).path
                if path == "/api/overview":
                    return self._json(store.overview())
                if path == "/api/waveforms":
                    return self._json(store.list_waveforms())
                if path == "/api/batches":
                    return self._json(store.list_batches())
                if path == "/api/receipts":
                    return self._json(store.list_receipts())
                if path == "/api/events":
                    return self._json(store.list_events())
                if path == "/api/reclaim":
                    return self._json(store.reclaim_status())
                m = re.match(r"^/api/download/([0-9a-f]{32})$", path)
                if m:
                    return self._download(m.group(1))
                if path == "/" or path == "/index.html":
                    return self._static("index.html")
                if path.startswith("/static/"):
                    return self._static(path[len("/static/"):])
                self._error(404, "路径不存在")
            except Exception as exc:
                self._error(500, "服务内部错误: %s" % exc)

        def do_POST(self):
            try:
                path = urlparse(self.path).path
                if path == "/api/upload":
                    return self._upload()
                if path == "/api/receipts":
                    return self._add_receipt()
                if path == "/api/reclaim":
                    return self._start_reclaim()
                self._error(404, "路径不存在")
            except MultipartError as exc:
                self._error(400, str(exc))
            except ValueError as exc:
                self._error(400, str(exc))
            except Exception as exc:
                self._error(500, "服务内部错误: %s" % exc)

        # ---- 上传 ----
        def _upload(self):
            ctype = self.headers.get("Content-Type", "")
            if "multipart/form-data" not in ctype or "boundary=" not in ctype:
                raise MultipartError("需要 multipart/form-data 请求")
            boundary = ctype.split("boundary=", 1)[1].split(";")[0].strip().strip('"')
            length = int(self.headers.get("Content-Length", 0))
            form = parse_multipart(self.rfile, length, boundary, MAX_UPLOAD_BYTES)
            batch = (form.get("batch") or "").strip()
            revision = (form.get("revision") or "").strip()
            file_part = form.get("file")
            if not batch or not SAFE_TOKEN.match(batch):
                raise ValueError("批号必填，仅限 1-128 位字母数字 _ . - /")
            if not revision or not SAFE_TOKEN.match(revision):
                raise ValueError("版次必填，仅限 1-128 位字母数字 _ . - /")
            if not isinstance(file_part, dict) or not file_part["data"]:
                raise ValueError("缺少波形文件 file")
            entry = store.add_waveform(
                batch, revision, file_part["filename"], file_part["data"]
            )
            entry.pop("body_offset", None)
            self._json({"ok": True, "entry": entry}, 201)

        # ---- 回执 ----
        def _add_receipt(self):
            data = self._read_json()
            batch = str(data.get("batch", "")).strip()
            revision = str(data.get("revision", "")).strip()
            sha256 = str(data.get("sha256", "")).strip().lower()
            archive_id = str(data.get("archive_id", "")).strip()
            if not batch or not SAFE_TOKEN.match(batch):
                raise ValueError("批号不合法")
            if not revision or not SAFE_TOKEN.match(revision):
                raise ValueError("版次不合法")
            if not SHA256_RE.match(sha256):
                raise ValueError("SHA-256 必须是 64 位十六进制")
            if not archive_id or len(archive_id) > 200:
                raise ValueError("档案室回执编号必填（<=200 字）")
            receipt = store.add_receipt(batch, revision, sha256, archive_id)
            self._json({"ok": True, "receipt": receipt}, 201)

        # ---- 下载 ----
        def _download(self, entry_id: str):
            try:
                f, entry = store.open_body(entry_id)
            except KeyError:
                return self._error(404, "波形不存在")
            except BodyReclaimed:
                return self._error(410, "该波形正文已按回执回收，仅保留元数据")
            try:
                fname = entry.get("filename") or (entry_id + ".bin")
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(entry["size"]))
                self.send_header(
                    "Content-Disposition",
                    "attachment; filename*=UTF-8''" + _rfc5987(fname),
                )
                self.send_header("X-SHA256", entry["sha256"])
                self.end_headers()
                shutil.copyfileobj(f, self.wfile, length=64 * 1024)
            finally:
                f.close()

        # ---- 回收 ----
        def _start_reclaim(self):
            if store.current_job and store.current_job.get("state") == "running":
                return self._error(409, "已有回收任务在运行: %s" %
                                   store.current_job.get("job_id"))
            worker = ReclaimWorker(store)
            worker.start()
            worker.join(timeout=0.2)  # 让 start_reclaim 的同步异常尽快冒泡
            # 再次确认任务已登记
            job = store.reclaim_status()
            self._json({"ok": True, "job": job}, 202)

        # ---- 静态资源 ----
        def _static(self, rel: str):
            rel = rel.lstrip("/")
            if not rel or rel.startswith("..") or os.path.isabs(rel):
                return self._error(404, "资源不存在")
            path = os.path.normpath(os.path.join(STATIC_DIR, rel))
            if not path.startswith(STATIC_DIR) or not os.path.isfile(path):
                return self._error(404, "资源不存在")
            ext = os.path.splitext(path)[1].lower()
            with open(path, "rb") as f:
                payload = f.read()
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPES.get(ext, "application/octet-stream"))
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    return Handler


def _rfc5987(name: str) -> str:
    from urllib.parse import quote
    return quote(name, safe="")


def build_server(data_dir: str, port: int, segment_size: int) -> ThreadingHTTPServer:
    store = Store(data_dir, segment_size=segment_size)
    store.recover()
    httpd = ThreadingHTTPServer(("0.0.0.0", port), make_handler(store))
    httpd.store = store  # 测试与外部可访问
    return httpd


def main() -> None:
    data_dir = os.environ.get("DATA_DIR", "/data")
    port = int(os.environ.get("PORT", "8080"))
    segment_size = int(os.environ.get("WAL_SEGMENT_SIZE",
                                      str(32 * 1024 * 1024)))
    httpd = build_server(data_dir, port, segment_size)
    print("波形档案室已启动: http://0.0.0.0:%d  data=%s" % (port, data_dir))
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.shutdown()
        httpd.server_close()
        httpd.store.close()


if __name__ == "__main__":
    main()
