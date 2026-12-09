# -*- coding: utf-8 -*-
"""HTTP 端到端测试：真实起服务走 socket，覆盖上传/下载/回执/回收全链路。"""

import hashlib
import io
import json
import os
import shutil
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
import uuid

from app.server import build_server


class HttpTestBase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="waf-http-")
        self.data = os.path.join(self.dir, "data")
        self.httpd = build_server(self.data, 0, segment_size=4096)
        self.port = self.httpd.server_address[1]
        self.base = "http://127.0.0.1:%d" % self.port
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.httpd.store.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def _req(self, path, method="GET", data=None, headers=None):
        req = urllib.request.Request(
            self.base + path, data=data, method=method, headers=headers or {}
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read()
                ctype = resp.headers.get("Content-Type", "")
                if "application/json" in ctype:
                    return resp.status, json.loads(raw.decode("utf-8"))
                return resp.status, raw
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError:
                return e.code, raw

    def _upload(self, batch, revision, body, filename="wave.bin"):
        boundary = "----wafboundary%s" % uuid.uuid4().hex
        crlf = b"\r\n"
        def part(name, value):
            return (
                ("--%s\r\n" % boundary).encode()
                + ('Content-Disposition: form-data; name="%s"\r\n\r\n' % name).encode()
                + value.encode() + crlf
            )
        blob = part("batch", batch) + part("revision", revision)
        blob += ("--%s\r\n" % boundary).encode()
        blob += (
            'Content-Disposition: form-data; name="file"; filename="%s"\r\n'
            'Content-Type: application/octet-stream\r\n\r\n' % filename
        ).encode()
        blob += body + crlf
        blob += ("--%s--\r\n" % boundary).encode()
        return self._req("/api/upload", "POST", blob,
                         {"Content-Type": "multipart/form-data; boundary=%s" % boundary})

    def _receipt(self, batch, revision, sha, archive_id="ARC-1"):
        return self._req("/api/receipts", "POST",
                         json.dumps({"batch": batch, "revision": revision,
                                     "sha256": sha, "archive_id": archive_id}).encode(),
                         {"Content-Type": "application/json"})


class EndToEndTest(HttpTestBase):
    def test_full_flow_upload_receipt_reclaim_download(self):
        body = bytes([7]) * 2000
        sha = hashlib.sha256(body).hexdigest()

        status, data = self._upload("B100", "v1", body)
        self.assertEqual(status, 201)
        entry = data["entry"]
        self.assertEqual(entry["sha256"], sha)
        entry_id = entry["id"]

        # 下载校验
        status, raw = self._req("/api/download/%s" % entry_id)
        self.assertEqual(status, 200)
        self.assertEqual(raw, body)

        # 补交清单：未回执 -> 需要补交
        _, batches = self._req("/api/batches")
        row = next(r for r in batches if r["batch"] == "B100")
        self.assertTrue(row["need_resubmit"])

        # 录入回执
        status, data = self._receipt("B100", "v1", sha)
        self.assertEqual(status, 201)
        _, batches = self._req("/api/batches")
        row = next(r for r in batches if r["batch"] == "B100")
        self.assertFalse(row["need_resubmit"])
        self.assertEqual(row["state"], "pending_reclaim")

        # 发起回收并等待后台线程完成
        status, data = self._req("/api/reclaim", "POST")
        self.assertEqual(status, 202)
        job = self._wait_job_done()
        self.assertEqual(job["state"], "done")
        self.assertGreater(job["freed_bytes"], 0)
        self.assertEqual(job["removed_frames"], 1)

        # 正文已回收：下载返回 410，明细仍可查
        status, data = self._req("/api/download/%s" % entry_id)
        self.assertEqual(status, 410)
        _, wfs = self._req("/api/waveforms")
        item = next(w for w in wfs if w["id"] == entry_id)
        self.assertEqual(item["state"], "archived")

        # 回执重启后仍可查（此处通过 API 直接验证持久化内容）
        _, receipts = self._req("/api/receipts")
        self.assertEqual(len(receipts), 1)
        self.assertEqual(receipts[0]["sha256"], sha)

    def test_old_receipt_cannot_reclaim_new_revision(self):
        old = b"old" * 500
        new = b"new-revision-body" * 200
        _, d1 = self._upload("B200", "v1", old, "old.bin")
        old_sha = d1["entry"]["sha256"]
        self._receipt("B200", "v1", old_sha)
        _, d2 = self._upload("B200", "v2", new, "new.bin")
        new_id, new_sha = d2["entry"]["id"], d2["entry"]["sha256"]

        # 回收只清理 v1
        self._req("/api/reclaim", "POST")
        job = self._wait_job_done()
        self.assertEqual(job["removed_frames"], 1)
        status, raw = self._req("/api/download/%s" % new_id)
        self.assertEqual(status, 200)
        self.assertEqual(raw, new)

        # 补交清单里 v2 仍待补交
        _, batches = self._req("/api/batches")
        flags = {(r["revision"]): r["need_resubmit"] for r in batches
                 if r["batch"] == "B200"}
        self.assertEqual(flags, {"v1": False, "v2": True})

        # 错误版次/错误 SHA 的回执不会误清
        bad, _ = self._receipt("B200", "v2", "0" * 64, "ARC-BAD")
        self.assertEqual(bad, 201)
        self._req("/api/reclaim", "POST")
        job2 = self._wait_job_done()
        self.assertEqual(job2["removed_frames"], 0)
        status, _ = self._req("/api/download/%s" % new_id)
        self.assertEqual(status, 200)

        # 正确回执后再回收才清理 v2
        self._receipt("B200", "v2", new_sha)
        self._req("/api/reclaim", "POST")
        job3 = self._wait_job_done()
        self.assertEqual(job3["removed_frames"], 1)
        status, _ = self._req("/api/download/%s" % new_id)
        self.assertEqual(status, 410)

    def test_upload_during_reclaim_still_acknowledged(self):
        body = b"x" * 3000
        _, d = self._upload("B300", "v1", body)
        self._receipt("B300", "v1", d["entry"]["sha256"])
        status, _ = self._req("/api/reclaim", "POST")
        self.assertEqual(status, 202)
        # 回收期间上传新波形
        mid = b"mid" * 300
        st, d2 = self._upload("B300", "v2", mid)
        self.assertEqual(st, 201)
        self._wait_job_done()
        st, raw = self._req("/api/download/%s" % d2["entry"]["id"])
        self.assertEqual(st, 200)
        self.assertEqual(raw, mid)

    def test_validation_errors(self):
        st, d = self._req("/api/receipts", "POST",
                          json.dumps({"batch": "b", "revision": "v",
                                      "sha256": "zzz", "archive_id": "a"}).encode(),
                          {"Content-Type": "application/json"})
        self.assertEqual(st, 400)
        st, d = self._upload("bad batch!", "v1", b"abc")
        self.assertEqual(st, 400)

    def test_static_index_served(self):
        st, raw = self._req("/")
        self.assertEqual(st, 200)
        self.assertIn("采样台波形档案室".encode(), raw)
        st, raw = self._req("/static/app.js")
        self.assertEqual(st, 200)

    def test_reclaim_restart_persistence(self):
        body = b"persist" * 400
        _, d = self._upload("B400", "v1", body)
        self._receipt("B400", "v1", d["entry"]["sha256"])
        # 重启服务（模拟进程被杀后拉起），回执仍在、波形仍可下载
        self.httpd.shutdown()
        self.httpd.server_close()
        self.httpd.store.close()
        self.httpd = build_server(self.data, 0, segment_size=4096)
        self.port = self.httpd.server_address[1]
        self.base = "http://127.0.0.1:%d" % self.port
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

        _, receipts = self._req("/api/receipts")
        self.assertEqual(len(receipts), 1)
        st, raw = self._req("/api/download/%s" % d["entry"]["id"])
        self.assertEqual(st, 200)
        self.assertEqual(raw, body)

        # 回收依然能工作
        self._req("/api/reclaim", "POST")
        job = self._wait_job_done()
        self.assertEqual(job["state"], "done")
        self.assertEqual(job["removed_frames"], 1)

    def _wait_job_done(self, timeout=10):
        import time
        deadline = time.time() + timeout
        while time.time() < deadline:
            st, job = self._req("/api/reclaim")
            if job and job.get("state") in ("done", "failed", "interrupted"):
                return job
            time.sleep(0.05)
        raise AssertionError("回收任务未在超时内结束")


if __name__ == "__main__":
    unittest.main()
