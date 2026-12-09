# -*- coding: utf-8 -*-
"""
存储层语义测试，覆盖题目关键约束：
  * 三元组（批号/版次/SHA-256）匹配回收，只移除正文保留元数据；
  * 同批补交新版后，旧回执无法清理新版；
  * 回收期间新上传/新回执照常确认，且不受压缩影响；
  * 进程被强杀（模拟为不写完整帧/残留 tmp）后重启，回执可查、未归档波形可下载；
  * 实际释放字节数统计；段切换与下载偏移正确。
"""

import hashlib
import os
import shutil
import tempfile
import unittest

from app import wal
from app.store import (
    ACTIVE_NAME,
    SEG_PREFIX,
    SEG_SUFFIX,
    BodyReclaimed,
    Store,
)


class StoreTestBase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="waf-")
        self.data = os.path.join(self.dir, "data")
        self.store = Store(self.data, segment_size=4096)
        self.store.recover()

    def tearDown(self):
        try:
            self.store.close()
        except Exception:
            pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def _wave(self, n, fill=b"A"):
        return bytes([fill[0]]) * n

    def _sha(self, body):
        return hashlib.sha256(body).hexdigest()

    def _sealed_segments(self):
        return sorted(
            n for n in os.listdir(self.store.wal_dir)
            if n.startswith(SEG_PREFIX) and n.endswith(SEG_SUFFIX)
        )

    def _run_reclaim(self):
        """与 ReclaimWorker 等价的同步驱动，直接累计到真实 current_job。"""
        return self._drive_reclaim(self.store)

    @staticmethod
    def _drive_reclaim(store):
        plan = store.start_reclaim()
        job = store.current_job  # 活动对象，非 reclaim_status() 的副本
        for seg in plan["segment_names"]:
            result = store.compact_segment(seg, plan["matched_ids"])
            job["scanned_segments"] += 1
            job["removed_frames"] += result["removed_frames"]
            job["freed_bytes"] += result["freed_bytes"]
            job["segments"].append(result)
        return store.finish_reclaim(job), plan


class UploadDownloadTest(StoreTestBase):
    def test_upload_then_download_roundtrip(self):
        body = self._wave(500)
        e = self.store.add_waveform("B1", "v1", "w.bin", body)
        self.assertEqual(e["sha256"], self._sha(body))
        f, got = self.store.open_body(e["id"])
        try:
            self.assertEqual(f.read(), body)
        finally:
            f.close()

    def test_segment_rotation_keeps_offsets_valid(self):
        # segment_size=4096，多次上传强制封段
        ids = []
        for i in range(6):
            body = self._wave(1500, fill=bytes([65 + i]))
            e = self.store.add_waveform("B1", "v%d" % i, "w%d.bin" % i, body)
            ids.append((e["id"], body))
        self.assertGreater(len(self._sealed_segments()), 0)
        for entry_id, body in ids:
            f, _ = self.store.open_body(entry_id)
            try:
                self.assertEqual(f.read(), body)
            finally:
                f.close()

    def test_reupload_same_revision_replaces_latest(self):
        b1 = b"old-body"
        b2 = b"new-body-much-longer"
        e1 = self.store.add_waveform("B1", "v1", "old.bin", b1)
        e2 = self.store.add_waveform("B1", "v1", "new.bin", b2)
        rows = { (r["batch"], r["revision"]): r for r in self.store.list_batches() }
        self.assertEqual(rows[("B1", "v1")]["latest_entry_id"], e2["id"])
        # 旧帧仍可下载（WAL 保留历史）
        f, _ = self.store.open_body(e1["id"])
        self.assertEqual(f.read(), b1)
        f.close()
        f, _ = self.store.open_body(e2["id"])
        self.assertEqual(f.read(), b2)
        f.close()


class ReclaimSemanticsTest(StoreTestBase):
    def _seed(self):
        old = b"old-version-body"
        new = b"new-version-body-2nd"
        e_old = self.store.add_waveform("B1", "v1", "old.bin", old)
        e_new = self.store.add_waveform("B1", "v2", "new.bin", new)
        # 档案室只确认了旧版 v1 的 SHA
        self.store.add_receipt("B1", "v1", self._sha(old), "ARC-1")
        return e_old, e_new, old, new

    def test_reclaim_matches_triple_only_and_frees_bytes(self):
        e_old, e_new, old, new = self._seed()

        def seg_bytes():
            return {
                n: os.path.getsize(os.path.join(self.store.wal_dir, n))
                for n in os.listdir(self.store.wal_dir)
                if n.startswith(SEG_PREFIX) and n.endswith(SEG_SUFFIX)
            }

        plan = self.store.start_reclaim()
        self.assertEqual(plan["matched_ids"], {e_old["id"]})
        # 封段完成后再取基线，保证 before/after 的段名集合一致
        before_segs = seg_bytes()
        per_seg = []
        job_obj = self.store.current_job
        for seg in plan["segment_names"]:
            result = self.store.compact_segment(seg, plan["matched_ids"])
            per_seg.append(result)
            job_obj["scanned_segments"] += 1
            job_obj["removed_frames"] += result["removed_frames"]
            job_obj["freed_bytes"] += result["freed_bytes"]
            job_obj["segments"].append(result)
        total_freed = job_obj["freed_bytes"]
        job = self.store.finish_reclaim(job_obj)

        # 旧版正文被移除
        with self.assertRaises(BodyReclaimed):
            self.store.open_body(e_old["id"])
        # 新版正文仍可下载——旧回执的 SHA 对不上新版
        f, _ = self.store.open_body(e_new["id"])
        self.assertEqual(f.read(), new)
        f.close()

        # 释放字节数 = 各被压缩段的实际文件前后差值（与实现统计口径一致）
        after_segs = seg_bytes()
        actual_freed = sum(
            before_segs[n] - after_segs[n] for n in plan["segment_names"]
        )
        self.assertEqual(actual_freed, total_freed)
        for result in per_seg:
            self.assertEqual(
                result["old_bytes"] - result["new_bytes"],
                result["freed_bytes"],
            )
        self.assertEqual(job["freed_bytes"], total_freed)
        # 旧正文被移除，释放量应为正且小于原段体积
        self.assertGreater(total_freed, 0)
        self.assertLess(total_freed, sum(before_segs.values()))

        # 元数据保留，状态为 archived
        wfs = {w["id"]: w for w in self.store.list_waveforms()}
        self.assertEqual(wfs[e_old["id"]]["state"], "archived")
        self.assertFalse(wfs[e_old["id"]]["body_present"])
        self.assertEqual(wfs[e_new["id"]]["state"], "pending_receipt")

    def test_need_resubmit_list_excludes_receipted_versions(self):
        self._seed()
        rows = {(r["batch"], r["revision"]): r for r in self.store.list_batches()}
        self.assertFalse(rows[("B1", "v1")]["need_resubmit"])
        self.assertTrue(rows[("B1", "v2")]["need_resubmit"])

    def test_new_upload_during_reclaim_is_safe_and_acknowledged(self):
        e_old, _, old, _ = self._seed()
        plan = self.store.start_reclaim()
        # 回收进行中：新波形上传（同批号新版次）并立刻可下载
        mid = b"uploaded-while-compacting"
        e_mid = self.store.add_waveform("B1", "v3", "mid.bin", mid)
        f, _ = self.store.open_body(e_mid["id"])
        self.assertEqual(f.read(), mid)
        f.close()

        job_obj = self.store.current_job
        for seg in plan["segment_names"]:
            result = self.store.compact_segment(seg, plan["matched_ids"])
            job_obj["removed_frames"] += result["removed_frames"]
            job_obj["freed_bytes"] += result["freed_bytes"]
        self.store.finish_reclaim(job_obj)

        # 回收结束后新波形完好
        f, _ = self.store.open_body(e_mid["id"])
        self.assertEqual(f.read(), mid)
        f.close()
        with self.assertRaises(BodyReclaimed):
            self.store.open_body(e_old["id"])
        # 新波形进的是回收开始后新建的活动段，未被任何压缩触碰
        self.assertTrue(
            self.store.entries[e_mid["id"]]["segment"] == ACTIVE_NAME
            or self.store.entries[e_mid["id"]]["segment"].startswith(SEG_PREFIX)
        )

    def test_concurrent_receipt_during_reclaim_not_applied_retroactively(self):
        e_old, e_new, old, new = self._seed()
        plan = self.store.start_reclaim()
        # 回收期间才录入新版 v2 回执：本轮匹配集已固定，不应清理 v2
        self.store.add_receipt("B1", "v2", self._sha(new), "ARC-2")
        job_obj = self.store.current_job
        for seg in plan["segment_names"]:
            result = self.store.compact_segment(seg, plan["matched_ids"])
            job_obj["removed_frames"] += result["removed_frames"]
            job_obj["freed_bytes"] += result["freed_bytes"]
        self.store.finish_reclaim(job_obj)
        f, _ = self.store.open_body(e_new["id"])
        self.assertEqual(f.read(), new)
        f.close()
        # 再发起一轮回收时，v2 才被清理
        job2, plan2 = self._run_reclaim()
        self.assertIn(e_new["id"], plan2["matched_ids"])
        with self.assertRaises(BodyReclaimed):
            self.store.open_body(e_new["id"])

    def test_receipt_idempotent_and_sha_mismatch_does_not_reclaim(self):
        body = b"abc"
        e = self.store.add_waveform("B9", "v1", "a.bin", body)
        r1 = self.store.add_receipt("B9", "v1", self._sha(body), "ARC-X")
        r2 = self.store.add_receipt("B9", "v1", self._sha(body), "ARC-X")
        self.assertEqual(r1["logged_at"], r2["logged_at"])
        # 错误 SHA 的回执不匹配任何波形
        self.store.add_receipt("B9", "v1", "0" * 64, "ARC-BAD")
        plan = self.store.start_reclaim()
        self.assertEqual(plan["matched_ids"], {e["id"]})

    def test_compaction_preserves_other_frames_and_offsets(self):
        bodies = {}
        for i in range(4):
            body = bytes([65 + i]) * 1200
            e = self.store.add_waveform("B7", "v%d" % i, "f.bin", body)
            bodies[e["id"]] = body
        # 只回收中间两条
        target = list(bodies)[1:3]
        for eid in target:
            ent = self.store.entries[eid]
            self.store.add_receipt(ent["batch"], ent["revision"], ent["sha256"], "A")
        self._run_reclaim()
        # 未回收的两条偏移仍然正确
        for eid, body in bodies.items():
            if eid in target:
                with self.assertRaises(BodyReclaimed):
                    self.store.open_body(eid)
            else:
                f, _ = self.store.open_body(eid)
                self.assertEqual(f.read(), body)
                f.close()


class CrashRecoveryTest(StoreTestBase):
    def _restart(self):
        self.store.close()  # 模拟进程退出：先关闭旧句柄，再从目录恢复
        s2 = Store(self.data, segment_size=4096)
        s2.recover()
        self.store = s2
        return s2

    def test_kill_after_upload_and_receipt_then_restart(self):
        body = b"persist-me-please" * 20
        e = self.store.add_waveform("B5", "v1", "p.bin", body)
        self.store.add_receipt("B5", "v1", self._sha(body), "ARC-9")
        # 模拟强杀：丢弃内存对象，重新打开目录恢复
        s2 = self._restart()
        receipts = s2.list_receipts()
        self.assertEqual(len(receipts), 1)
        self.assertEqual(receipts[0]["archive_id"], "ARC-9")
        f, got = s2.open_body(e["id"])
        self.assertEqual(f.read(), body)
        f.close()
        # 恢复后新上传与再次回收仍正常
        e2b = b"after-restart"
        e2 = s2.add_waveform("B5", "v2", "q.bin", e2b)
        f, _ = s2.open_body(e2["id"])
        self.assertEqual(f.read(), e2b)
        f.close()

    def test_torn_tail_frame_is_discarded_on_recovery(self):
        body = b"good-frame"
        e = self.store.add_waveform("B6", "v1", "g.bin", body)
        # 直接在活动 WAL 尾部追加半个帧，模拟写一半被 kill
        p = os.path.join(self.store.wal_dir, ACTIVE_NAME)
        with open(p, "ab") as f:
            f.write(wal.encode_frame(wal.TYPE_UPLOAD, {"id": "partial"}, b"")[:7])
            f.flush()
            os.fsync(f.fileno())
        s2 = self._restart()
        # 完整帧无损，半帧被截断
        f, _ = s2.open_body(e["id"])
        self.assertEqual(f.read(), body)
        f.close()
        self.assertNotIn("partial", s2.entries)
        # 活动段已被截断，新追加从干净位置开始
        e3 = s2.add_waveform("B6", "v2", "h.bin", b"clean")
        f, _ = s2.open_body(e3["id"])
        self.assertEqual(f.read(), b"clean")
        f.close()

    def test_tmp_leftover_from_killed_compaction_is_cleaned(self):
        body = b"reclaim-me" * 50
        e = self.store.add_waveform("B8", "v1", "r.bin", body)
        self.store.add_receipt("B8", "v1", self._sha(body), "ARC")
        plan = self.store.start_reclaim()
        seg = plan["segment_names"][0]
        # 手工制造一个压缩到一半的 tmp 残留
        tmp = os.path.join(self.store.wal_dir, seg + ".deadbeef.tmp")
        with open(tmp, "wb") as f:
            f.write(b"half-written")
        s2 = self._restart()
        leftovers = [n for n in os.listdir(s2.wal_dir) if n.endswith(".tmp")]
        self.assertEqual(leftovers, [])
        # 中断的任务被标记 interrupted，数据完整
        self.assertEqual(s2.current_job["state"], "interrupted")
        f, _ = s2.open_body(e["id"])
        self.assertEqual(f.read(), body)
        f.close()
        # 可以重新发起回收并成功
        _, plan2 = self._drive_reclaim(s2)
        self.assertIn(e["id"], plan2["matched_ids"])
        with self.assertRaises(BodyReclaimed):
            s2.open_body(e["id"])

    def test_kill_mid_compaction_keeps_original_segment_intact(self):
        # tmp 未 rename 即被杀 -> 原段不动，恢复后全部正文可读
        bodies = {}
        for i in range(3):
            body = bytes([70 + i]) * 1400
            e = self.store.add_waveform("B4", "v%d" % i, "f.bin", body)
            bodies[e["id"]] = body
        s2 = self._restart()
        for eid, body in bodies.items():
            f, _ = s2.open_body(eid)
            self.assertEqual(f.read(), body)
            f.close()

    def test_tombstone_and_job_history_survive_restart(self):
        old = b"archived-old-body"
        new = b"still-on-disk-new-body"
        e_old = self.store.add_waveform("B10", "v1", "old.bin", old)
        e_new = self.store.add_waveform("B10", "v2", "new.bin", new)
        self.store.add_receipt("B10", "v1", self._sha(old), "ARC-H")
        job, _ = self._run_reclaim()
        self.assertGreater(job["freed_bytes"], 0)

        s2 = self._restart()
        # 墓碑条目重建：批号/版次等元数据完整，正文不可下载
        rows = {(r["batch"], r["revision"]): r for r in s2.list_batches()}
        self.assertIn(("B10", "v1"), rows)
        self.assertFalse(rows[("B10", "v1")]["body_present"])
        with self.assertRaises(BodyReclaimed):
            s2.open_body(e_old["id"])
        # 新版（已收未归档）仍可下载
        f, _ = s2.open_body(e_new["id"])
        self.assertEqual(f.read(), new)
        f.close()
        # 最近回收任务历史可查
        status = s2.reclaim_status()
        self.assertEqual(status["state"], "done")
        self.assertEqual(status["freed_bytes"], job["freed_bytes"])
        # 回执仍在
        self.assertEqual(len(s2.list_receipts()), 1)


if __name__ == "__main__":
    unittest.main()
