# -*- coding: utf-8 -*-
"""
波形档案室存储层。

目录结构（DATA_DIR 下）：
    wal/
        active.log              当前活动 WAL，新上传只追加在这里
        seg-0000000001.log ...  已封段，回收时逐段压缩重写
        receipts.log            回执 WAL（独立文件，强杀不丢已确认回执）
        events.log              回收事件 WAL
        *.tmp                   压缩临时文件，启动时清理

崩溃安全要点：
  * 所有追加写都 fsync，目录变更后 fsync 目录；
  * 封段压缩走“写 tmp -> fsync -> os.replace -> fsync 目录”，强杀只可能留下 tmp；
  * 启动重放时撕裂尾帧被截断，已确认的完整帧全部恢复；
  * 回收只把“批号/版次/SHA-256 与某条回执完全吻合”的上传帧替换为墓碑帧，
    墓碑帧保留元数据，正文字节被真正移除，释放字节数按文件前后差值统计。
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
import uuid
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Tuple

from . import wal
from .wal import (
    BODY_LEN_STRUCT,
    HEADER_STRUCT,
    TYPE_EVENT,
    TYPE_RECEIPT,
    TYPE_TOMBSTONE,
    TYPE_UPLOAD,
    WalWriter,
    encode_frame,
    fsync_dir,
    read_frames,
    replace_file,
    truncate_torn,
)

ACTIVE_NAME = "active.log"
RECEIPTS_NAME = "receipts.log"
EVENTS_NAME = "events.log"
SEG_PREFIX = "seg-"
SEG_SUFFIX = ".log"

DEFAULT_SEGMENT_SIZE = 32 * 1024 * 1024  # 活动段写满 32MiB 即封段


def _now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def _receipt_key(batch: str, revision: str, sha256: str) -> str:
    return "%s|%s|%s" % (batch, revision, sha256.lower())


def _header_byte_len(header: dict) -> int:
    return len(json.dumps(header, ensure_ascii=False,
                          separators=(",", ":")).encode("utf-8"))


def _frame_length(header: dict, body_len: int) -> int:
    return HEADER_STRUCT.size + _header_byte_len(header) + BODY_LEN_STRUCT.size + body_len


class BodyReclaimed(Exception):
    """波形正文已被回收，只剩元数据。"""


class ReclaimRunning(Exception):
    def __init__(self, job_id: str):
        super().__init__("回收任务 %s 正在运行" % job_id)
        self.job_id = job_id


class _LimitedReader:
    """对底层文件对象的只读限量视图：read() 不会越过正文边界。"""

    def __init__(self, f, limit: int):
        self._f = f
        self._remaining = int(limit)

    def read(self, n: int = -1) -> bytes:
        if self._remaining <= 0:
            return b""
        if n is None or n < 0:
            n = self._remaining
        chunk = self._f.read(min(n, self._remaining))
        self._remaining -= len(chunk)
        return chunk

    def close(self) -> None:
        self._f.close()


class Store:
    def __init__(self, data_dir: str, segment_size: int = DEFAULT_SEGMENT_SIZE):
        self.data_dir = os.path.abspath(data_dir)
        self.wal_dir = os.path.join(self.data_dir, "wal")
        self.segment_size = int(segment_size)
        os.makedirs(self.wal_dir, exist_ok=True)

        # 全局锁：保护内存索引与段切换/压缩。追加活动段本身在 WalWriter 内还有细锁。
        self.lock = threading.RLock()

        self.entries: Dict[str, dict] = {}            # entry_id -> 索引项
        self.latest: Dict[Tuple[str, str], str] = {}  # (batch, revision) -> entry_id
        self.receipts: Dict[str, dict] = {}           # 回执三元组 key -> 回执
        self.events: List[dict] = []

        self._next_seg = 1
        self.active: Optional[WalWriter] = None
        self.receipts_wal: Optional[WalWriter] = None
        self.events_wal: Optional[WalWriter] = None

        self.current_job: Optional[dict] = None  # 仅内存：最近/正在运行的回收任务

    # ------------------------------------------------------------------ 启动恢复

    def recover(self) -> None:
        with self.lock:
            # 1. 清理上次压缩可能残留的 tmp
            for name in os.listdir(self.wal_dir):
                if name.endswith(".tmp"):
                    try:
                        os.unlink(os.path.join(self.wal_dir, name))
                    except FileNotFoundError:
                        pass
            fsync_dir(self.wal_dir)

            seg_files = sorted(
                n for n in os.listdir(self.wal_dir)
                if n.startswith(SEG_PREFIX) and n.endswith(SEG_SUFFIX)
            )
            nums = []
            for name in seg_files:
                try:
                    nums.append(int(name[len(SEG_PREFIX):-len(SEG_SUFFIX)]))
                except ValueError:
                    continue
            self._next_seg = (max(nums) + 1) if nums else 1

            # 2. 按段号顺序重放封段，再重放活动段
            for name in seg_files:
                self._replay_waveform_log(os.path.join(self.wal_dir, name), name)
            self._replay_waveform_log(
                os.path.join(self.wal_dir, ACTIVE_NAME), ACTIVE_NAME
            )

            # 3/4. 重放回执与事件（先打开追加句柄，事件恢复中途也能追加）
            self.receipts_wal = WalWriter(
                os.path.join(self.wal_dir, RECEIPTS_NAME)
            )
            self.events_wal = WalWriter(os.path.join(self.wal_dir, EVENTS_NAME))
            self._replay_simple_log(
                os.path.join(self.wal_dir, RECEIPTS_NAME),
                TYPE_RECEIPT,
                self._apply_receipt,
            )
            self._replay_simple_log(
                os.path.join(self.wal_dir, EVENTS_NAME),
                TYPE_EVENT,
                self._apply_event,
            )

            # 5. 若上次回收在 start 之后被强杀（同 job 缺少 finish/failed/interrupted），
            #    补落一条 interrupted；否则从事件历史重建最近任务的完成状态
            last_start = None
            for ev in self.events:
                if ev.get("type") == "reclaim-start":
                    last_start = ev
                elif (
                    last_start is not None
                    and ev.get("type") in (
                        "reclaim-finish", "reclaim-failed", "reclaim-interrupted"
                    )
                    and ev.get("job_id") == last_start.get("job_id")
                ):
                    last_start = None
            if last_start is not None:
                job_id = last_start["job_id"]
                self.current_job = {
                    "job_id": job_id,
                    "state": "interrupted",
                    "matched_frames": last_start.get("matched_frames"),
                    "note": "回收进程被强杀；已确认回执与已收波形不受影响，可重新发起回收",
                }
                self._append_event({
                    "type": "reclaim-interrupted",
                    "job_id": job_id,
                    "at": _now_iso(),
                })
            else:
                self.current_job = self._job_from_events()

            # 6. 活动段追加句柄
            self.active = WalWriter(os.path.join(self.wal_dir, ACTIVE_NAME))

    def _replay_waveform_log(self, path: str, segment_name: str) -> None:
        def apply(ftype, header, body, frame_offset, frame_length):
            if ftype == TYPE_UPLOAD:
                body_offset = frame_offset + frame_length - len(body)
                entry = self._entry_from_header(
                    header, segment_name, body_offset, True
                )
                self.entries[entry["id"]] = entry
                self.latest[(entry["batch"], entry["revision"])] = entry["id"]
            elif ftype == TYPE_TOMBSTONE:
                entry_id = header.get("entry_id")
                entry = self.entries.get(entry_id)
                if entry is None:
                    # 原上传帧已被墓碑替换：从墓碑头重建仅含元数据的索引项
                    entry = {
                        "id": entry_id,
                        "batch": header["batch"],
                        "revision": header["revision"],
                        "filename": header.get("filename", ""),
                        "sha256": header["sha256"],
                        "size": int(header["size"]),
                        "received_at": header["received_at"],
                        "body_present": False,
                        "segment": segment_name,
                        "body_offset": None,
                        "tombstoned_at": header.get("tombstoned_at"),
                    }
                    self.entries[entry_id] = entry
                    self.latest[(entry["batch"], entry["revision"])] = entry_id
                else:
                    entry["body_present"] = False
                    entry["segment"] = segment_name
                    entry["body_offset"] = None
                    entry["tombstoned_at"] = header.get("tombstoned_at")

        valid, torn = read_frames(path, apply)
        if torn:
            truncate_torn(path, valid)

    def _replay_simple_log(
        self, path: str, expect_type: int, apply: Callable[[dict], None]
    ) -> None:
        def on_frame(ftype, header, body, frame_offset, frame_length):
            if ftype == expect_type:
                apply(header)

        valid, torn = read_frames(path, on_frame)
        if torn:
            truncate_torn(path, valid)

    def _apply_receipt(self, header: dict) -> None:
        key = _receipt_key(header["batch"], header["revision"], header["sha256"])
        self.receipts[key] = dict(header)

    def _apply_event(self, header: dict) -> None:
        self.events.append(dict(header))

    @staticmethod
    def _entry_from_header(
        header: dict, segment: str, body_offset, body_present: bool
    ) -> dict:
        return {
            "id": header["id"],
            "batch": header["batch"],
            "revision": header["revision"],
            "filename": header.get("filename", ""),
            "sha256": header["sha256"],
            "size": int(header["size"]),
            "received_at": header["received_at"],
            "body_present": body_present,
            "segment": segment,
            "body_offset": body_offset,
            "tombstoned_at": header.get("tombstoned_at"),
        }

    # ------------------------------------------------------------------ 事件

    def _append_event(self, header: dict) -> None:
        self.events_wal.append(encode_frame(TYPE_EVENT, header))
        self.events.append(header)

    # ------------------------------------------------------------------ 段切换

    def _rotate_active_locked(self, reason: str) -> str:
        """封段：active.log -> seg-N.log。调用方持锁。返回新段名。"""
        self.active.close()
        seg_num = self._next_seg
        self._next_seg += 1
        seg_name = "%s%010d%s" % (SEG_PREFIX, seg_num, SEG_SUFFIX)
        old_path = os.path.join(self.wal_dir, ACTIVE_NAME)
        new_path = os.path.join(self.wal_dir, seg_name)
        os.rename(old_path, new_path)
        fsync_dir(self.wal_dir)
        # 索引里指向活动段的项改挂新段（偏移不变）
        for ent in self.entries.values():
            if ent["segment"] == ACTIVE_NAME:
                ent["segment"] = seg_name
        self.active = WalWriter(old_path)
        self._append_event({
            "type": "segment-sealed",
            "segment": seg_name,
            "reason": reason,
            "at": _now_iso(),
        })
        return seg_name

    # ------------------------------------------------------------------ 上传

    def add_waveform(
        self, batch: str, revision: str, filename: str, body: bytes
    ) -> dict:
        sha = hashlib.sha256(body).hexdigest()
        entry_id = uuid.uuid4().hex
        header = {
            "id": entry_id,
            "batch": batch,
            "revision": revision,
            "filename": filename,
            "sha256": sha,
            "size": len(body),
            "received_at": _now_iso(),
        }
        frame = encode_frame(TYPE_UPLOAD, header, body)
        with self.lock:
            if (
                self.active.current_size() > 0
                and self.active.current_size() + len(frame) > self.segment_size
            ):
                self._rotate_active_locked("segment-full")
            offset = self.active.append(frame)
            body_offset = offset + len(frame) - len(body)
            entry = self._entry_from_header(
                header, ACTIVE_NAME, body_offset, True
            )
            self.entries[entry_id] = entry
            self.latest[(batch, revision)] = entry_id
            return dict(entry)

    # ------------------------------------------------------------------ 回执

    def add_receipt(
        self, batch: str, revision: str, sha256: str, archive_id: str
    ) -> dict:
        sha256 = sha256.strip().lower()
        key = _receipt_key(batch, revision, sha256)
        with self.lock:
            if key in self.receipts:
                return dict(self.receipts[key])  # 幂等：重复录入直接返回原回执
            header = {
                "batch": batch,
                "revision": revision,
                "sha256": sha256,
                "archive_id": archive_id,
                "logged_at": _now_iso(),
            }
            self.receipts_wal.append(encode_frame(TYPE_RECEIPT, header))
            self.receipts[key] = header
            return dict(header)

    def has_receipt_for(self, entry: dict) -> bool:
        return (
            _receipt_key(entry["batch"], entry["revision"], entry["sha256"])
            in self.receipts
        )

    # ------------------------------------------------------------------ 下载

    def open_body(self, entry_id: str):
        """
        返回 (LimitedReader, 索引项副本)。LimitedReader 至多读出 size 字节，
        避免把同一 WAL 段里后续帧当作正文读出。调用方负责 close()。
        """
        with self.lock:
            entry = self.entries.get(entry_id)
            if entry is None:
                raise KeyError(entry_id)
            if not entry["body_present"]:
                raise BodyReclaimed(entry_id)
            path = os.path.join(self.wal_dir, entry["segment"])
            f = open(path, "rb")
            f.seek(entry["body_offset"])
            return _LimitedReader(f, entry["size"]), dict(entry)

    # ------------------------------------------------------------------ 查询视图

    def _entry_state(self, entry: dict) -> str:
        if not entry["body_present"]:
            return "archived"            # 正文已按回执回收
        if self.has_receipt_for(entry):
            return "pending_reclaim"     # 已归档待回收
        return "pending_receipt"         # 已收波形，等待档案室回执

    def list_waveforms(self) -> List[dict]:
        with self.lock:
            out = []
            for ent in self.entries.values():
                item = dict(ent)
                item.pop("body_offset", None)
                item["state"] = self._entry_state(ent)
                out.append(item)
            out.sort(
                key=lambda e: (e["batch"], e["revision"], e["received_at"], e["id"])
            )
            return out

    def list_batches(self) -> List[dict]:
        """按批号+版次汇总，只看每版的最新一次上传。"""
        with self.lock:
            rows = []
            for (batch, revision), entry_id in self.latest.items():
                ent = self.entries[entry_id]
                rows.append({
                    "batch": batch,
                    "revision": revision,
                    "latest_entry_id": entry_id,
                    "filename": ent["filename"],
                    "sha256": ent["sha256"],
                    "size": ent["size"],
                    "received_at": ent["received_at"],
                    "body_present": ent["body_present"],
                    "state": self._entry_state(ent),
                    "need_resubmit": (
                        ent["body_present"] and not self.has_receipt_for(ent)
                    ),
                })
            rows.sort(key=lambda r: (r["batch"], r["revision"]))
            return rows

    def list_receipts(self) -> List[dict]:
        with self.lock:
            out = [dict(r) for r in self.receipts.values()]
            out.sort(key=lambda r: (r["batch"], r["revision"], r["logged_at"]))
            return out

    def list_events(self) -> List[dict]:
        with self.lock:
            return [dict(e) for e in self.events]

    def overview(self) -> dict:
        with self.lock:
            total = len(self.entries)
            present = sum(1 for e in self.entries.values() if e["body_present"])
            bytes_on_disk = 0
            for name in os.listdir(self.wal_dir):
                p = os.path.join(self.wal_dir, name)
                if os.path.isfile(p):
                    bytes_on_disk += os.path.getsize(p)
            latest_rows = self.list_batches()
            return {
                "waveform_frames": total,
                "bodies_present": present,
                "bodies_reclaimed": total - present,
                "receipts": len(self.receipts),
                "need_resubmit": sum(1 for r in latest_rows if r["need_resubmit"]),
                "wal_bytes_on_disk": bytes_on_disk,
                "active_segment_bytes": self.active.current_size(),
                "segment_size_limit": self.segment_size,
                "reclaim_running": bool(
                    self.current_job and self.current_job.get("state") == "running"
                ),
            }

    # ------------------------------------------------------------------ 回收

    def start_reclaim(self) -> dict:
        with self.lock:
            if self.current_job and self.current_job.get("state") == "running":
                raise ReclaimRunning(self.current_job["job_id"])

            # 匹配集合在回收开始时一次性确定：回收期间新录入的回执不影响本轮，
            # 新上传的波形只进新活动段且三元组不可能撞旧回执，天然隔离。
            matched_ids = {
                ent["id"]
                for ent in self.entries.values()
                if ent["body_present"] and self.has_receipt_for(ent)
            }

            job_id = uuid.uuid4().hex
            job = {
                "job_id": job_id,
                "state": "running",
                "started_at": _now_iso(),
                "matched_frames": len(matched_ids),
                "scanned_segments": 0,
                "removed_frames": 0,
                "freed_bytes": 0,
                "segments": [],
            }
            self.current_job = job
            self._append_event({
                "type": "reclaim-start",
                "job_id": job_id,
                "at": job["started_at"],
                "matched_frames": len(matched_ids),
            })

            # 先把活动段封掉，保证本轮覆盖所有已确认波形；
            # 封段后新上传立即写入新的活动段，回收期间照常确认收件。
            if self.active.current_size() > 0:
                self._rotate_active_locked("reclaim")
            segment_names = sorted(
                n
                for n in os.listdir(self.wal_dir)
                if n.startswith(SEG_PREFIX) and n.endswith(SEG_SUFFIX)
            )
        return {"job": job, "matched_ids": matched_ids, "segment_names": segment_names}

    def compact_segment(self, segment_name: str, matched_ids: set) -> dict:
        """压缩单个封段：命中的上传帧换墓碑帧，其余帧原样保留。"""
        path = os.path.join(self.wal_dir, segment_name)
        tmp_path = "%s.%s.tmp" % (path, uuid.uuid4().hex)
        with self.lock:
            old_size = os.path.getsize(path)
            raw = []  # (offset, length, ftype, header, body)

            def collect(ftype, header, body, frame_offset, frame_length):
                raw.append((frame_offset, frame_length, ftype, header, body))

            read_frames(path, collect)

            removed = 0
            with open(tmp_path, "wb") as out:
                for offset, length, ftype, header, body in raw:
                    if ftype == TYPE_UPLOAD and header.get("id") in matched_ids:
                        # 墓碑保留三元组与必要元数据；回收时间由 reclaim-finish 事件承载
                        tb_header = {
                            "entry_id": header["id"],
                            "batch": header["batch"],
                            "revision": header["revision"],
                            "filename": header.get("filename", ""),
                            "sha256": header["sha256"],
                            "size": header["size"],
                            "received_at": header["received_at"],
                        }
                        out.write(encode_frame(TYPE_TOMBSTONE, tb_header))
                        removed += 1
                    else:
                        with open(path, "rb") as src:
                            src.seek(offset)
                            out.write(src.read(length))
                out.flush()
                os.fsync(out.fileno())

            new_size = os.path.getsize(tmp_path)
            # 回收的语义是“移除正文”，即便极小波形的墓碑帧略大于原帧也必须替换；
            # 实际释放字节按差值统计，不为负（未释放空间记 0）。
            replace_file(path, tmp_path, self.wal_dir)
            freed = max(0, old_size - new_size)

            # 重新解析新段，按新布局更新所有索引项的位置/墓碑状态
            self._reindex_segment_locked(segment_name)

            return {
                "segment": segment_name,
                "old_bytes": old_size,
                "new_bytes": new_size,
                "freed_bytes": max(freed, 0),
                "removed_frames": removed,
            }

    def _reindex_segment_locked(self, segment_name: str) -> None:
        path = os.path.join(self.wal_dir, segment_name)

        def on_frame(ftype, header, body, frame_offset, frame_length):
            if ftype == TYPE_UPLOAD:
                ent = self.entries.get(header.get("id"))
                if ent is not None and ent["segment"] == segment_name:
                    ent["body_offset"] = frame_offset + frame_length - len(body)
            elif ftype == TYPE_TOMBSTONE:
                ent = self.entries.get(header.get("entry_id"))
                if ent is not None:
                    ent["body_present"] = False
                    ent["segment"] = segment_name
                    ent["body_offset"] = None
                    # 墓碑帧本身不存时间戳，以本次重索引（压缩落盘）时刻记之
                    ent["tombstoned_at"] = header.get("tombstoned_at") or _now_iso()

        read_frames(path, on_frame)

    def finish_reclaim(self, job: dict) -> dict:
        with self.lock:
            current = self.current_job
            if current is not None and current.get("job_id") == job.get("job_id"):
                target = current
            else:
                target = job  # 兜底：外部直接驱动的任务
            target["state"] = "done"
            target["finished_at"] = _now_iso()
            self._append_event({
                "type": "reclaim-finish",
                "job_id": target["job_id"],
                "at": target["finished_at"],
                "removed_frames": target.get("removed_frames", 0),
                "freed_bytes": target.get("freed_bytes", 0),
                "scanned_segments": target.get("scanned_segments", 0),
            })
            return dict(target)

    def mark_reclaim_failed(self, job: dict, err: str) -> None:
        with self.lock:
            current = self.current_job
            target = (
                current
                if current is not None and current.get("job_id") == job.get("job_id")
                else job
            )
            target["state"] = "failed"
            target["error"] = str(err)
            target["finished_at"] = _now_iso()
            self._append_event({
                "type": "reclaim-failed",
                "job_id": target["job_id"],
                "at": target["finished_at"],
                "error": str(err),
            })

    def _job_from_events(self) -> Optional[dict]:
        """从事件 WAL 重建最近一次已终结的回收任务，供重启后 UI 展示历史。"""
        starts = {}
        last_terminal = None
        for ev in self.events:
            t = ev.get("type")
            if t == "reclaim-start":
                starts[ev.get("job_id")] = ev
            elif t in ("reclaim-finish", "reclaim-failed", "reclaim-interrupted"):
                last_terminal = ev
        if not last_terminal:
            return None
        job_id = last_terminal.get("job_id")
        start = starts.get(job_id, {})
        state = {
            "reclaim-finish": "done",
            "reclaim-failed": "failed",
            "reclaim-interrupted": "interrupted",
        }.get(last_terminal.get("type"), "done")
        return {
            "job_id": job_id,
            "state": state,
            "started_at": start.get("at"),
            "finished_at": last_terminal.get("at"),
            "matched_frames": start.get("matched_frames"),
            "removed_frames": last_terminal.get("removed_frames", 0),
            "freed_bytes": last_terminal.get("freed_bytes", 0),
            "scanned_segments": last_terminal.get("scanned_segments", 0),
            "error": last_terminal.get("error"),
        }

    def reclaim_status(self) -> Optional[dict]:
        with self.lock:
            return dict(self.current_job) if self.current_job else None

    def close(self) -> None:
        """关闭全部追加句柄（进程退出时调用）。"""
        with self.lock:
            for w in (self.active, self.receipts_wal, self.events_wal):
                if w is not None:
                    try:
                        w.close()
                    except Exception:
                        pass
