# -*- coding: utf-8 -*-
"""
写前日志（WAL）底层模块。

磁盘帧格式（大端）：
    MAGIC(2) = b'WL'
    TYPE(1)            帧类型
    HEADER_LEN(4)      JSON 头长度
    HEADER             UTF-8 JSON
    BODY_LEN(8)        正文长度（可为 0）
    BODY               原始字节
    CRC32(4)           从 TYPE 到 BODY 末尾的 CRC32

所有 append 都 fsync；打开日志时按帧顺序重放，遇到撕裂/CRC 错误的尾帧即截断，
保证“强杀后最后一条不完整记录被丢弃，此前已确认的记录全部可恢复”。
"""

from __future__ import annotations

import json
import os
import struct
import threading
import zlib
from typing import Callable, Optional, Tuple

MAGIC = b"WL"
HEADER_STRUCT = struct.Struct(">2sBLI")  # magic, type, header_len, crc（crc 先占位）
BODY_LEN_STRUCT = struct.Struct(">Q")

# 帧类型
TYPE_UPLOAD = 1      # 波形上传（头含元数据，正文为波形字节）
TYPE_RECEIPT = 2     # 档案室回执（仅头，无正文）
TYPE_TOMBSTONE = 3   # 回收墓碑：正文已释放，元数据保留
TYPE_EVENT = 4       # 回收事件（仅头）

_TORN = "torn"


class FrameError(Exception):
    """帧损坏（撕裂尾、CRC 不符、魔数错误）。"""


def encode_frame(frame_type: int, header: dict, body: bytes = b"") -> bytes:
    header_bytes = json.dumps(header, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    crc = zlib.crc32(bytes([frame_type]))
    crc = zlib.crc32(struct.pack(">I", len(header_bytes)), crc)
    crc = zlib.crc32(header_bytes, crc)
    crc = zlib.crc32(struct.pack(">Q", len(body)), crc)
    if body:
        crc = zlib.crc32(body, crc)
    return (
        HEADER_STRUCT.pack(MAGIC, frame_type, len(header_bytes), crc)
        + header_bytes
        + BODY_LEN_STRUCT.pack(len(body))
        + body
    )


def read_frames(
    path: str,
    on_frame: Callable[[int, dict, bytes, int, int], None],
) -> Tuple[int, bool]:
    """
    顺序读取一个日志文件的全部完整帧。

    每帧回调 on_frame(frame_type, header, body, frame_offset, frame_length)。
    返回 (有效字节数, 是否遇到撕裂尾)。遇到撕裂尾时有效字节数之前的帧全部有效，
    调用方可据此截断文件。
    """
    valid = 0
    torn = False
    if not os.path.exists(path):
        return 0, False
    with open(path, "rb") as f:
        while True:
            frame_offset = f.tell()
            head = f.read(HEADER_STRUCT.size)
            if not head:
                break
            if len(head) < HEADER_STRUCT.size:
                torn = True
                break
            magic, ftype, hlen, want_crc = HEADER_STRUCT.unpack(head)
            if magic != MAGIC:
                raise FrameError("魔数错误: %r" % (path,))
            hbuf = f.read(hlen)
            if len(hbuf) < hlen:
                torn = True
                break
            blen_buf = f.read(BODY_LEN_STRUCT.size)
            if len(blen_buf) < BODY_LEN_STRUCT.size:
                torn = True
                break
            (blen,) = BODY_LEN_STRUCT.unpack(blen_buf)
            body = f.read(blen) if blen else b""
            if len(body) < blen:
                torn = True
                break
            crc = zlib.crc32(bytes([ftype]))
            crc = zlib.crc32(struct.pack(">I", hlen), crc)
            crc = zlib.crc32(hbuf, crc)
            crc = zlib.crc32(blen_buf, crc)
            if body:
                crc = zlib.crc32(body, crc)
            if crc != want_crc:
                torn = True
                break
            try:
                header = json.loads(hbuf.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                torn = True
                break
            frame_length = f.tell() - frame_offset
            on_frame(ftype, header, body, frame_offset, frame_length)
            valid = f.tell()
    return valid, torn


def fsync_dir(path: str) -> None:
    """fsync 目录，保证 rename/unlink/创建新文件的元数据落盘。"""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class WalWriter:
    """单个 WAL 文件的追加写句柄：内部带锁、每次写后 fsync。"""

    def __init__(self, path: str):
        self.path = path
        self.lock = threading.Lock()
        self.f = open(path, "ab")
        self.size = os.fstat(self.f.fileno()).st_size

    def append(self, frame: bytes, fsync: bool = True) -> int:
        with self.lock:
            offset = self.size
            self.f.write(frame)
            if fsync:
                self.f.flush()
                os.fsync(self.f.fileno())
            self.size += len(frame)
            return offset

    def current_size(self) -> int:
        return self.size

    def close(self) -> None:
        with self.lock:
            try:
                self.f.flush()
                os.fsync(self.f.fileno())
            finally:
                self.f.close()


def truncate_torn(path: str, valid_bytes: int) -> None:
    """把日志文件截断到最后一个完整帧的末尾。"""
    with open(path, "r+b") as f:
        f.truncate(valid_bytes)
        f.flush()
        os.fsync(f.fileno())


def replace_file(old_path: str, tmp_path: str, dir_path: str) -> None:
    """原子替换：rename + 目录 fsync。"""
    os.replace(tmp_path, old_path)
    fsync_dir(dir_path)
