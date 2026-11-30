"""值班录音双文件分卷存储引擎。

音频块与定位索引分别追加到两个本地文件，模拟分卷存储：
  data/audio.vol   追加音频字节
  data/index.vol   追加固定长度的定位记录

一条索引记录（struct 格式，共 64 字节）：
  magic   4s   魔数 b'IDX1'
  rec_id  16s  记录 ID（ASCII，不足补 NUL）
  offset  Q    音频块在 audio.vol 中的绝对字节偏移
  length  Q    音频块长度（字节）
  ts      d    写入完成时间戳
  crc32   I    音频块 CRC32 校验值
  保留    16x  对齐填充
"""

from __future__ import annotations

import os
import struct
import threading
import time
import zlib
from dataclasses import dataclass

INDEX_MAGIC = b"IDX1"
INDEX_RECORD_SIZE = 64
_INDEX_STRUCT = struct.Struct("<4s16sQQdI16x")
assert _INDEX_STRUCT.size == INDEX_RECORD_SIZE


@dataclass
class IndexRecord:
    rec_id: str
    offset: int
    length: int
    ts: float
    crc32: int

    def pack(self) -> bytes:
        rid = self.rec_id.encode("ascii")[:16].ljust(16, b"\x00")
        return _INDEX_STRUCT.pack(
            INDEX_MAGIC, rid, self.offset, self.length, self.ts, self.crc32
        )

    @classmethod
    def unpack(cls, buf: bytes) -> "IndexRecord":
        magic, rid, offset, length, ts, crc = _INDEX_STRUCT.unpack(buf)
        if magic != INDEX_MAGIC:
            raise ValueError(f"坏的索引记录魔数: {magic!r}")
        return cls(
            rec_id=rid.rstrip(b"\x00").decode("ascii"),
            offset=offset,
            length=length,
            ts=ts,
            crc32=crc,
        )

    def to_dict(self) -> dict:
        return {
            "rec_id": self.rec_id,
            "offset": self.offset,
            "length": self.length,
            "ts": self.ts,
            "crc32": self.crc32,
        }


class VolumeStorage:
    """管理 audio.vol / index.vol 两个分卷文件。

    写录音分两步，中间可暂停：
      1. begin_write() 锁定一个音频偏移，调用方随后 append_audio() 写音频
      2. finish_write() 把定位记录追加到 index.vol

    音频已写完、索引尚未写入的记录保存在内存 pending 集合中；
    快照必须等这些记录补齐索引后，才能定下共同恢复点。
    """

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.audio_path = os.path.join(data_dir, "audio.vol")
        self.index_path = os.path.join(data_dir, "index.vol")
        # 确保两个分卷文件都存在
        open(self.audio_path, "ab").close()
        open(self.index_path, "ab").close()
        self._lock = threading.RLock()
        # rec_id -> 已写音频元数据（等待索引落盘）
        self._pending: dict[str, IndexRecord] = {}

    # ---------- 基础查询 ----------

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    def audio_size(self) -> int:
        return os.path.getsize(self.audio_path)

    def index_size(self) -> int:
        return os.path.getsize(self.index_path)

    def index_count(self) -> int:
        size = self.index_size()
        if size % INDEX_RECORD_SIZE != 0:
            raise ValueError("index.vol 长度不是记录大小的整数倍，文件可能损坏")
        return size // INDEX_RECORD_SIZE

    def read_records(self) -> list[IndexRecord]:
        with self._lock:
            with open(self.index_path, "rb") as f:
                blob = f.read()
            records = []
            for i in range(0, len(blob), INDEX_RECORD_SIZE):
                records.append(IndexRecord.unpack(blob[i : i + INDEX_RECORD_SIZE]))
            return records

    def read_audio(self, offset: int, length: int) -> bytes:
        with self._lock:
            with open(self.audio_path, "rb") as f:
                f.seek(offset)
                return f.read(length)

    def pending_ids(self) -> list[str]:
        with self._lock:
            return sorted(self._pending.keys())

    # ---------- 两阶段写入（音频 -> 暂停 -> 索引） ----------

    def begin_write(self, rec_id: str, payload: bytes) -> IndexRecord:
        """第一阶段：把音频块追加到 audio.vol，记录进入 pending（暂停态）。"""
        if not rec_id or len(rec_id) > 16:
            raise ValueError("rec_id 不能为空且长度不能超过 16 字节")
        try:
            rec_id.encode("ascii")
        except UnicodeEncodeError as exc:
            raise ValueError("rec_id 只能包含 ASCII 字符") from exc
        with self._lock:
            if rec_id in self._pending:
                raise ValueError(f"录音 {rec_id} 已存在且尚未补写索引")
            offset = self.audio_size()
            with open(self.audio_path, "ab") as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            rec = IndexRecord(
                rec_id=rec_id,
                offset=offset,
                length=len(payload),
                ts=time.time(),
                crc32=zlib.crc32(payload) & 0xFFFFFFFF,
            )
            self._pending[rec_id] = rec
            return rec

    def finish_write(self, rec_id: str) -> IndexRecord:
        """第二阶段：把定位记录追加到 index.vol，离开 pending。"""
        with self._lock:
            rec = self._pending.pop(rec_id, None)
            if rec is None:
                raise KeyError(f"没有待补索引的录音 {rec_id}")
            with open(self.index_path, "ab") as f:
                f.write(rec.pack())
                f.flush()
                os.fsync(f.fileno())
            return rec

    def wait_pending(self, token_ids: set[str], timeout: float = 30.0) -> list[str]:
        """等待指定的（快照开始时已开写的）录音全部补齐索引。

        期间新产生的 pending 不影响本次等待，其内容只进后续快照。
        返回超时后仍未完成的 rec_id 列表（正常情况下为空）。
        """
        deadline = time.time() + timeout
        while True:
            with self._lock:
                stuck = [rid for rid in token_ids if rid in self._pending]
            if not stuck or time.time() >= deadline:
                return stuck
            time.sleep(0.05)

    # ---------- 共同恢复点 ----------

    def recovery_point(self) -> dict:
        """计算当前共同恢复点。

        以 index.vol 中完整索引记录数 n 为准；audio.vol 的截断位置由最后一条
        索引记录的 offset+length 推出。这样恢复点内每条索引都能在同包音频中
        定位到对应字节，音频尾部尚未建索引的块不属于任何恢复点。
        """
        with self._lock:
            records = self.read_records()
            index_cut = len(records) * INDEX_RECORD_SIZE
            if records:
                last = records[-1]
                audio_cut = last.offset + last.length
            else:
                audio_cut = 0
            return {
                "index_records": len(records),
                "index_cut_bytes": index_cut,
                "audio_cut_bytes": audio_cut,
                "audio_total_bytes": self.audio_size(),
                "index_total_bytes": self.index_size(),
                "pending": self.pending_ids(),
            }
