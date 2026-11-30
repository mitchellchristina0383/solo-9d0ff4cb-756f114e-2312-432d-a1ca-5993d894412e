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
from typing import Optional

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
      1. begin_write() 把音频追加到 audio.vol
      2. finish_write() 把定位记录追加到 index.vol

    音频已写完、索引尚未写入的记录保存在内存 pending 表中；快照必须等
    受理时已开写的这批录音补齐索引后，才能冻结入包计划。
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
        """待补索引的 rec_id（按音频写入顺序）。"""
        with self._lock:
            return sorted(self._pending.keys())

    def pending_tokens(self) -> list[tuple[str, int]]:
        """待补索引录音的唯一 token：(rec_id, audio_offset)。

        每个 rec_id 在 pending 中只有一条；offset 是它在 audio.vol 中的唯一
        身份，用于快照冻结时精确匹配，避免后续同批新写入复用 rec_id 时误配。
        """
        with self._lock:
            return sorted((rid, rec.offset) for rid, rec in self._pending.items())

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
        """第二阶段：把定位记录追加进 index.vol，离开 pending。"""
        with self._lock:
            rec = self._pending.pop(rec_id, None)
            if rec is None:
                raise KeyError(f"没有待补索引的录音 {rec_id}")
            with open(self.index_path, "ab") as f:
                f.write(rec.pack())
                f.flush()
                os.fsync(f.fileno())
            return rec

    def wait_pending(
        self, tokens: set[tuple[str, int]], timeout: float = 30.0
    ) -> list[str]:
        """等待指定 token 的录音全部补齐索引。

        token = (rec_id, audio_offset)，只等快照受理时已开写的那批；
        期间新开写的录音（即使复用同一 rec_id）不影响本次等待，只进后续快照。
        返回超时后仍未完成的 "rec_id@offset" 列表（正常情况下为空）。
        """
        deadline = time.time() + timeout
        while True:
            with self._lock:
                live = {(rid, rec.offset) for rid, rec in self._pending.items()}
                stuck = sorted(
                    f"{rid}@{off}" for rid, off in tokens if (rid, off) in live
                )
            if not stuck or time.time() >= deadline:
                return stuck
            time.sleep(0.05)

    # ---------- 共同恢复点 ----------

    def recovery_point(self) -> dict:
        """计算当前共同恢复点（用于状态展示）。

        - index 截断点 = 完整索引记录边界。
        - audio 截断点 = 全部索引覆盖到的最大 offset+length，**而不是最后一条
          索引的结尾**。录音可能先写 A 后写 B，却先补 B 的索引再补 A 的索引：
          B 在 audio.vol 中位于 A 之后，若按“最后一条索引结尾”截断，B 的索引
          会指向包外。取覆盖到的最大结尾才能保证每条入包索引都能在包内定位。
        """
        with self._lock:
            records = self.read_records()
            index_cut = len(records) * INDEX_RECORD_SIZE
            audio_cut = max(
                (r.offset + r.length for r in records), default=0
            )
            return {
                "index_records": len(records),
                "index_cut_bytes": index_cut,
                "audio_cut_bytes": audio_cut,
                "audio_total_bytes": self.audio_size(),
                "index_total_bytes": self.index_size(),
                "pending": self.pending_ids(),
            }

    # ---------- 快照冻结：受理边界 ----------

    def snapshot_boundary(self) -> "SnapshotBoundary":
        """快照创建请求被受理时调用一次，原子抓取写入边界。

        - index_records: 此刻 index.vol 中完整记录（受理前已补索引的录音）
        - pending_tokens: 此刻已写音频、未补索引的录音 token（rec_id, offset）
        - audio_cut: 这批录音在 audio.vol 中覆盖到的最大结尾
        边界一旦抓下即冻结，随后写入的录音（哪怕在等待期间先写完）都不属于
        本快照，只进后续快照。
        """
        with self._lock:
            records = self.read_records()
            pending = list(self._pending.values())
            tokens = frozenset((rec.rec_id, rec.offset) for rec in pending)
            audio_cut = max(
                [r.offset + r.length for r in records]
                + [rec.offset + rec.length for rec in pending],
                default=0,
            )
            return SnapshotBoundary(
                index_records=len(records),
                pending_tokens=tokens,
                audio_cut_bytes=audio_cut,
            )

    def plan_after_wait(
        self, boundary: "SnapshotBoundary", wait_timeout: float = 30.0
    ) -> tuple[Optional["SnapshotPlan"], list[str]]:
        """等受理时的 pending 录音补齐索引，再冻结入包计划。

        只等 boundary.pending_tokens 这批（新录音不阻塞本快照）。
        收齐后重新读 index.vol：入包索引 = 受理前的记录 + 受理时 pending、
        现已落盘的记录（按 audio_offset 精确匹配）；按 index.vol 真实顺序
        排列，音频截断点取这批索引覆盖到的最大 offset+length。

        返回 (plan, stuck)；stuck 非空表示超时且 plan 为 None。
        """
        stuck = self.wait_pending(boundary.pending_tokens, timeout=wait_timeout)
        if stuck:
            return None, stuck

        with self._lock:
            all_records = self.read_records()
            boundary_records = all_records[: boundary.index_records]
            late = all_records[boundary.index_records :]
            planned = list(boundary_records)
            planned.extend(
                rec
                for rec in late
                if (rec.rec_id, rec.offset) in boundary.pending_tokens
            )
            audio_cut = max(
                [boundary.audio_cut_bytes]
                + [r.offset + r.length for r in planned]
            )
            plan = SnapshotPlan(
                waited_for=sorted({rid for rid, _ in boundary.pending_tokens}),
                index_records=len(planned),
                index_cut_bytes=len(planned) * INDEX_RECORD_SIZE,
                audio_cut_bytes=audio_cut,
                audio_total_bytes=self.audio_size(),
                records=planned,
            )
            return plan, []


@dataclass(frozen=True)
class SnapshotBoundary:
    """快照受理瞬间冻结的写入边界。"""

    index_records: int
    pending_tokens: frozenset[tuple[str, int]]
    audio_cut_bytes: int


@dataclass
class SnapshotPlan:
    """一份快照冻结后的入包计划（由 storage.plan_after_wait 生成）。

    records      入包索引记录（顺序与 index.vol 一致）
    audio_cut    入包 audio.vol 截断字节数
    index_cut    入包 index.vol 截断字节数（= len(records) * 64）
    """

    waited_for: list[str]
    index_records: int
    index_cut_bytes: int
    audio_cut_bytes: int
    audio_total_bytes: int
    records: list[IndexRecord]
