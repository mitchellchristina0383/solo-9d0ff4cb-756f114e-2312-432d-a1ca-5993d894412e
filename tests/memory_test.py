#!/usr/bin/env python3 -I
"""复制内存不随卷大小增长的验证测试。

思路：通过 API 写入总字节数差 4 倍的两批录音，分别拍快照；
用 /proc/self 不行（服务在另一进程），因此走两条互补证据：
  1. 黑盒：快照成功且包内字节与恢复点一致（功能正确）
  2. 白盒：在本进程内直接调用 storage/snapshot 的流式复制原语，
     用 tracemalloc 测量复制期间峰值 Python 堆内存 —— 卷扩大 4 倍，
     复制峰值增量应基本持平（只允许小幅波动，阈值 2 倍）。

用法：python3 -I tests/memory_test.py [data_dir]
"""

from __future__ import annotations

import os
import shutil
import sys
import time
import tracemalloc

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.snapshot import COPY_CHUNK, SnapshotManager  # noqa: E402
from app.storage import VolumeStorage  # noqa: E402


def build_volume(data_dir: str, records: int, payload_size: int) -> VolumeStorage:
    """直接写分卷，造指定规模的数据（payload 填充可压缩的固定模式）。"""
    shutil.rmtree(data_dir, ignore_errors=True)
    storage = VolumeStorage(os.path.join(data_dir, "volumes"))
    pad = bytes((i * 7 + 3) & 0xFF for i in range(4096))
    for i in range(records):
        payload = (pad * (payload_size // len(pad) + 1))[:payload_size]
        rid = f"mem-{i:05d}"
        storage.begin_write(rid, payload)
        storage.finish_write(rid)
    return storage


def measure_copy_peak(data_dir: str, records: int, payload_size: int) -> tuple[int, int]:
    storage = build_volume(data_dir, records, payload_size)
    manager = SnapshotManager(storage, os.path.join(data_dir, "snapshots"))
    rp = storage.recovery_point()
    job = manager.create_snapshot()

    # 等到结束
    deadline = time.time() + 60
    while time.time() < deadline:
        j = manager.get_job(job.id)
        if j.status in ("done", "failed"):
            break
        time.sleep(0.05)
    assert manager.get_job(job.id).status == "done", manager.get_job(job.id).error

    # 白盒：单独再跑一次纯流式复制，测量 Python 堆峰值
    staging = os.path.join(data_dir, "probe")
    os.makedirs(staging, exist_ok=True)
    from app.snapshot import SnapshotJob

    probe = SnapshotJob("probe", False)
    tracemalloc.start()
    base_current, _ = tracemalloc.get_traced_memory()
    copied = manager._stream_copy(
        probe,
        storage.audio_path,
        os.path.join(staging, "audio.copy"),
        rp["audio_cut_bytes"],
        counter="audio",
    )
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert copied == rp["audio_cut_bytes"]
    return rp["audio_cut_bytes"], peak - base_current


def main() -> int:
    root = sys.argv[1] if len(sys.argv) > 1 else "/tmp/memtest-data"
    print(f"COPY_CHUNK 固定缓冲 = {COPY_CHUNK} 字节\n")

    size_small, peak_small = measure_copy_peak(
        os.path.join(root, "small"), records=8, payload_size=64 * 1024
    )
    size_big, peak_big = measure_copy_peak(
        os.path.join(root, "big"), records=32, payload_size=64 * 1024
    )
    ratio = size_big / size_small
    print(f"小卷: {size_small:>10,} 字节  复制期间 Python 堆峰值增量 {peak_small:>8,} 字节")
    print(f"大卷: {size_big:>10,} 字节  复制期间 Python 堆峰值增量 {peak_big:>8,} 字节")
    print(f"卷规模扩大 {ratio:.1f} 倍，堆峰值变化 {peak_big / max(peak_small,1):.2f} 倍")

    ok = peak_big <= peak_small * 2 + COPY_CHUNK
    print("\n✅ 通过：复制内存不随卷大小线性增长" if ok else
          "\n❌ 失败：复制峰值随卷大小明显增长")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
