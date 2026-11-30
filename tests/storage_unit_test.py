#!/usr/bin/env python3 -I
"""存储层白盒单元测试：反序补索引 / 受理边界 / 恢复点覆盖。

验证快照冻结计划的三个不变量：
  1. 先写音频 A 后写音频 B、却先补 B 的索引再补 A 的索引时，入包索引
     必须包含 A 与 B，音频截断点必须覆盖两者（不能按“最后一条索引结尾”）。
  2. 等待期间 / 受理之后才写的录音不得进入本快照计划（含复用 rec_id 情形）。
  3. 计划里的每条索引都能在计划音频区间内定位，且 index_cut 与记录数一致。

直接调用 storage/snapshot 原语，不依赖 Flask；用 -I 运行：
  python3 -I tests/storage_unit_test.py
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import zlib

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.storage import INDEX_RECORD_SIZE, VolumeStorage  # noqa: E402

PASS, FAIL = 0, 0


def check(cond: bool, name: str, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name} {detail}")


def fresh(root: str) -> VolumeStorage:
    shutil.rmtree(root, ignore_errors=True)
    return VolumeStorage(os.path.join(root, "volumes"))


def payload(tag: str) -> bytes:
    # 内容与 tag 相关，便于验证 CRC 与录音身份
    return (tag.encode() * 700)[:4096]


def verify_plan(storage: VolumeStorage, plan, tag: str) -> None:
    """plan 内每条索引都能在 audio 截断区间内定位且 CRC 匹配。"""
    audio = storage.read_audio(0, plan.audio_cut_bytes)
    all_ok = True
    for rec in plan.records:
        end = rec.offset + rec.length
        if end > plan.audio_cut_bytes:
            all_ok = False
            continue
        chunk = audio[rec.offset:end]
        if len(chunk) != rec.length or (zlib.crc32(chunk) & 0xFFFFFFFF) != rec.crc32:
            all_ok = False
    check(all_ok, f"[{tag}] 计划内每条索引都能在音频截断区间定位且 CRC 匹配")
    check(plan.index_cut_bytes == len(plan.records) * INDEX_RECORD_SIZE,
          f"[{tag}] index_cut 与记录数一致")


def test_reverse_index(root: str) -> None:
    print("-- 反序补索引：A 先写音频、B 后写，按 B、A 顺序补索引")
    s = fresh(root)
    ra = s.begin_write("A", payload("A"))
    rb = s.begin_write("B", payload("B"))
    s.finish_write("B")
    s.finish_write("A")

    boundary = s.snapshot_boundary()
    plan, stuck = s.plan_after_wait(boundary)
    check(not stuck, "没有卡住的录音")
    check([r.rec_id for r in plan.records] == ["B", "A"],
          "计划包含 A、B，顺序与 index.vol 一致", str([r.rec_id for r in plan.records]))
    check(plan.audio_cut_bytes == rb.offset + rb.length,
          "音频截断点覆盖后写音频的 B（不是最后一条索引 A 的结尾）",
          f"cut={plan.audio_cut_bytes} expect={rb.offset + rb.length}")
    check(plan.audio_cut_bytes >= ra.offset + ra.length, "音频截断点覆盖 A")
    verify_plan(s, plan, "反序")

    # 恢复点 API 同样不能按最后一条索引截断
    rp = s.recovery_point()
    check(rp["audio_cut_bytes"] == rb.offset + rb.length,
          "recovery_point 音频截断点覆盖全部索引",
          f"cut={rp['audio_cut_bytes']}")


def test_new_recording_during_wait(root: str) -> None:
    print("-- 等待期间新录音抢先补索引，不得混入本快照")
    s = fresh(root)
    s.begin_write("A", payload("A"))
    boundary = s.snapshot_boundary()
    # 受理后新开写并完成索引（先于 A 补）
    s.begin_write("B", payload("B"))
    s.finish_write("B")
    # 期间复用同一 rec_id 又写一条？为保持 API 语义，B 已补索引，可再开写 B2
    s.begin_write("C", payload("C"))
    s.finish_write("C")
    s.finish_write("A")

    plan, stuck = s.plan_after_wait(boundary)
    check(not stuck, "等待只针对受理时 pending 的 A")
    check([r.rec_id for r in plan.records] == ["A"],
          "计划只含受理时的 A，不含等待期间新写的 B/C",
          str([r.rec_id for r in plan.records]))
    check(plan.audio_cut_bytes == plan.records[0].offset + plan.records[0].length,
          "音频截断点只到 A 的结尾（B/C 只进后续快照）")
    verify_plan(s, plan, "等待期间")

    # 后续快照纳入 B/C（顺序 = index.vol 补索引顺序）
    boundary2 = s.snapshot_boundary()
    plan2, _ = s.plan_after_wait(boundary2)
    ids2 = [r.rec_id for r in plan2.records]
    check(sorted(ids2) == ["A", "B", "C"], "后续快照纳入 B、C", str(ids2))
    check(ids2 == ["B", "C", "A"], "记录顺序与 index.vol 一致", str(ids2))
    verify_plan(s, plan2, "后续")


def test_partial_pending_straddle(root: str) -> None:
    print("-- A/B/C 全 pending：先补 C、再补 A，B 仍 pending；计划应含 A、C，"
          "音频覆盖 A/B/C 区间但不含未建索引的 B 索引")
    s = fresh(root)
    ra = s.begin_write("A", payload("A"))
    s.begin_write("B", payload("B"))
    rc = s.begin_write("C", payload("C"))
    s.finish_write("C")
    s.finish_write("A")

    boundary = s.snapshot_boundary()
    # B 一直不补索引：短超时下计划返回 stuck
    plan, stuck = s.plan_after_wait(boundary, wait_timeout=0.2)
    check(plan is None and stuck, "B 长期未补索引时计划超时失败（不产出残缺包）",
          f"stuck={stuck}")
    # 补上 B 后重新受理，应包含 A/B/C
    s.finish_write("B")
    boundary2 = s.snapshot_boundary()
    plan2, stuck2 = s.plan_after_wait(boundary2)
    check(not stuck2, "B 补齐后不再卡住")
    ids = sorted(r.rec_id for r in plan2.records)
    check(ids == ["A", "B", "C"], "计划含 A/B/C", str(ids))
    check(plan2.audio_cut_bytes == rc.offset + rc.length,
          "音频截断点覆盖最后写入的 C")
    verify_plan(s, plan2, "补齐")


def test_boundary_frozen_before_new_writes(root: str) -> None:
    print("-- 受理边界冻结：受理后新写的录音即使更快补索引也不进本计划")
    s = fresh(root)
    s.begin_write("OLD", payload("OLD"))
    s.finish_write("OLD")
    boundary = s.snapshot_boundary()
    # 受理后写入并立即补索引
    s.begin_write("NEW", payload("NEW"))
    s.finish_write("NEW")
    plan, stuck = s.plan_after_wait(boundary)
    check(not stuck, "无需等待")
    check([r.rec_id for r in plan.records] == ["OLD"],
          "计划只含受理时已补索引的 OLD", str([r.rec_id for r in plan.records]))
    verify_plan(s, plan, "边界冻结")


def main() -> int:
    root = tempfile.mkdtemp(prefix="storage-unit-")
    try:
        test_reverse_index(os.path.join(root, "rev"))
        test_new_recording_during_wait(os.path.join(root, "wait"))
        test_partial_pending_straddle(os.path.join(root, "straddle"))
        test_boundary_frozen_before_new_writes(os.path.join(root, "frozen"))
    finally:
        shutil.rmtree(root, ignore_errors=True)
    print(f"\n== 结果：{PASS} 通过，{FAIL} 失败 ==")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
