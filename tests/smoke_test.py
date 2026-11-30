#!/usr/bin/env python3 -I
"""端到端冒烟测试（只用标准库，可在容器外跑）。

覆盖验收点：
  1. 两阶段写入：音频先落盘、索引后补，快照等待已开写录音写完两卷
  2. 交错写入：快照等待期间继续写新录音，新录音只进后续快照
  3. 暂停/恢复复制，暂停期间新录音照常完成
  4. 模拟第二卷复制失败：失败作业不替换下载包，上一份完整快照仍可下载
  5. 下载包内 index.vol 的每条索引都能定位同包 audio.vol 的对应字节（CRC 校验）

用法：python3 -I tests/smoke_test.py [base_url]
"""

from __future__ import annotations

import io
import json
import os
import struct
import sys
import tarfile
import time
import urllib.error
import urllib.request
import wave
import zlib

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
PASS, FAIL = 0, 0
# 与 app/storage.py 保持一致
INDEX_STRUCT = struct.Struct("<4s16sQQdI16x")


def check(cond: bool, name: str, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name} {detail}")


def call(method: str, path: str, body: dict | None = None, timeout: int = 10):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def wait_job(job_id: str, expect: str, timeout: float = 40.0) -> dict:
    deadline = time.time() + timeout
    last = {}
    while time.time() < deadline:
        _, last = call("GET", f"/api/snapshots/{job_id}")
        if last.get("status") in ("done", "failed"):
            break
        time.sleep(0.1)
    check(last.get("status") == expect, f"作业 {job_id[:8]} 终态为 {expect}",
          f"实际: {last.get('status')} {last.get('error','')}")
    return last


def state() -> dict:
    _, s = call("GET", "/api/state")
    return s


def parse_index(blob: bytes) -> list[dict]:
    out = []
    for i in range(0, len(blob), INDEX_STRUCT.size):
        magic, rid, off, length, ts, crc = INDEX_STRUCT.unpack(
            blob[i : i + INDEX_STRUCT.size]
        )
        assert magic == b"IDX1", f"坏魔数 @{i}"
        out.append(
            {
                "rec_id": rid.rstrip(b"\x00").decode(),
                "offset": off,
                "length": length,
                "crc32": crc,
            }
        )
    return out


def verify_bundle(tar_bytes: bytes, expect_records: int, tag: str) -> dict:
    """解开下载包到内存并校验：索引可定位同包音频、CRC 一致、音频是合法 WAV。"""
    tf = tarfile.open(fileobj=io.BytesIO(tar_bytes), mode="r:gz")
    members = {m.name: m for m in tf.getmembers()}
    check(
        set(members) == {"audio.vol", "index.vol", "manifest.json"},
        f"[{tag}] 下载包包含 audio/index/manifest 三件套",
        f"实际: {sorted(members)}",
    )
    audio = tf.extractfile("audio.vol").read()
    index = tf.extractfile("index.vol").read()
    manifest = json.loads(tf.extractfile("manifest.json").read())
    records = parse_index(index)
    check(len(records) == expect_records,
          f"[{tag}] 包内索引 {expect_records} 条", f"实际 {len(records)}")
    check(manifest["recovery_point"]["index_records"] == expect_records,
          f"[{tag}] manifest 恢复点记录数一致")
    check(manifest["volumes"]["audio.vol"]["size"] == len(audio)
          and manifest["volumes"]["index.vol"]["size"] == len(index),
          f"[{tag}] manifest 卷大小与实际一致")

    all_ok = True
    for r in records:
        end = r["offset"] + r["length"]
        if end > len(audio):
            all_ok = False
            continue
        chunk = audio[r["offset"]:end]
        if (zlib.crc32(chunk) & 0xFFFFFFFF) != r["crc32"] or len(chunk) != r["length"]:
            all_ok = False
    check(all_ok, f"[{tag}] 每条索引都能在同包音频定位且 CRC32 匹配")

    # 恢复点音频截断点 = 最后一条索引结尾，尾部未建索引数据不得入包
    if records:
        cut = records[-1]["offset"] + records[-1]["length"]
        check(cut == len(audio),
              f"[{tag}] 音频恰截到最后索引位置（无未建索引尾巴）",
              f"cut={cut} size={len(audio)}")
        # 抽第一条录音验证是合法 WAV
        first = records[0]
        wav_bytes = audio[first["offset"]:first["offset"] + first["length"]]
        try:
            with wave.open(io.BytesIO(wav_bytes), "rb") as wf:
                check(wf.getframerate() == 8000 and wf.getnchannels() == 1,
                      f"[{tag}] 定位出的音频块是合法 8kHz 单声道 WAV")
        except wave.Error as exc:
            check(False, f"[{tag}] WAV 可解析", str(exc))
    return {"records": records, "manifest": manifest}


def main() -> int:
    print(f"== 冒烟测试目标: {BASE} ==")
    # 测试隔离：要求服务以 ENABLE_TEST_RESET=1 启动，先清空旧数据
    st, body = call("POST", "/api/test/reset")
    check(st == 200, "测试环境已重置 /api/test/reset", f"HTTP {st}: {body}")
    st, body = call("GET", "/api/state")
    check(st == 200, "服务健康 /api/state")
    if st != 200:
        return 1
    base_records = state()["volumes"]["index_count"]
    # rec_id 索引字段上限 16 字节，用短前缀保证不撞截断
    run_tag = f"{int(time.time()*1000) % 0xFFFFFF:06x}"
    print(f"-- 起点：已有 {base_records} 条索引，本轮后缀 {run_tag}")

    def rid(letter: str) -> str:
        return f"s{run_tag}{letter}"  # 8 字符，如 sa1f2e3A

    def must_ok(status: int, where: str, accepted=(200,)) -> None:
        check(status in accepted, f"{where} 返回 {sorted(accepted)}",
              f"实际 HTTP {status}")

    # ---------- 场景 1：两阶段写入 + 快照等待 ----------
    print("-- 场景1：音频先写、暂停，再补索引；快照须等待两卷齐备")
    a_id, b_id, c_id = rid("A"), rid("B"), rid("C")
    st, b1 = call("POST", "/api/recordings/begin", {"rec_id": a_id})
    must_ok(st, "A begin")
    check(a_id in state()["pending"], "A 音频已写、索引处于 pending（暂停态）")
    st, snap1 = call("POST", "/api/snapshots")
    must_ok(st, "创建快照1", accepted=(200, 202))
    # 轮询等待作业确认抓住 A（不依赖固定 sleep）
    saw_waiting = False
    for _ in range(100):
        _, job1 = call("GET", f"/api/snapshots/{snap1['id']}")
        if job1.get("status") == "waiting" and a_id in job1.get("waited_for", []):
            saw_waiting = True
            break
        if job1.get("status") in ("copying", "paused", "packaging", "done", "failed"):
            break
        time.sleep(0.02)
    check(saw_waiting, "快照抓住了开始时已开写的 A，处于等待状态")
    # 等待期间交错写入新录音 B（音频阶段），B 不应进本次快照
    st, b2 = call("POST", "/api/recordings/begin", {"rec_id": b_id})
    must_ok(st, "B begin（交错写入）")
    check(b_id in state()["pending"], "交错：等待期间 B 的音频也开写了")
    time.sleep(0.3)
    _, job1b = call("GET", f"/api/snapshots/{snap1['id']}")
    check(job1b["status"] == "waiting", "A 未补索引前快照一直等待")
    st, _ = call("POST", "/api/recordings/finish", {"rec_id": a_id})
    must_ok(st, "A finish")
    job1done = wait_job(snap1["id"], "done")
    check(job1done["recovery_point"]["index_records"] == base_records + 1,
          "恢复点只含 A，不含等待期间开写的 B（新录音只进后续快照）")
    # B 补完
    st, _ = call("POST", "/api/recordings/finish", {"rec_id": b_id})
    must_ok(st, "B finish")

    # 下载并校验第一份包
    with urllib.request.urlopen(BASE + "/download", timeout=15) as r:
        tar1 = r.read()
        dl_name = r.headers.get("Content-Disposition", "")
    check(snap1["id"] in dl_name, "下载文件名带快照 id")
    info1 = verify_bundle(tar1, base_records + 1, "快照1")
    rec_ids_1 = {r["rec_id"] for r in info1["records"]}
    check(a_id in rec_ids_1 and b_id not in rec_ids_1,
          "快照1 含 A 不含 B")

    # ---------- 场景 2：暂停/恢复复制，期间新录音照常写完 ----------
    print("-- 场景2：复制可暂停；暂停期间新录音 C 照常写完，只进后续快照")
    st, snap2 = call("POST", "/api/snapshots")
    must_ok(st, "创建快照2", accepted=(200, 202))
    paused = False
    deadline = time.time() + 10
    while time.time() < deadline:
        _, j = call("GET", f"/api/snapshots/{snap2['id']}")
        if j["status"] in ("copying", "waiting"):
            pst, _ = call("POST", f"/api/snapshots/{snap2['id']}/pause")
            check(pst == 200, "暂停请求返回 200")
            paused = True
            break
        time.sleep(0.02)
    check(paused, "快照2 已暂停")
    time.sleep(0.3)
    _, jp = call("GET", f"/api/snapshots/{snap2['id']}")
    check(jp["paused"] is True, "查询状态显示 paused")
    frozen_audio = jp["audio_copied"]
    # 暂停期间完整写入 C（音频+索引）
    st, _ = call("POST", "/api/recordings/begin", {"rec_id": c_id})
    must_ok(st, "C begin（暂停期间）")
    st, _ = call("POST", "/api/recordings/finish", {"rec_id": c_id})
    must_ok(st, "C finish（暂停期间）")
    check(c_id not in state()["pending"], "暂停期间 C 两卷照常写完")
    time.sleep(0.4)
    _, jp2 = call("GET", f"/api/snapshots/{snap2['id']}")
    check(jp2["audio_copied"] == frozen_audio, "暂停期间复制进度不前进")
    rst, _ = call("POST", f"/api/snapshots/{snap2['id']}/resume")
    # 小数据量下恢复请求可能刚好与作业完成竞态（409），二者都算合法
    check(rst in (200, 409), "恢复请求被接受（200 或完成竞态 409）", f"HTTP {rst}")
    job2 = wait_job(snap2["id"], "done")
    check(job2["recovery_point"]["index_records"] == base_records + 2,
          "快照2 恢复点含 A+B 不含 C（C 只进后续快照）")

    # ---------- 场景 3：第二卷复制失败，上一份完整快照仍可下载 ----------
    print("-- 场景3：注入第二卷复制失败，发布点保持上一份完整快照")
    _, snap3 = call("POST", "/api/snapshots?fail_second_volume=1")
    job3 = wait_job(snap3["id"], "failed")
    check("第二卷" in (job3.get("error") or ""), "失败原因指向第二卷复制",
          job3.get("error", ""))
    cur = state()["current"]
    check(cur is not None and cur["job_id"] == snap2["id"],
          "失败后下载包仍指向上一份成功快照（未被失败作业替换）")
    # 失败作业的暂存目录保留（index 只复制了一部分），且没有产出 tar
    check(job3["path"] is None, "失败作业未生成下载包")
    check(job3["index_copied"] < job3["index_total"] or job3["index_total"] == 0,
          "第二卷确实在复制完成前中断")
    with urllib.request.urlopen(BASE + "/download", timeout=15) as r:
        tar_after_fail = r.read()
    check(len(tar_after_fail) > 0,
          "失败后 /download 仍返回完整快照（可正常下载）")
    verify_bundle(tar_after_fail, base_records + 2, "失败后仍可下载的包")

    # ---------- 场景 4：失败后下一次成功快照恢复发布，并纳入 C ----------
    print("-- 场景4：故障排除后新快照成功，C 进入新包")
    _, snap4 = call("POST", "/api/snapshots")
    job4 = wait_job(snap4["id"], "done")
    check(job4["recovery_point"]["index_records"] == base_records + 3,
          "快照4 恢复点含 A+B+C")
    with urllib.request.urlopen(BASE + "/download", timeout=15) as r:
        tar4 = r.read()
    info4 = verify_bundle(tar4, base_records + 3, "快照4")
    rec_ids_4 = {r["rec_id"] for r in info4["records"]}
    check({a_id, b_id, c_id} <= rec_ids_4, "快照4 含 A/B/C")

    print(f"\n== 结果：{PASS} 通过，{FAIL} 失败 ==")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
