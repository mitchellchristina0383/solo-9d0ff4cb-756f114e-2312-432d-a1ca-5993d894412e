#!/usr/bin/env python3 -I
"""端到端冒烟测试（只用标准库，可在容器外跑）。

覆盖验收点：
  1. 两阶段写入：音频先落盘、索引后补，快照等待已开写录音写完两卷
  2. 交错写入：快照等待期间继续写新录音，新录音只进后续快照
  3. 暂停/恢复复制，暂停期间新录音照常完成
  4. 模拟第二卷复制失败：失败作业不替换下载包，上一份完整快照仍可下载
  5. 反序补索引：A 先写音频、B 后写，却先补 B 再补 A；包内索引与清单同批，
     每条索引都能定位同包音频（CRC 校验），音频截断点覆盖先补索引的录音
  6. 快照等待 F 补索引期间新录音 G 先写完：G 只进后续快照
  7. 两个快照排队时新录音先写完：受理边界决定归属，I 只进后续快照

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

    # 恢复点音频截断点 = 本批索引覆盖到的最大结尾。索引可能反序补写
    # （先补后写音频的 B、再补先写音频的 A），因此不能用“最后一条索引结尾”；
    # 但必须覆盖全部入包索引，且不得带入未建索引的音频尾巴。
    if records:
        cut = max(r["offset"] + r["length"] for r in records)
        check(cut == len(audio),
              f"[{tag}] 音频截断点覆盖全部索引且无未建索引尾巴",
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


def read_job_bundle(job: dict) -> bytes | None:
    """读取某个作业产出的下载包：优先用作业 path（本机测试），
    若该作业正是当前发布点则回退到 /download。"""
    path = job.get("path")
    if path and os.path.isfile(path):
        with open(path, "rb") as f:
            return f.read()
    cur = state().get("current")
    if cur and cur.get("job_id") == job.get("id"):
        with urllib.request.urlopen(BASE + "/download", timeout=15) as r:
            return r.read()
    return None


def verify_job_bundle(job: dict, expect_records: int, tag: str) -> dict:
    tar_bytes = read_job_bundle(job)
    check(tar_bytes is not None, f"[{tag}] 能取到该作业的下载包")
    return verify_bundle(tar_bytes or b"", expect_records, tag)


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

    # ---------- 场景 5：反序补索引（A 先写音频、B 后写，却先补 B 再补 A） ----------
    print("-- 场景5：A/B 先写音频，按 B、A 反序补索引；包内索引与清单须同批且可定位")
    d_id, e_id = rid("D"), rid("E")
    st, _ = call("POST", "/api/recordings/begin", {"rec_id": d_id})
    must_ok(st, "D begin（先写音频）")
    st, _ = call("POST", "/api/recordings/begin", {"rec_id": e_id})
    must_ok(st, "E begin（后写音频，位于 D 之后）")
    st, _ = call("POST", "/api/recordings/finish", {"rec_id": e_id})
    must_ok(st, "E finish（先补索引）")
    st, _ = call("POST", "/api/recordings/finish", {"rec_id": d_id})
    must_ok(st, "D finish（后补索引）")
    _, snap5 = call("POST", "/api/snapshots")
    job5 = wait_job(snap5["id"], "done")
    check(job5["recovery_point"]["index_records"] == base_records + 5,
          "快照5 恢复点含 D/E（反序补索引不丢记录）")
    with urllib.request.urlopen(BASE + "/download", timeout=15) as r:
        tar5 = r.read()
    info5 = verify_bundle(tar5, base_records + 5, "快照5")
    # 包内 index.vol 与 manifest.records 必须是同一批（rec_id+offset+length）
    manifest_recs = [
        (r["rec_id"], r["offset"], r["length"]) for r in info5["manifest"]["records"]
    ]
    index_recs = [
        (r["rec_id"], r["offset"], r["length"]) for r in info5["records"]
    ]
    check(manifest_recs == index_recs,
          "快照5 manifest 索引与包内 index.vol 逐条一致")
    d_rec = next(r for r in info5["records"] if r["rec_id"] == d_id)
    e_rec = next(r for r in info5["records"] if r["rec_id"] == e_id)
    check(d_rec["offset"] < e_rec["offset"],
          "快照5 D 的音频偏移在 E 之前（写入顺序保持）")
    check(e_rec["offset"] + e_rec["length"] == len(
              tarfile.open(fileobj=io.BytesIO(tar5), mode="r:gz")
              .extractfile("audio.vol").read()),
          "快照5 音频截断点覆盖先补索引的 E（不再按最后一条索引结尾截断）")

    # ---------- 场景 6：等待期间新录音抢先补索引，不得混入本快照 ----------
    print("-- 场景6：快照等 F 补索引时，新录音 G 先写完；G 只进后续快照")
    f_id, g_id = rid("F"), rid("G")
    st, _ = call("POST", "/api/recordings/begin", {"rec_id": f_id})
    must_ok(st, "F begin（快照受理前已开写）")
    _, snap6 = call("POST", "/api/snapshots")
    # 确认快照已受理并抓住 F
    waited_for_f = False
    for _ in range(100):
        _, j = call("GET", f"/api/snapshots/{snap6['id']}")
        if f_id in j.get("waited_for", []):
            waited_for_f = True
            if j["status"] == "waiting":
                break
        if j["status"] in ("copying", "paused", "packaging", "done", "failed"):
            break
        time.sleep(0.02)
    check(waited_for_f, "快照6 受理时抓住已开写的 F")
    # 等待期间：G 完整写完（音频+索引），索引先于 F 落盘
    st, _ = call("POST", "/api/recordings/begin", {"rec_id": g_id})
    must_ok(st, "G begin（等待期间）")
    st, _ = call("POST", "/api/recordings/finish", {"rec_id": g_id})
    must_ok(st, "G finish（抢先于 F 补索引）")
    st, _ = call("POST", "/api/recordings/finish", {"rec_id": f_id})
    must_ok(st, "F finish")
    job6 = wait_job(snap6["id"], "done")
    check(job6["recovery_point"]["index_records"] == base_records + 6,
          "快照6 恢复点只含受理前的 6 条，不含 G")
    with urllib.request.urlopen(BASE + "/download", timeout=15) as r:
        tar6 = r.read()
    info6 = verify_bundle(tar6, base_records + 6, "快照6")
    ids6 = {r["rec_id"] for r in info6["records"]}
    check(f_id in ids6 and g_id not in ids6,
          "快照6 含 F 不含 G（等待期间新写完的录音不混入）")
    # 后续快照应包含 G
    _, snap7 = call("POST", "/api/snapshots")
    job7 = wait_job(snap7["id"], "done")
    check(job7["recovery_point"]["index_records"] == base_records + 7,
          "快照7 纳入 G")
    with urllib.request.urlopen(BASE + "/download", timeout=15) as r:
        tar7 = r.read()
    info7 = verify_bundle(tar7, base_records + 7, "快照7")
    check(g_id in {r["rec_id"] for r in info7["records"]}, "快照7 含 G")

    # ---------- 场景 7：排队 + 受理边界在复制开始前已冻结 ----------
    print("-- 场景7：两个快照排队时新录音先写完；受理前已写音频的 H 两份都含，"
          "受理后才开写的 I 只进后续快照")
    h_id, i_id = rid("H"), rid("I")
    st, _ = call("POST", "/api/recordings/begin", {"rec_id": h_id})
    must_ok(st, "H begin（两个快照受理前，音频已写）")
    _, snap8 = call("POST", "/api/snapshots")
    _, snap9 = call("POST", "/api/snapshots")
    # 排队期间：H 补索引；I 新开写并完整写完
    st, _ = call("POST", "/api/recordings/finish", {"rec_id": h_id})
    must_ok(st, "H finish（排队期间）")
    st, _ = call("POST", "/api/recordings/begin", {"rec_id": i_id})
    must_ok(st, "I begin（两快照受理后才开写）")
    st, _ = call("POST", "/api/recordings/finish", {"rec_id": i_id})
    must_ok(st, "I finish（排队期间，先于前一个快照复制）")
    job8 = wait_job(snap8["id"], "done")
    job9 = wait_job(snap9["id"], "done")
    # 受理时 H 的音频已写入：两个快照都应等 H 补索引并纳入 H
    check(job8["recovery_point"]["index_records"] == base_records + 8,
          "排队快照8 含受理前已写音频的 H")
    check(job9["recovery_point"]["index_records"] == base_records + 8,
          "排队快照9 同样含受理时已写音频的 H")
    check(h_id in job8["waited_for"] and h_id in job9["waited_for"],
          "两个快照都恰当地等待 H 补索引")
    for tag, job in (("快照8", job8), ("快照9", job9)):
        info = verify_job_bundle(job, base_records + 8, tag)
        ids = {r["rec_id"] for r in info["records"]}
        check(h_id in ids and i_id not in ids,
              f"{tag} 含 H 不含 I（I 在受理后才开写，只进后续快照）")

    # 后续快照才纳入 I
    _, snap10 = call("POST", "/api/snapshots")
    job10 = wait_job(snap10["id"], "done")
    check(job10["recovery_point"]["index_records"] == base_records + 9,
          "后续快照10 纳入 I")
    with urllib.request.urlopen(BASE + "/download", timeout=15) as r:
        tar10 = r.read()
    info10 = verify_bundle(tar10, base_records + 9, "快照10")
    ids10 = {r["rec_id"] for r in info10["records"]}
    check(h_id in ids10 and i_id in ids10, "快照10 含 H 和 I")

    print(f"\n== 结果：{PASS} 通过，{FAIL} 失败 ==")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
