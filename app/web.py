"""值班录音快照演示服务。

REST API：
  GET  /                       快照网页
  GET  /api/state              分卷/恢复点/作业/当前下载包总览
  POST /api/recordings/begin   写入样例录音音频块（之后可暂停）
  POST /api/recordings/finish  补写定位索引（继续第二阶段）
  POST /api/snapshots          创建快照（?fail_second_volume=1 注入第二卷失败）
  POST /api/snapshots/<id>/pause|resume
  GET  /api/snapshots/<id>     查询单个作业
  GET  /download               下载当前完整快照 tar.gz
"""

from __future__ import annotations

import io
import math
import os
import struct
import time
import wave
import zlib

from flask import Flask, jsonify, request, send_file, send_from_directory

from .snapshot import SnapshotManager
from .storage import INDEX_RECORD_SIZE, VolumeStorage

DATA_DIR = os.environ.get("DATA_DIR", "/data")
SNAP_DIR = os.path.join(DATA_DIR, "snapshots")

app = Flask(__name__)
storage = VolumeStorage(os.path.join(DATA_DIR, "volumes"))
manager = SnapshotManager(storage, SNAP_DIR)


# ---------- 样例录音：内存里生成短小 WAV，不依赖第三方音频库 ----------


def make_sample_wav(rec_id: str, duration_ms: int = 400) -> bytes:
    """生成一段带 rec_id 特征频率的 8kHz 单声道 16bit PCM WAV。"""
    rate = 8000
    frames = int(rate * duration_ms / 1000)
    # 用 rec_id 哈希派生基频，保证每条录音内容不同、可校验
    seed = zlib.crc32(rec_id.encode()) & 0xFFFF
    freq = 220 + (seed % 440)
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(rate)
        amp = 12000
        for i in range(frames):
            # 基频 + 轻微二次谐波，避免完全单调
            v = (
                amp * 0.8 * math.sin(2 * math.pi * freq * i / rate)
                + amp * 0.2 * math.sin(2 * math.pi * freq * 2 * i / rate)
            )
            wf.writeframesraw(struct.pack("<h", int(v)))
    return buf.getvalue()


# ---------- 页面 ----------


@app.get("/")
def index():
    return send_from_directory(
        os.path.join(os.path.dirname(__file__), "static"), "index.html"
    )


# ---------- 状态 ----------


@app.get("/api/state")
def api_state():
    rp = storage.recovery_point()
    return jsonify(
        {
            "volumes": {
                "audio_path": storage.audio_path,
                "index_path": storage.index_path,
                "audio_size": storage.audio_size(),
                "index_size": storage.index_size(),
                "index_record_size": INDEX_RECORD_SIZE,
                "index_count": storage.index_count(),
            },
            "recovery_point": rp,
            "pending": storage.pending_ids(),
            "jobs": manager.list_jobs(),
            "current": manager.current_snapshot(),
        }
    )


# ---------- 两阶段写入 ----------


@app.post("/api/recordings/begin")
def api_begin():
    body = request.get_json(silent=True) or {}
    rec_id = body.get("rec_id") or f"rec-{int(time.time()*1000):x}"
    duration_ms = int(body.get("duration_ms", 400))
    payload = make_sample_wav(rec_id, duration_ms)
    try:
        rec = storage.begin_write(rec_id, payload)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    return jsonify(
        {
            "stage": "audio_written_index_pending",
            "record": rec.to_dict(),
            "pending": storage.pending_ids(),
            "hint": "音频已落 audio.vol，索引尚未写入；可稍后调用 /finish",
        }
    )


@app.post("/api/recordings/finish")
def api_finish():
    body = request.get_json(silent=True) or {}
    rec_id = body.get("rec_id")
    if not rec_id:
        return jsonify({"error": "缺少 rec_id"}), 400
    try:
        rec = storage.finish_write(rec_id)
    except KeyError as exc:
        return jsonify({"error": str(exc)}), 404
    return jsonify(
        {
            "stage": "complete",
            "record": rec.to_dict(),
            "index_count": storage.index_count(),
        }
    )


# ---------- 快照 ----------


@app.post("/api/snapshots")
def api_create_snapshot():
    fail = request.args.get("fail_second_volume") in ("1", "true", "yes")
    job = manager.create_snapshot(fail_second_volume=fail)
    return jsonify(job.to_dict()), 202


@app.get("/api/snapshots/<job_id>")
def api_get_snapshot(job_id):
    job = manager.get_job(job_id)
    if job is None:
        return jsonify({"error": "作业不存在"}), 404
    return jsonify(job.to_dict())


@app.post("/api/snapshots/<job_id>/pause")
def api_pause(job_id):
    try:
        job = manager.pause(job_id)
    except KeyError as exc:
        return jsonify({"error": str(exc)}), 404
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 409
    return jsonify(job.to_dict())


@app.post("/api/snapshots/<job_id>/resume")
def api_resume(job_id):
    try:
        job = manager.resume(job_id)
    except KeyError as exc:
        return jsonify({"error": str(exc)}), 404
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 409
    return jsonify(job.to_dict())


@app.get("/download")
def api_download():
    cur = manager.current_snapshot()
    if cur is None:
        return jsonify({"error": "尚无完整快照可下载"}), 404
    return send_file(
        cur["path"],
        mimetype="application/gzip",
        as_attachment=True,
        download_name=f"snapshot-{cur['job_id']}.tar.gz",
    )


@app.post("/api/test/reset")
def api_test_reset():
    """仅测试用：清空分卷、快照与作业，保证测试间隔离（需 ENABLE_TEST_RESET=1）。"""
    if os.environ.get("ENABLE_TEST_RESET") != "1":
        return jsonify({"error": "测试重置未启用"}), 403
    import shutil

    base = DATA_DIR
    if not os.path.isdir(base):
        return jsonify({"error": "数据目录不存在"}), 400
    shutil.rmtree(os.path.join(base, "volumes"), ignore_errors=True)
    shutil.rmtree(os.path.join(base, "snapshots"), ignore_errors=True)
    global storage, manager
    storage = VolumeStorage(os.path.join(base, "volumes"))
    manager = SnapshotManager(storage, SNAP_DIR)
    return jsonify({"reset": True, "data_dir": base})


def main():
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))


if __name__ == "__main__":
    main()
