"""快照管理：把两个分卷按共同恢复点复制成可下载快照包。

复制流程（后台线程，可暂停/恢复）：
  1. 创建请求受理瞬间抓取写入边界：当时已补索引的记录 + 当时已写音频但
     未补索引的录音 token（rec_id + audio_offset）。边界一经抓取即冻结。
  2. 只等这批 pending 录音补齐索引；等待期间/之后新写的录音不阻塞本快照。
  3. 冻结入包计划：入包索引 = 受理前的记录 + 受理时 pending、现已落盘的
     记录；音频截断点 = 这批索引覆盖到的最大 offset+length（不能取最后一条
     索引的结尾，因为补索引顺序可能与音频写入顺序相反）。
  4. 固定 64KB 缓冲分块流式复制 audio.vol；index.vol 按冻结计划逐条写出
     （等待期间可能有别的录音在中间补索引，不能做前缀复制）。
     内存占用与卷大小无关；每块之间检查暂停事件。
  5. 可注入第二卷（index.vol）复制失败：失败时保留暂存目录供排查，
     绝不触碰已发布的下载包。
  6. 两卷都复制成功后写 manifest（与 index.vol 同源）、流式打 tar.gz，
     再以原子 symlink 替换发布点。

目录布局：
  data/snapshots/<id>/staging/   暂存（成功或失败都保留，失败可排查）
  data/snapshots/<id>/snapshot.tar.gz
  data/snapshots/current -> <id>/snapshot.tar.gz   下载包发布点（原子替换）
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import tarfile
import threading
import time
import uuid
from typing import Optional

from .storage import INDEX_RECORD_SIZE, VolumeStorage


def _env_int(name: str, default: int) -> int:
    try:
        return max(1, int(os.environ.get(name, default)))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return max(0.0, float(os.environ.get(name, default)))
    except (TypeError, ValueError):
        return default


# 固定分块，复制内存不随卷大小增长；可通过环境变量调小并加每块延迟，
# 便于在测试中稳定制造“复制中途”窗口
COPY_CHUNK = _env_int("COPY_CHUNK_BYTES", 64 * 1024)
COPY_CHUNK_DELAY = _env_float("COPY_CHUNK_DELAY_S", 0.0)
SNAPSHOT_TIMEOUT = 60.0
# 等待 pending 录音补索引的上限；超时作业失败，不产出残缺包
WAIT_PENDING_TIMEOUT = _env_float("SNAPSHOT_WAIT_TIMEOUT_S", SNAPSHOT_TIMEOUT)


class SnapshotJob:
    def __init__(self, job_id: str, fail_second_volume: bool):
        self.id = job_id
        self.fail_second_volume = fail_second_volume
        self.status = "waiting"  # waiting|copying|paused|packaging|done|failed
        self.message = "等待已开写的录音补齐两卷"
        self.audio_copied = 0
        self.index_copied = 0
        self.audio_total = 0
        self.index_total = 0
        self.created_at = time.time()
        self.finished_at: Optional[float] = None
        self.recovery_point: Optional[dict] = None
        self.paused_event = threading.Event()
        self.paused_event.set()  # set=运行中, clear=暂停
        # 门控锁：pause() 与“检查事件+写块”互斥，保证 pause() 返回后不再落字节
        self.gate_lock = threading.Lock()
        self.error: Optional[str] = None
        self.path: Optional[str] = None
        self.waited_for: list[str] = []
        # 受理边界与冻结计划：创建请求受理时即抓边界，等待结束后定计划
        self.boundary = None
        self.plan = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "status": self.status,
            "message": self.message,
            "fail_second_volume": self.fail_second_volume,
            "audio_copied": self.audio_copied,
            "audio_total": self.audio_total,
            "index_copied": self.index_copied,
            "index_total": self.index_total,
            "created_at": self.created_at,
            "finished_at": self.finished_at,
            "recovery_point": self.recovery_point,
            "paused": not self.paused_event.is_set(),
            "error": self.error,
            "path": self.path,
            "waited_for": self.waited_for,
        }


class SnapshotManager:
    def __init__(self, storage: VolumeStorage, snapshots_dir: str):
        self.storage = storage
        self.snapshots_dir = snapshots_dir
        os.makedirs(snapshots_dir, exist_ok=True)
        self.current_link = os.path.join(snapshots_dir, "current")
        self._jobs: dict[str, SnapshotJob] = {}
        self._jobs_lock = threading.Lock()
        self._thread_lock = threading.Lock()  # 串行化复制，保证暂停语义清晰
        self._restore_current_link()

    def _restore_current_link(self) -> None:
        """进程重启后恢复 current 发布点（指向仍存在的最新快照）。"""
        if os.path.islink(self.current_link):
            target = os.readlink(self.current_link)
            if os.path.exists(target):
                return
            os.unlink(self.current_link)  # 悬空链接，重建
        candidates = []
        for name in os.listdir(self.snapshots_dir):
            tar_path = os.path.join(self.snapshots_dir, name, "snapshot.tar.gz")
            if os.path.isfile(tar_path):
                candidates.append((os.path.getmtime(tar_path), tar_path))
        if candidates:
            candidates.sort()
            os.symlink(candidates[-1][1], self.current_link)

    # ---------- 作业管理 ----------

    def list_jobs(self) -> list[dict]:
        with self._jobs_lock:
            jobs = list(self._jobs.values())
        jobs.sort(key=lambda j: j.created_at, reverse=True)
        return [j.to_dict() for j in jobs]

    def get_job(self, job_id: str) -> Optional[SnapshotJob]:
        with self._jobs_lock:
            return self._jobs.get(job_id)

    def pause(self, job_id: str) -> SnapshotJob:
        job = self._require_active(job_id)
        with job.gate_lock:
            job.paused_event.clear()
            job.status = "paused"
            job.message = "已暂停复制（新录音继续落盘，只进后续快照）"
        return job

    def resume(self, job_id: str) -> SnapshotJob:
        job = self._require_active(job_id)
        job.paused_event.set()
        if job.status == "paused":
            job.status = "copying"
            job.message = "已恢复复制"
        return job

    def _require_active(self, job_id: str) -> SnapshotJob:
        job = self.get_job(job_id)
        if job is None:
            raise KeyError(f"快照作业不存在: {job_id}")
        if job.status in ("done", "failed"):
            raise RuntimeError(f"作业已结束（{job.status}），不能再暂停/恢复")
        return job

    def current_snapshot(self) -> Optional[dict]:
        if not os.path.islink(self.current_link):
            return None
        target = os.readlink(self.current_link)
        if not os.path.exists(target):
            return None
        st = os.stat(target)
        job_id = os.path.basename(os.path.dirname(target))
        manifest = self._read_manifest(job_id)
        return {
            "job_id": job_id,
            "path": target,
            "size": st.st_size,
            "mtime": st.st_mtime,
            "manifest": manifest,
        }

    def _read_manifest(self, job_id: str) -> Optional[dict]:
        path = os.path.join(
            self.snapshots_dir, job_id, "staging", "manifest.json"
        )
        if not os.path.isfile(path):
            return None
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    # ---------- 创建快照 ----------

    def create_snapshot(self, fail_second_volume: bool = False) -> SnapshotJob:
        # 受理边界必须在 create_snapshot 内、提交后台线程之前抓取：
        # 以“创建请求受理时已写入音频的录音”为准，不能等后台线程抢到锁时才算。
        boundary = self.storage.snapshot_boundary()
        job = SnapshotJob(uuid.uuid4().hex[:12], fail_second_volume)
        job.boundary = boundary
        job.waited_for = sorted({rid for rid, _ in boundary.pending_tokens})
        with self._jobs_lock:
            self._jobs[job.id] = job
        t = threading.Thread(
            target=self._run, args=(job,), name=f"snapshot-{job.id}", daemon=True
        )
        t.start()
        return job

    def _run(self, job: SnapshotJob) -> None:
        try:
            with self._thread_lock:
                self._run_locked(job)
        except Exception as exc:  # 后台线程兜底，异常落状态不外抛
            job.status = "failed"
            job.error = repr(exc)
            job.message = f"快照失败: {exc!r}"
            job.finished_at = time.time()

    def _run_locked(self, job: SnapshotJob) -> None:
        # 1. 等受理时已开写的录音补齐索引，再冻结入包计划
        plan, stuck = self.storage.plan_after_wait(
            job.boundary, wait_timeout=WAIT_PENDING_TIMEOUT
        )
        if stuck:
            raise RuntimeError(f"等待录音补齐两卷超时: {stuck}")
        job.plan = plan
        job.recovery_point = {
            "index_records": plan.index_records,
            "index_cut_bytes": plan.index_cut_bytes,
            "audio_cut_bytes": plan.audio_cut_bytes,
            "audio_total_bytes": plan.audio_total_bytes,
            "pending": [],
            "waited_for": plan.waited_for,
        }
        job.waited_for = plan.waited_for
        job.audio_total = plan.audio_cut_bytes
        job.index_total = plan.index_cut_bytes

        job_dir = os.path.join(self.snapshots_dir, job.id)
        staging = os.path.join(job_dir, "staging")
        os.makedirs(staging, exist_ok=True)
        dst_audio = os.path.join(staging, "audio.vol")
        dst_index = os.path.join(staging, "index.vol")
        # 复制区间在计划冻结时已固定；之后新写入只进后续快照

        # 2. 第一卷：固定缓冲流式复制恢复点区间
        if job.paused_event.is_set():
            job.status = "copying"
            job.message = "复制第 1/2 卷 audio.vol"
        job.audio_copied = self._stream_copy(
            job,
            self.storage.audio_path,
            dst_audio,
            plan.audio_cut_bytes,
            counter="audio",
        )

        # 3. 第二卷：按冻结计划逐条写索引记录。
        #    index.vol 的追加顺序 = 补索引顺序，等待期间可能有新录音在中间
        #    补了索引，因此不能按“前 N 字节”前缀复制；必须只写出计划内的
        #    那批记录，保证包内索引与 manifest 记录同源、且每条都能定位。
        if job.paused_event.is_set():
            job.status = "copying"
            job.message = "复制第 2/2 卷 index.vol"
        if job.fail_second_volume:
            # 先复制一部分，模拟复制到中途失败（上一份快照仍可下载）
            partial = plan.records[:-1] if plan.records else []
            partial_bytes = len(partial) * INDEX_RECORD_SIZE
            self._stream_copy(
                job,
                partial,
                dst_index,
                plan.index_cut_bytes,
                counter="index",
                fail_after_bytes=partial_bytes,
            )
            raise RuntimeError(
                "模拟第二卷 index.vol 复制失败（注入故障），已保留暂存目录，"
                "已发布快照不受影响"
            )
        job.index_copied = self._stream_copy(
            job,
            plan.records,
            dst_index,
            plan.index_cut_bytes,
            counter="index",
        )

        # 4. manifest + 流式 tar.gz（逐块读、逐块写，内存恒定）
        if job.paused_event.is_set():
            job.status = "packaging"
            job.message = "写入清单并打包"
        manifest = self._write_manifest(job, staging, dst_audio, dst_index, plan)
        tar_path = os.path.join(job_dir, "snapshot.tar.gz")
        self._build_tar(staging, tar_path, manifest)

        # 5. 两卷都完成后才原子替换下载包发布点
        tmp_link = os.path.join(self.snapshots_dir, f".current.{job.id}.tmp")
        if os.path.lexists(tmp_link):
            os.unlink(tmp_link)
        os.symlink(tar_path, tmp_link)
        os.replace(tmp_link, self.current_link)

        job.path = tar_path
        job.status = "done"
        job.message = "快照完成，下载包已原子替换"
        job.finished_at = time.time()

    # ---------- 流式复制原语 ----------

    def _stream_copy(
        self,
        job: SnapshotJob,
        src,
        dst: str,
        limit: int,
        counter: str,
        fail_after_bytes: Optional[int] = None,
    ) -> int:
        """分块复制到 dst，满 limit 字节为止；src 可以是文件路径或记录列表。

        - 文件路径：按 COPY_CHUNK 顺序读前 limit 字节（audio.vol）。
        - 记录列表：按固定记录大小逐条 pack 写出（index.vol 的冻结计划），
          每块仍为固定大小缓冲，内存与卷大小无关。
        - 每块之间等待暂停事件；暂停期间调用方写入的新录音照常落盘，
          但 limit 与源列表在复制前已固定，新数据只进后续快照。
        - fail_after_bytes 不为 None 时，复制到该字节数后抛错模拟失败。
        """
        if isinstance(src, str):
            chunks = _file_chunks(src, limit)
        else:
            chunks = _record_chunks(src)
        copied = 0
        with open(dst, "wb") as fout:
            for chunk in chunks:
                while True:
                    if not job.paused_event.is_set():
                        if job.status != "paused":
                            job.status = "paused"
                        job.message = f"暂停中：已复制 {copied}/{limit} 字节"
                    # 暂停时阻塞在这里，等待期间不持有大块缓冲
                    job.paused_event.wait()
                    with job.gate_lock:
                        # 与 pause() 互斥：事件被清则本轮不落任何字节
                        if not job.paused_event.is_set():
                            continue
                        break
                fout.write(chunk)
                copied += len(chunk)
                if counter == "audio":
                    job.audio_copied = copied
                else:
                    job.index_copied = copied
                if COPY_CHUNK_DELAY:
                    # 测试用减速：放大“复制中途”窗口，不改变缓冲大小
                    time.sleep(COPY_CHUNK_DELAY)
                if fail_after_bytes is not None and copied >= fail_after_bytes:
                    raise RuntimeError(
                        f"模拟第二卷复制失败：在 {copied} 字节处中断"
                    )
        return copied

    def _write_manifest(
        self,
        job: SnapshotJob,
        staging: str,
        dst_audio: str,
        dst_index: str,
        plan,
    ) -> dict:
        # 清单索引与包内 index.vol 严格同源：都来自冻结计划里的同一批记录，
        # 每条记录的 offset/length 都指向同包 audio.vol 的字节区间。
        records = plan.records
        recovery_point = {
            "index_records": plan.index_records,
            "index_cut_bytes": plan.index_cut_bytes,
            "audio_cut_bytes": plan.audio_cut_bytes,
            "audio_total_bytes": plan.audio_total_bytes,
        }
        manifest = {
            "snapshot_id": job.id,
            "created_at": time.time(),
            "volume_format": {
                "audio_file": "audio.vol",
                "index_file": "index.vol",
                "index_record_size": INDEX_RECORD_SIZE,
                "index_struct": "<4s16sQQdI16x",
            },
            "recovery_point": recovery_point,
            "waited_for": plan.waited_for,
            "volumes": {
                "audio.vol": {
                    "size": os.path.getsize(dst_audio),
                    "sha256": _sha256_file(dst_audio),
                },
                "index.vol": {
                    "size": os.path.getsize(dst_index),
                    "sha256": _sha256_file(dst_index),
                },
            },
            "records": [r.to_dict() for r in records],
        }
        with open(os.path.join(staging, "manifest.json"), "w", encoding="utf-8") as f:
            json.dump(manifest, f, ensure_ascii=False, indent=2)
        return manifest

    def _build_tar(self, staging: str, tar_path: str, manifest: dict) -> None:
        """流式打 tar.gz，条目逐个写入，不把整卷读进内存。"""
        tmp_tar = tar_path + ".part"
        with tarfile.open(tmp_tar, "w:gz", compresslevel=6) as tar:
            for name in ("audio.vol", "index.vol", "manifest.json"):
                tar.add(os.path.join(staging, name), arcname=name)
        os.replace(tmp_tar, tar_path)

    def cleanup_failed(self, job_id: str) -> None:
        job = self.get_job(job_id)
        if job is None or job.status != "failed":
            raise RuntimeError("只能清理失败作业的暂存目录")
        job_dir = os.path.join(self.snapshots_dir, job_id)
        if os.path.isdir(job_dir):
            shutil.rmtree(job_dir)


def _sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(COPY_CHUNK), b""):
            h.update(chunk)
    return h.hexdigest()


def _file_chunks(path: str, limit: int):
    """按固定 COPY_CHUNK 读取文件前 limit 字节，逐块产出。"""
    with open(path, "rb") as f:
        remaining = limit
        while remaining > 0:
            chunk = f.read(min(COPY_CHUNK, remaining))
            if not chunk:
                break
            remaining -= len(chunk)
            yield chunk


def _record_chunks(records):
    """把冻结的索引记录逐条 pack 产出（每条固定 64 字节）。"""
    for rec in records:
        yield rec.pack()
