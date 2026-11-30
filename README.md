# 值班录音分卷快照演示

音频块与定位索引分别追加到两个本地文件（模拟分卷存储），Flask 提供快照网页与
REST API。快照以“创建请求受理时已写入音频的录音”为准，等这批录音补齐索引后
冻结入包计划，再分卷流式复制（内存恒定、可暂停、可注入第二卷失败），两卷都复制
成功后才原子替换下载包。

## 目录结构

```
app/
  storage.py        # 双分卷存储引擎：两阶段写入、pending、共同恢复点
  snapshot.py       # 快照管理器：等待恢复点、流式复制、暂停/失败注入、原子发布
  web.py            # Flask 路由（API + 样例 WAV 生成）
  static/index.html # 快照网页控制台
tests/
  smoke_test.py     # 端到端：交错写入 / 反序补索引 / 暂停 / 第二卷失败 / 排队 / 定位校验
  storage_unit_test.py # 白盒：受理边界冻结、反序补索引、超时不出残缺计划
  memory_test.py    # 复制内存不随卷大小增长（tracemalloc 白盒测量）
Dockerfile
docker-compose.yml
requirements.txt
run_local.sh        # 无 Docker 时的本机试跑入口
```

## 分卷格式

| 文件 | 内容 |
| --- | --- |
| `data/volumes/audio.vol` | 只追加的音频字节（每条录音一个 WAV 块，顺序排列） |
| `data/volumes/index.vol` | 只追加的固定 64 字节定位记录 |

索引记录 `struct "<4s16sQQdI16x"`：魔数 `IDX1`、rec_id(16B)、音频绝对偏移、
块长度、时间戳、音频 CRC32、16B 保留。索引按“补索引顺序”追加，可能与音频
写入顺序不同。下载包里的每条索引都用“同包 audio.vol 内的 offset/length”
定位，并附 CRC32 校验；manifest.json 的 `records` 与包内索引逐条同源，另给
两卷 SHA256。

## 关键语义如何实现

1. **两阶段写入（音频写完可暂停，稍后补索引）**
   - `POST /api/recordings/begin`：音频追加进 `audio.vol`（fsync），元数据进内存
     `pending` 集合，**不写索引**。
   - `POST /api/recordings/finish`：把定位记录追加进 `index.vol`，移出 pending。
   - 补索引顺序可以与音频写入顺序不同（先写 A 音频、再写 B 音频，随后先补 B、
     后补 A），这不会影响快照正确性。
2. **快照以受理时刻的写入为准**
   - `POST /api/snapshots` 受理瞬间原子抓取边界：当时已补索引的记录数，以及
     当时已写音频、未补索引的录音 token（`rec_id + audio_offset`）。
   - 只等待这批 token 补齐索引；等待期间/之后新写的录音（包括排队中的下一个
     快照期间写完的）不阻塞、不混入，只进后续快照。
   - 收齐后冻结入包计划：入包索引 = 受理前已有记录 + 受理时 pending、现已补上
     的记录（按 `audio_offset` 精确匹配），顺序与 `index.vol` 一致。
3. **恢复点不会把先补索引的音频截掉**
   - 音频截断点 = 这批入包索引覆盖到的**最大** `offset+length`，而不是最后一条
     索引的结尾。反序补索引时若取“最后一条索引结尾”，先补索引的后写录音会指到
     包外；取最大结尾保证每条索引都能在同包音频定位。
   - index 复制也按冻结计划逐条写出，而不是按“前 N 字节”前缀复制：等待期间
     可能有别的录音在 `index.vol` 中间插入索引记录。
4. **复制可暂停，新录音照常写完**
   - 后台线程按固定 64KB 缓冲分块流式复制音频计划区间（`limit` 与记录列表在
     复制前已固定），每块经门控锁检查暂停事件；`pause()` 与“检查+写块”互斥，
     pause 返回后保证不再落字节。暂停期间新录音照常写两卷，只进后续快照。
5. **内存不随卷大小增长**
   - 复制、SHA256、tar 打包全部固定缓冲流式处理；`tests/memory_test.py` 实测
     卷扩大 4 倍时复制期间 Python 堆峰值增量不变（约 140KB）。
6. **两卷都成功才替换下载包**
   - 成功后先写 `staging/` 与 `snapshot.tar.gz`，再用 `os.replace` 原子切换
     `current` 符号链接。失败作业只保留 staging 供排查，发布点不动。
7. **第二卷复制失败注入**
   - `POST /api/snapshots?fail_second_volume=1`：第一卷正常复制，第二卷在完成前
     抛错，作业 failed，上一份完整快照仍可从 `/download` 下载。
8. **包内索引与清单同源**
   - `index.vol` 与 `manifest.json` 的 `records` 都来自同一份冻结计划，逐条
     `(rec_id, offset, length, crc32)` 一致；每条索引都用同包 `audio.vol` 的
     offset/length 定位并通过 CRC32 校验。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

数据存于命名卷 `recorder-data`（容器内 `/data`），容器重建后分卷与已发布快照
保留；启动时若 `current` 链接丢失会自动指向仍存在的最新快照。

## 无 Docker 环境的本机试跑

```bash
./run_local.sh                 # 默认数据目录 ./local-data，端口 8000
```

冒烟测试需要服务以测试开关启动（仅测试用，容器默认不开）：

```bash
ENABLE_TEST_RESET=1 \
COPY_CHUNK_BYTES=512 COPY_CHUNK_DELAY_S=0.02 \
DATA_DIR=./local-data ./run_local.sh
# 另开一个终端：
python3 -I tests/smoke_test.py                 # 端到端冒烟（134 项断言）
python3 -I tests/storage_unit_test.py          # 存储层白盒（26 项断言）
python3 -I tests/memory_test.py /tmp/memtest-data
```

环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 分卷与快照根目录 |
| `ENABLE_TEST_RESET` | 未设置 | 为 `1` 时开放 `POST /api/test/reset` 清空数据 |
| `COPY_CHUNK_BYTES` | `65536` | 复制缓冲块大小（测试可调小以放大暂停窗口） |
| `COPY_CHUNK_DELAY_S` | `0` | 每复制一块后的延迟秒数（仅测试减速用） |
| `SNAPSHOT_WAIT_TIMEOUT_S` | `60` | 等待受理时已开写录音补齐索引的上限；超时作业失败 |

`/api/test/reset` 未启用开关时返回 403；生产容器不设置该变量，端点不可用。

## HTTP API 摘要

| 方法/路径 | 作用 |
| --- | --- |
| `GET /` | 快照网页（状态、两阶段写入、暂停/恢复、失败注入、下载） |
| `GET /api/state` | 分卷大小、恢复点、pending、全部作业、当前下载包 |
| `POST /api/recordings/begin` | 写样例录音音频块（body 可带 `rec_id`(≤16 ASCII)、`duration_ms`） |
| `POST /api/recordings/finish` | 补写定位索引（body: `{"rec_id": "..."}`） |
| `POST /api/snapshots[?fail_second_volume=1]` | 创建快照作业（返回 202） |
| `POST /api/snapshots/<id>/pause` / `resume` | 暂停/恢复复制 |
| `GET /api/snapshots/<id>` | 查询作业（进度、恢复点、错误） |
| `GET /download` | 下载当前完整快照 `snapshot-<id>.tar.gz`（无快照时 404） |
| `POST /api/test/reset` | 仅测试用清空数据（需 `ENABLE_TEST_RESET=1`，否则 403） |

下载包内容：`audio.vol`、`index.vol`、`manifest.json`（含恢复点、卷 SHA256、
JSON 版索引）。
