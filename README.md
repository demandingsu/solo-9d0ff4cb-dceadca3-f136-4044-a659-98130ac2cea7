# 采样台波形档案室

面向外场采样机的波形收发与写前日志（WAL）空间回收服务。纯 Python 标准库实现，
无第三方依赖，可通过 Docker Compose 一键启动。

## 功能对照

| 需求 | 实现 |
| --- | --- |
| 按批号、版次上传/下载波形 | `POST /api/upload`（multipart：batch/revision/file）、`GET /api/download/<id>` |
| 录入档案室回执 | `POST /api/receipts`（批号 + 版次 + SHA-256 + 回执编号，幂等） |
| 列出还需补交的版次 | `GET /api/batches` 中 `need_resubmit=true`，页面“批号版次/补交清单”标签 |
| 回收只清理三元组吻合的正文 | 仅当批号、版次、SHA-256 与某条回执完全一致时，上传帧才被替换为墓碑帧 |
| 显示实际释放的日志字节数 | 按每个段压缩前后文件大小差值累计，任务结果与页面均展示 `freed_bytes` |
| 同批补交新版，旧回执只清旧版 | 新版 SHA-256 不同，旧回执三元组匹配不上新版正文（有专门测试） |
| 回收期间新上传照常确认收件 | 回收开始先封活动段，新上传写入新活动段，压缩只处理已封段 |
| 强杀后回执可查、未归档波形可下载 | 回执独立 WAL，全部写帧 fsync；重启重放、撕裂尾截断、tmp 清理 |
| Docker Compose 启动 | `docker compose up -d --build` |

## 快速开始

```bash
docker compose up -d --build
# 浏览器打开
open http://localhost:8080
```

不用容器时（Python 3.10+）：

```bash
DATA_DIR=./data PORT=8080 python3 -m app.server
```

## 目录与 WAL 设计

```
$DATA_DIR/wal/
  active.log              活动段，新上传只追加在这里（每帧 fsync）
  seg-0000000001.log ...  封段（活动段写满 WAL_SEGMENT_SIZE 或回收开始时封存）
  receipts.log            回执 WAL，独立文件，强杀不丢已确认回执
  events.log              封段/回收事件 WAL
  *.tmp                   段压缩临时文件，启动时自动清理
```

帧格式（大端）：魔数 `WL` + 帧类型 + JSON 头长度 + JSON 头 + 8 字节正文长度 +
正文 + CRC32。读取顺序重放，CRC 失败或帧不完整即判定为撕裂尾并截断，
保证已落盘的完整帧一条不丢。

### 回收流程

1. 开始时快照匹配集合（所有“正文还在且有三元组回执”的 entry_id），写入
   `reclaim-start` 事件并 fsync；
2. 封存当前活动段 → 此后新上传进入全新活动段，与本轮压缩物理隔离；
3. 逐段压缩：命中帧改写为只含元数据的墓碑帧，其余帧原样拷贝，
   走 `tmp -> fsync -> os.replace -> fsync 目录`，强杀只可能留下 tmp；
4. 每段 `old_bytes - new_bytes` 计入实际释放字节，写 `reclaim-finish` 事件。

若在 start 与 finish 之间被强杀，重启后任务标记为 `interrupted`，数据不受影响，
可直接再次发起回收。

### 三种波形状态

- `pending_receipt` 已收波形、等待档案室回执（补交清单候选项，正文可下载）
- `pending_reclaim` 回执已确认、等待回收（正文仍可下载）
- `archived` 正文已按回执回收，仅保留元数据（下载返回 410）

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/overview` | WAL 占用、各状态计数、回收状态 |
| POST | `/api/upload` | multipart 上传，服务端回算 SHA-256 |
| GET | `/api/batches` | 批号+版次汇总与补交标记 |
| GET | `/api/waveforms` | 全部波形帧（含同版历次上传） |
| GET | `/api/download/<entry_id>` | 下载正文；已回收返回 410 |
| POST | `/api/receipts` | JSON 录入回执，重复录入幂等 |
| GET | `/api/receipts` | 已确认回执清单 |
| POST | `/api/reclaim` | 发起回收（后台线程，立即返回 202） |
| GET | `/api/reclaim` | 最近回收任务状态与释放字节 |
| GET | `/api/events` | 封段/回收事件流 |

## 测试

```bash
python3 -I -m unittest discover -s tests -t . -v
```

覆盖：帧编解码与 CRC/撕裂尾、段切换偏移、三元组回收、旧回执不误清新版、
回收期间上传/录入回执、压缩后偏移正确性、tmp 残留清理、强杀重启恢复、
multipart 二进制边界、HTTP 全链路（共 30 个用例）。

## 环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | WAL 数据目录（容器内挂卷） |
| `PORT` | `8080` | 监听端口 |
| `WAL_SEGMENT_SIZE` | `33554432`（32MiB） | 活动段封段阈值 |
| `MAX_UPLOAD_BYTES` | `536870912`（512MiB） | 单次上传大小上限 |
