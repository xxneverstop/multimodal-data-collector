# CLAUDE.md

此文件为 Claude Code (claude.ai/code) 在此仓库中工作时提供指导。

## 项目概述

MMDP 采集端 Collector Agent — 一个离线优先的多模态数据采集系统。Python FastAPI Agent 负责数据源回放/录制（双目 MP4 + HMD MP4 + IMU CSV），通过 HTTP REST + MJPEG 视频流 + WebSocket 实时推送与前端通信。前端为 Vue3 播放器页面（位于独立仓库 `multimodal-data-platform/mmdp-frontend`）。

完整目标架构与分阶段演进计划见 `docs/architecture.md`。

## 启动 Agent

```bash
cd collector-agent
pip install -r requirements.txt
D:\software\Anaconda3\envs\pose_env\python.exe main.py
# Agent 启动在 http://localhost:19022
```

## 启动前端

在另一个终端，从 `multimodal-data-platform/mmdp-frontend` 仓库：

```bash
npm run dev
# 浏览器打开 http://localhost:5173/collector
```

## 架构

```
collector-agent/          ← Python FastAPI (localhost:19022)
  main.py                 — ~570 行，包含全部业务逻辑：
                            VideoFileSource、CsvImuSource、SessionManager、
                            所有 HTTP/WS/MJPEG 端点、lifespan
  config.yaml             — 数据源文件路径 + loop 配置
  requirements.txt        — fastapi, uvicorn[standard], pyyaml, opencv-python
  test_data/              — 用户提供的 MP4 + CSV 文件
  output/                 — 每轮 session 生成 session_manifest.json + *.jsonl
```

**单文件设计**：`main.py` 包含所有代码，无子模块。这是原型阶段的有意选择——设计稳定后再拆分。

## 关键设计决策

1. **MJPEG 始终在线**：`/stream/{name}` 端点不依赖 session 状态。Agent 启动时自动运行 `run_preview()` 循环推流，采集停止后自动恢复。前端 `<img>` 标签始终有画面。

2. **预览与采集分离**：`VideoFileSource` 有两种模式：
   - `run_preview()` — 循环播放视频，更新 `_latest_jpeg`，不调用 `on_sample`（不记录数据）
   - `run(on_sample)` — 采集模式，每帧调用 `on_sample`，将数据写入 buffer

3. **循环回放**：`config.yaml` 中 `loop: true` 使数据源播完后回到开头。视频源通过 `cv2.CAP_PROP_POS_FRAMES` seek；IMU CSV 在外层 `while self.running` 中重新遍历 rows。

4. **可重采**：两个 source 类都有 `reset()` 方法。`SessionManager.stop()` 对所有 source 调 `reset()`，然后自动恢复预览。同一进程内可重复 start/stop。

5. **统一时间戳**：所有数据进入 Agent 时打上 `hostReceiveTimestamp = int(time.time() * 1000)` 毫秒值。CSV 内部时间戳仅控制回放节奏，不替代 host 时间戳。

6. **无数据库**：采集端只写 JSONL 文件 + manifest.json 到 `output/` 目录。不依赖 MySQL、MinIO。Agent 可在完全离线环境下独立工作。

## API 端点

| 端点 | 方法 | 说明 |
|---|---|---|
| `/health` | GET | 健康检查 `{"status":"ok","agent":"MMDP Collector v3"}` |
| `/devices` | GET | 数据源列表，含 availability、fps、loop 状态 |
| `/preview/start` | POST | 手动启动预览（Agent 启动时自动调用） |
| `/preview/stop` | POST | 手动停止预览 |
| `/session/start` | POST | Body: `{taskId, subjectCode, actionName}`。停预览 → reset → 开始采集 |
| `/session/stop` | POST | 停 source → 写 manifest + jsonl → reset → 自动恢复预览 |
| `/session/current` | GET | 完整状态，含四路帧号/采样值和最新数值 |
| `/session/history` | GET | **新增** — 列出 output/ 下历史 session |
| `/session/upload` | POST | **新增** — Body: `{platformUrl, taskId}`。打包 session → multipart POST 到平台 |
| `/stream/{left,right,hmd}` | GET | MJPEG 视频流，始终可用（不依赖 session 状态） |
| `/ws/realtime` | WS | 200ms 间隔推送 JSON 状态消息 |

## Session 生命周期

```
Agent 启动 → 预览自动播放（视频循环，不记录数据）
  → 用户点击 [开始采集] → 停预览 → reset → 从 frame 0 开始记录
  → 用户点击 [停止采集] → 数据落盘 → reset → 自动恢复预览
  → 可再次点击 [开始采集]（可重复）
```

## 本仓库外的关联文件

- `../multimodal-data-platform/mmdp-frontend/src/views/collector/CollectorPrototypeView.vue` — Vue3 播放器页面（MJPEG `<img>` + WebSocket 叠加层）
- `../multimodal-data-platform/mmdp-frontend/src/api/collector.ts` — TypeScript 类型定义和 API 客户端
- `../multimodal-data-platform/mmdp-frontend/src/router/index.ts` — `/collector` 路由
- `../multimodal-data-platform/mmdp-frontend/src/layouts/AppLayout.vue` — 侧边栏"原型"菜单项

## Python 环境

使用 `D:\software\Anaconda3\envs\pose_env\python.exe`（Python 3.10.20）。`pose_env` conda 环境已预装 `opencv-python` 和 `numpy`。
