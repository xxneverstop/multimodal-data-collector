# MMDP Collector — 预览 + 循环回放 + 可重采 方案

> 2026-05-27 | 基于 MVP v2 (collector-agent/main.py) 的增量改造

---

## 需求对照分析

| #   | 需求          | 当前状态                                                     | 差距                                                    |
| --- | ----------- | -------------------------------------------------------- | ----------------------------------------------------- |
| 1   | 采集前显示实时预览   | `generate_mjpeg()` 等待 `is_running()` 才推流，不启动 Session 无画面 | 视频源需要独立于 Session 运行的「预览模式」                            |
| 2   | 开始采集后统一时间起点 | 各路 source 各自在 `run()` 中从 0 开始计数，无显式同步锚点                  | 已有 `hostReceiveTimestamp` 机制基本满足，需确保 reset 后各路从同一时刻起步 |
| 3   | 停止后可再次开始    | `VideoFileSource.run()` 播完后 `_cap.release()`，无法重新读取      | source 需要 `reset()` 能力；SessionManager 需确保 stop 后状态可复用 |
| 4   | 测试数据循环重复发送  | `run()` 读到 EOF 就 `running = False` 退出                    | source 需要 loop 模式，播完自动回到开头                            |

---

## 方案设计

### 核心思路：将「预览」与「采集」解耦

```
┌─────────────────────────────────────────────────────┐
│                   VideoFileSource                    │
│                                                     │
│  preview_loop()          run(on_sample, loop=False)  │
│  ├─ 循环读帧             ├─ 从 frame 0 开始          │
│  ├─ 编码 JPEG            ├─ 调用 on_sample 记录数据  │
│  ├─ 存 _latest_jpeg      ├─ loop=True 时播完回到开头 │
│  ├─ 不调用 on_sample     ├─ 编码 JPEG → _latest_jpeg │
│  └─ 永远不停止           └─ 可被 stop() 中断         │
│                                                     │
│  共享：_latest_jpeg + _frame_version                │
│  MJPEG stream 始终读取这两个字段，不关心模式          │
└─────────────────────────────────────────────────────┘
```

**关键设计决策**：MJPEG 流与「是否在采集」解耦。前端 `<img src="/stream/left">` 永远有画面——预览时是循环播放，采集时也是循环播放（或单次播放），区别仅在于后端是否在记录数据。

---

### 改造点 1：VideoFileSource 支持 loop 和 reset

**文件**：`collector-agent/main.py` — `VideoFileSource` 类

**改动**：

```python
class VideoFileSource:
    def __init__(self, path: str, loop: bool = False):
        # 新增 loop 参数
        self.loop = loop
        # ... 其余不变

    def reset(self):
        """重新打开视频文件，回到第 0 帧。用于 stop 后重新 start。"""
        if self._cap:
            self._cap.release()
        self._cap = cv2.VideoCapture(self.path)
        self.frame_index = 0
        self._frame_version = 0
        self._latest_jpeg = None
        self.running = False

    async def run(self, on_sample):
        """采集模式：从 frame 0 播放，loop 时循环，否则播完停止。"""
        if not self.available:
            return
        self.running = True
        self.frame_index = 0
        interval = 1.0 / self.fps
        start = time.time()

        while self.running:
            ret, frame = self._cap.read()
            if not ret:
                if self.loop:
                    # 循环：重置到文件开头
                    self._cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                    self.frame_index = 0
                    start = time.time()
                    continue
                else:
                    self.running = False
                    break

            self.frame_index += 1
            ts = int(time.time() * 1000)
            self.latest_ts = ts

            _, jpeg = cv2.imencode(".jpg", frame, [cv2.IMWRITE_JPEG_QUALITY, 75])
            self._latest_jpeg = jpeg.tobytes()
            self._frame_version += 1

            video_time_ms = (self.frame_index / self.fps) * 1000.0

            await on_sample({
                "frameIndex": self.frame_index,
                "fps": round(self.fps, 2),
                "videoTimeMs": round(video_time_ms, 2),
                "hostReceiveTimestamp": ts
            })

            next_time = start + (self.frame_index * interval)
            sleep_time = next_time - time.time()
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)
            else:
                await asyncio.sleep(0)

        if not self.loop:
            self._cap.release()

    async def run_preview(self):
        """预览模式：循环播放，不调用 on_sample，不记录数据。"""
        if not self.available:
            return
        self._preview_running = True
        self._cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
        interval = 1.0 / self.fps

        while self._preview_running:
            ret, frame = self._cap.read()
            if not ret:
                self._cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                continue

            _, jpeg = cv2.imencode(".jpg", frame, [cv2.IMWRITE_JPEG_QUALITY, 75])
            self._latest_jpeg = jpeg.tobytes()
            self._frame_version += 1
            await asyncio.sleep(interval)

    def stop_preview(self):
        self._preview_running = False
```

**要点**：

- `loop=True` 时，`run()` 读到 EOF 后 `set(POS_FRAMES, 0)` 回到开头
- `reset()` 用于 stop 后重开文件，确保下一次 start 从头播放
- `run_preview()` 独立于采集，始终循环，不触发 `on_sample`

---

### 改造点 2：CsvImuSource 支持 loop 和 reset

**文件**：`collector-agent/main.py` — `CsvImuSource` 类

**改动**：与 VideoFileSource 对称——

```python
class CsvImuSource:
    def __init__(self, path: str, sample_rate: int = 100, loop: bool = False):
        self.loop = loop  # 新增
        # ...

    def reset(self):
        """重置读取位置。"""
        self.sample_index = 0
        self.running = False
        self._latest_sample = {}
        # CSV 已在 __init__ 中全部读入内存，reset 只需重置游标

    async def run(self, on_sample):
        # ... 现有逻辑 ...
        for row in self._rows:
            if not self.running:
                break
            # ... 处理 row ...

        # 循环逻辑
        if self.loop and self.running:
            # 递归/循环：重新遍历
            while self.running:
                for row in self._rows:
                    if not self.running:
                        break
                    # ... 同样处理 ...
```

---

### 改造点 3：SessionManager — 预览 + 可重采

**文件**：`collector-agent/main.py` — `SessionManager` 类

**改动**：

```python
class SessionManager:
    def __init__(self, cfg: dict):
        # ... 现有逻辑 ...
        self._preview_tasks: dict[str, asyncio.Task] = {}

    # ── 预览 ──────────────────────────────────────────────────────

    async def start_preview(self):
        """启动所有视频源的预览（不记录数据）。"""
        for name, source in self._sources.items():
            if isinstance(source, VideoFileSource) and source.available:
                if name in self._preview_tasks:
                    continue
                self._preview_tasks[name] = asyncio.create_task(
                    source.run_preview())
        self._add_log("Preview started for all video sources")

    async def stop_preview(self):
        """停止预览。"""
        for name, source in self._sources.items():
            if isinstance(source, VideoFileSource):
                source.stop_preview()
        for task in self._preview_tasks.values():
            task.cancel()
        self._preview_tasks.clear()

    # ── 采集（改造） ──────────────────────────────────────────────

    def start(self, task_id, subject_code, action_name) -> dict:
        if self._session and self._session["running"]:
            raise RuntimeError("A session is already running. Stop it first.")

        # ★ 关键：stop 预览 → reset 所有 source → 开始采集
        # 采集前如果有预览在跑，先停掉
        for name, source in self._sources.items():
            if isinstance(source, VideoFileSource):
                source.stop_preview()
        for task in self._preview_tasks.values():
            task.cancel()
        self._preview_tasks.clear()

        # ★ 关键：reset 所有 source，确保从 0 开始
        for source in self._sources.values():
            source.reset()

        # ★ 记录统一的时间锚点
        self._start_time = time.time()

        # ... 现有逻辑：创建 session、启动 tasks ...

    def stop(self) -> dict:
        # ... 现有逻辑 ...

        # ★ 关键：stop 后 reset sources，支持下次重新 start
        for source in self._sources.values():
            source.reset()

        # ★ 采集结束后自动恢复预览
        asyncio.create_task(self.start_preview())

        return self._session

    # ── MJPEG（改造） ────────────────────────────────────────────

    async def generate_mjpeg(self, source_name: str):
        source = self._sources.get(source_name)
        if not source or not isinstance(source, VideoFileSource) or not source.available:
            return

        last_version = -1
        boundary = b"--frame\r\nContent-Type: image/jpeg\r\n\r\n"

        while True:  # ★ 不再依赖 is_running()，始终推流
            if source._frame_version != last_version:
                last_version = source._frame_version
                jpeg = source.get_latest_jpeg()
                if jpeg:
                    yield boundary + jpeg + b"\r\n"
            await asyncio.sleep(0.01)
```

**要点**：

- `generate_mjpeg()` 不再等待 `is_running()`——有 JPEG 就推，无论预览还是采集
- `start()` 先停预览 → reset → 开始采集
- `stop()` 后 reset → 自动恢复预览
- 统一时间锚点：`self._start_time` 在 reset 后记录

---

### 改造点 4：config.yaml

```yaml
agent:
  host: "0.0.0.0"
  port: 19022

sources:
  left:
    type: video
    path: "test_data/cam_left.mp4"
    label: "Left Camera"
    loop: true          # ★ 新增
  right:
    type: video
    path: "test_data/cam_right.mp4"
    label: "Right Camera"
    loop: true          # ★ 新增
  hmd:
    type: video
    path: "test_data/hmd_view.mp4"
    label: "HMD View"
    loop: true          # ★ 新增
  imu:
    type: imu
    path: "test_data/imu_data.csv"
    sample_rate: 100
    label: "IMU"
    loop: true          # ★ 新增

output:
  dir: "output"
```

---

### 改造点 5：API 端点变更

| 端点                 | 方法   | 变更                                    |
| ------------------ | ---- | ------------------------------------- |
| `/health`          | GET  | 不变                                    |
| `/devices`         | GET  | 返回中加入 `loop` 字段                       |
| `/session/start`   | POST | 自动停预览 → reset → 开始（内部行为变化，API 不变）     |
| `/session/stop`    | POST | stop 后 reset → 自动恢复预览（内部行为变化，API 不变）  |
| `/session/current` | GET  | 不变                                    |
| `/ws/realtime`     | WS   | 不变（采集期间推送状态）                          |
| `/stream/{name}`   | GET  | **不再要求 session 运行中**，始终返回 MJPEG       |
| `/preview/start`   | POST | **新增**：手动启动预览（可选，SessionManager 自动管理） |
| `/preview/stop`    | POST | **新增**：手动停止预览（可选）                     |

> 实际上，如果采用"自动管理预览"策略，`/preview/start` 和 `/preview/stop` 可以不需要——Agent 启动时自动开始预览，stop 采集时自动恢复预览。但保留手动端点可以提供更灵活的控制。

---

### 改造点 6：前端变更（mmdp-frontend，单独项目）

前端需要适配的点：

1. **页面加载即显示视频**：MJPEG `<img>` 标签在组件 mounted 时就开始加载，不再等待"开始采集"按钮
2. **开始采集时视频闪烁处理**：当后端 reset source 时，MJPEG 会短暂中断（新帧从头开始），前端需平滑过渡
3. **停止采集后视频继续**：停止采集后视频不消失，继续显示预览画面
4. **UI 状态重置**：停止后表单保持，帧计数归零，允许再次点击"开始采集"
5. **Event Log**：增加预览启动/停止的日志条目

---

## 实现顺序

| 步骤         | 内容                                                     | 影响范围             |
| ---------- | ------------------------------------------------------ | ---------------- |
| **Step 1** | VideoFileSource 加 `loop` + `reset()` + `run_preview()` | main.py ~80 行改动  |
| **Step 2** | CsvImuSource 加 `loop` + `reset()`                      | main.py ~30 行改动  |
| **Step 3** | SessionManager 预览管理 + MJPEG 解耦 + 可重采                   | main.py ~60 行改动  |
| **Step 4** | config.yaml 加 `loop` 字段                                | config.yaml      |
| **Step 5** | 生命周期自动化：启动时预览 → 采集时切换 → 停止后恢复                          | main.py lifespan |
| **Step 6** | 端到端测试验证                                                | 手动测试             |

---

## 风险与边界

| 风险                                                 | 缓解                                                                                    |
| -------------------------------------------------- | ------------------------------------------------------------------------------------- |
| `cv2.CAP_PROP_POS_FRAMES` 在某些编码的 MP4 上不可靠（无法 seek） | 兜底：seek 失败时 `release()` + 重新 `VideoCapture(path)`                                     |
| loop 模式下内存无限增长（sample buffer）                      | SessionManager 在 stop 时已落盘并清 buffer；loop 期间 buffer 由 SessionManager 管理，stop 时写入文件然后清空 |
| 预览和采集同时操作 `_latest_jpeg` 的竞态                       | Python asyncio 单线程，不存在真正的竞态；预览 task 和采集 task 在不同时间运行                                  |
| MJPEG 在 reset 时客户端断连                               | 前端使用 `<img>` 标签天然支持重连（浏览器自动重试），无需额外处理                                                 |

---

## 不做的事

- 不引入 pause/resume（本次范围外）
- 不改变 jsonl 数据格式
- 不改变 manifest 结构
- 不新增数据库
- 不改前端项目（前端改动属于独立任务，本方案只标注需要的变更点）

---

## 预期效果

完成改造后的用户体验：

1. 打开页面 → 三路视频自动开始循环播放预览
2. 填写采集参数 → 点击"开始采集"
3. 视频闪一下（reset 到 frame 0） → 所有 source 从同一时间起点开始记录
4. IMU 叠加层实时更新，日志滚动
5. 点击"停止采集" → 数据落盘 → 视频继续循环预览（不中断）
6. 修改参数 → 再次点击"开始采集" → 正常开始新一轮采集
7. 循环模式下视频永远不会停，方便长时间测试
