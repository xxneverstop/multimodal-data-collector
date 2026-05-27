"""
MMDP Collector Agent v3

File-based replay with preview + loop + restart support.
2x binocular MP4 + 1x HMD MP4 + 1x IMU CSV.
HTTP control + MJPEG video streams (always-on) + WebSocket real-time push.
"""

import asyncio
import csv
import json
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime

import cv2
import yaml
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel


class VideoFileSource:
    """Reads an MP4 file frame-by-frame with drift-compensated timing."""

    def __init__(self, path: str, loop: bool = False):
        self.path = path
        self.label = ""
        self.loop = loop
        self.available = os.path.isfile(path)
        self.fps = 0.0
        self.total_frames = 0
        self.frame_index = 0
        self.running = False
        self.latest_ts = 0
        self._cap = None
        self._latest_jpeg: bytes | None = None
        self._frame_version = 0
        self._preview_running = False
        if self.available:
            self._cap = cv2.VideoCapture(path)
            if self._cap.isOpened():
                self.fps = self._cap.get(cv2.CAP_PROP_FPS) or 30.0
                self.total_frames = int(self._cap.get(cv2.CAP_PROP_FRAME_COUNT))
            else:
                self.available = False

    async def run(self, on_sample):
        if not self.available:
            return
        self.running = True
        self.frame_index = 0
        self._frame_version = 0
        interval = 1.0 / self.fps
        start = time.time()
        while self.running:
            ret, frame = self._cap.read()
            if not ret:
                if self.loop:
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

    def stop(self):
        self.running = False

    def reset(self):
        if self._cap:
            self._cap.release()
        self._cap = cv2.VideoCapture(self.path)
        if self._cap.isOpened():
            self.fps = self._cap.get(cv2.CAP_PROP_FPS) or 30.0
            self.total_frames = int(self._cap.get(cv2.CAP_PROP_FRAME_COUNT))
            self.available = True
        else:
            self.available = False
        self.frame_index = 0
        self._frame_version = 0
        self._latest_jpeg = None
        self.running = False

    async def run_preview(self):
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

    def get_latest_jpeg(self) -> bytes | None:
        return self._latest_jpeg


class CsvImuSource:
    """Reads IMU data from a CSV and replays rows at sample-rate timing."""

    def __init__(self, path: str, sample_rate: int = 100, loop: bool = False):
        self.path = path
        self.label = ""
        self.loop = loop
        self.available = os.path.isfile(path)
        self.sample_rate = sample_rate
        self.sample_index = 0
        self.running = False
        self.latest_ts = 0
        self._latest_sample: dict = {}
        self._rows: list[dict] = []
        if self.available:
            with open(path, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                self._rows = []
                for row in reader:
                    self._rows.append({k.strip().lower(): v.strip() for k, v in row.items()})

    async def run(self, on_sample):
        if not self.available or not self._rows:
            return
        self.running = True
        self.sample_index = 0
        default_interval = 1.0 / self.sample_rate
        while self.running:
            prev_csv_ts: float | None = None
            for row in self._rows:
                if not self.running:
                    break
                self.sample_index += 1
                ts = int(time.time() * 1000)
                self.latest_ts = ts
                csv_ts = float(row.get("timestamp", 0))
                if prev_csv_ts is not None:
                    delta_ms = csv_ts - prev_csv_ts
                    if delta_ms > 0:
                        await asyncio.sleep(delta_ms / 1000.0)
                    else:
                        await asyncio.sleep(default_interval)
                else:
                    await asyncio.sleep(default_interval)
                prev_csv_ts = csv_ts
                def _f(key: str) -> float:
                    return float(row.get(key, 0.0))
                sample = {
                    "acc":  {"x": _f("acc_x"), "y": _f("acc_y"), "z": _f("acc_z")},
                    "gyro": {"x": _f("gyro_x"), "y": _f("gyro_y"), "z": _f("gyro_z")},
                    "quat": {"w": _f("quat_w"), "x": _f("quat_x"), "y": _f("quat_y"), "z": _f("quat_z")}
                }
                self._latest_sample = sample
                await on_sample({
                    "sampleIndex": self.sample_index,
                    "sampleRate": self.sample_rate,
                    "latest": sample,
                    "hostReceiveTimestamp": ts
                })
            if not self.loop:
                break
            self.sample_index = 0
        self.running = False

    def stop(self):
        self.running = False

    def reset(self):
        self.sample_index = 0
        self.running = False
        self._latest_sample = {}

    def get_latest_sample(self) -> dict:
        return self._latest_sample


class SessionManager:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        out = cfg["output"]["dir"]
        os.makedirs(out, exist_ok=True)
        sc = cfg["sources"]
        self._sources: dict[str, VideoFileSource | CsvImuSource] = {}
        for name, c in sc.items():
            loop = bool(c.get("loop", False))
            if c["type"] == "video":
                s = VideoFileSource(c["path"], loop=loop)
            else:
                s = CsvImuSource(c["path"], int(c.get("sample_rate", 100)), loop=loop)
            s.label = c.get("label", name)
            self._sources[name] = s
        self._session: dict | None = None
        self._start_time = 0.0
        self._logs: list[str] = []
        self._ws_clients: set[WebSocket] = set()
        self._tasks: dict[str, asyncio.Task] = {}
        self._preview_tasks: dict[str, asyncio.Task] = {}
        self._sample_bufs: dict[str, list] = {n: [] for n in self._sources}

    async def start_preview(self):
        for name, source in self._sources.items():
            if isinstance(source, VideoFileSource) and source.available:
                if name in self._preview_tasks:
                    continue
                source.reset()
                self._preview_tasks[name] = asyncio.create_task(source.run_preview())
        if self._preview_tasks:
            self._add_log(f"Preview started for {list(self._preview_tasks.keys())}")

    async def stop_preview(self):
        for name, source in self._sources.items():
            if isinstance(source, VideoFileSource):
                source.stop_preview()
        for name, task in self._preview_tasks.items():
            task.cancel()
        self._preview_tasks.clear()

    async def _ensure_preview_running(self):
        for name, source in self._sources.items():
            if isinstance(source, VideoFileSource) and source.available:
                if name not in self._preview_tasks or self._preview_tasks[name].done():
                    source.reset()
                    self._preview_tasks[name] = asyncio.create_task(source.run_preview())

    def start(self, task_id: str, subject_code: str, action_name: str) -> dict:
        if self._session and self._session["running"]:
            raise RuntimeError("A session is already running. Stop it first.")
        for name, source in self._sources.items():
            if isinstance(source, VideoFileSource):
                source.stop_preview()
        for name, task in self._preview_tasks.items():
            task.cancel()
        self._preview_tasks.clear()
        for source in self._sources.values():
            source.reset()
        sid = datetime.now().strftime("S%Y%m%d_%H%M%S")
        self._session = {
            "sessionId": sid,
            "taskId": task_id,
            "subjectCode": subject_code,
            "actionName": action_name,
            "startedAt": datetime.now().isoformat(),
            "running": True
        }
        self._start_time = time.time()
        self._logs.clear()
        for b in self._sample_bufs.values():
            b.clear()
        self._add_log(f"Session {sid} started (unified time origin)")
        for name, source in self._sources.items():
            if source.available:
                self._tasks[name] = asyncio.create_task(source.run(self._make_cb(name)))
                if isinstance(source, VideoFileSource):
                    self._add_log(f"{name} stream running (fps={source.fps:.1f}, frames={source.total_frames}, loop={source.loop})")
                else:
                    self._add_log(f"{name} stream running (sampleRate={source.sample_rate}, loop={source.loop})")
            else:
                self._add_log(f"{name} source missing, skipped")
        return self._session

    def stop(self) -> dict:
        if not self._session:
            raise RuntimeError("No active session.")
        for source in self._sources.values():
            source.stop()
        self._session["endedAt"] = datetime.now().isoformat()
        self._session["durationMs"] = int((time.time() - self._start_time) * 1000)
        self._session["running"] = False
        self._add_log(f"Session {self._session['sessionId']} stopped (duration={self._session['durationMs']}ms)")
        self._write_manifest()
        self._write_data_files()
        for source in self._sources.values():
            source.reset()
        asyncio.create_task(self._ensure_preview_running())
        return self._session

    def get_status(self) -> dict:
        if not self._session:
            return {"type": "realtime_status", "sessionId": None, "running": False, "elapsedMs": 0, "sources": {}, "logs": []}
        running = self._session["running"]
        elapsed = int((time.time() - self._start_time) * 1000) if running else self._session.get("durationMs", 0)
        sources_status = {}
        for name, source in self._sources.items():
            if isinstance(source, VideoFileSource):
                sources_status[name] = {
                    "type": "video", "status": self._source_status(source),
                    "frameIndex": source.frame_index, "fps": round(source.fps, 2),
                    "videoTimeMs": round(source.frame_index / source.fps * 1000, 2) if source.fps else 0,
                    "hostReceiveTimestamp": source.latest_ts
                }
            else:
                sources_status[name] = {
                    "type": "imu", "status": self._source_status(source),
                    "sampleIndex": source.sample_index, "sampleRate": source.sample_rate,
                    "latest": source.get_latest_sample(),
                    "hostReceiveTimestamp": source.latest_ts
                }
        return {
            "type": "realtime_status", "sessionId": self._session["sessionId"],
            "taskId": self._session["taskId"], "subjectCode": self._session["subjectCode"],
            "actionName": self._session["actionName"], "running": running,
            "elapsedMs": elapsed, "sources": sources_status, "logs": list(self._logs[-50:])
        }

    def get_source(self, name: str):
        return self._sources.get(name)

    def is_running(self) -> bool:
        return bool(self._session and self._session["running"])

    def get_device_list(self) -> list[dict]:
        devices = []
        for name, source in self._sources.items():
            if isinstance(source, VideoFileSource):
                spec = f"{source.fps:.1f}fps, {source.total_frames} frames" if source.available else "missing"
            else:
                spec = f"{source.sample_rate}Hz" if source.available else "missing"
            devices.append({
                "id": f"source-{name}", "type": source.__class__.__name__,
                "name": source.label or name, "spec": spec,
                "available": source.available, "loop": source.loop
            })
        return devices

    async def generate_mjpeg(self, source_name: str):
        source = self._sources.get(source_name)
        if not source or not isinstance(source, VideoFileSource) or not source.available:
            return
        last_version = -1
        boundary = b"--frame\r\nContent-Type: image/jpeg\r\n\r\n"
        while True:
            if source._frame_version != last_version:
                last_version = source._frame_version
                jpeg = source.get_latest_jpeg()
                if jpeg:
                    yield boundary + jpeg + b"\r\n"
            await asyncio.sleep(0.01)

    def register_ws(self, ws: WebSocket):
        self._ws_clients.add(ws)

    def unregister_ws(self, ws: WebSocket):
        self._ws_clients.discard(ws)

    async def broadcast_loop(self):
        while True:
            if self._ws_clients:
                status = self.get_status()
                dead = []
                for ws in self._ws_clients:
                    try:
                        await ws.send_json(status)
                    except Exception:
                        dead.append(ws)
                for ws in dead:
                    self._ws_clients.discard(ws)
            await asyncio.sleep(0.2)

    @staticmethod
    def _source_status(source) -> str:
        if not source.available:
            return "missing"
        return "running" if source.running else "stopped"

    def _make_cb(self, name: str):
        buf = self._sample_bufs[name]
        async def cb(sample):
            buf.append(sample)
        return cb

    def _add_log(self, msg: str):
        stamp = datetime.now().strftime("%H:%M:%S")
        self._logs.append(f"[{stamp}] {msg}")

    def _write_manifest(self):
        out_dir = self.cfg["output"]["dir"]
        manifest = {
            "sessionId": self._session["sessionId"], "taskId": self._session["taskId"],
            "subjectCode": self._session["subjectCode"], "actionName": self._session["actionName"],
            "startedAt": self._session["startedAt"], "endedAt": self._session["endedAt"],
            "durationMs": self._session["durationMs"], "timestampPolicy": "hostReceiveTimestamp",
            "sources": {}
        }
        for name, source in self._sources.items():
            if isinstance(source, VideoFileSource):
                manifest["sources"][name] = {
                    "type": "video", "status": "completed" if source.available else "missing",
                    "fps": source.fps, "sampleCount": len(self._sample_bufs[name]),
                    "outputFile": f"output/{self._session['sessionId']}_{name}.jsonl"
                }
            else:
                manifest["sources"][name] = {
                    "type": "imu", "status": "completed" if source.available else "missing",
                    "sampleRate": source.sample_rate, "sampleCount": len(self._sample_bufs[name]),
                    "outputFile": f"output/{self._session['sessionId']}_{name}.jsonl"
                }
        path = os.path.join(out_dir, "session_manifest.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(manifest, f, indent=2, ensure_ascii=False)
        self._add_log(f"Manifest written to {path}")

    def _write_data_files(self):
        out_dir = self.cfg["output"]["dir"]
        sid = self._session["sessionId"]
        for name, buf in self._sample_bufs.items():
            if not buf:
                continue
            path = os.path.join(out_dir, f"{sid}_{name}.jsonl")
            with open(path, "w", encoding="utf-8") as f:
                for sample in buf:
                    f.write(json.dumps(sample, ensure_ascii=False) + "\n")
            self._add_log(f"Data file: {path} ({len(buf)} samples)")


# ─── Config loader ──────────────────────────────────────────────────────────

def load_config(path: str = "config.yaml") -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


cfg = load_config()
mgr = SessionManager(cfg)


# ─── FastAPI App ─────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    asyncio.create_task(mgr.broadcast_loop())
    await mgr.start_preview()
    print(f"[Agent] Collector Agent started on http://{cfg['agent']['host']}:{cfg['agent']['port']}")
    print(f"[Agent] Sources: {list(mgr._sources.keys())}")
    for name, s in mgr._sources.items():
        tag = "OK" if s.available else "MISSING"
        loop_tag = "loop" if getattr(s, 'loop', False) else "once"
        print(f"  {name}: {tag}  ({s.label})  [{loop_tag}]")
    yield


app = FastAPI(title="MMDP Collector Agent", version="0.3.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class StartRequest(BaseModel):
    taskId: str = "TASK-001"
    subjectCode: str = "SUBJ-001"
    actionName: str = "walking"


class UploadRequest(BaseModel):
    platformUrl: str = "http://localhost:19021"
    taskId: int = 1
    sessionId: str = ""  # empty = latest session


@app.get("/health")
async def health():
    return {"status": "ok", "agent": "MMDP Collector v3"}


@app.get("/devices")
async def devices():
    return {"devices": mgr.get_device_list()}


@app.post("/preview/start")
async def preview_start():
    await mgr.start_preview()
    return {"success": True, "message": "Preview started"}


@app.post("/preview/stop")
async def preview_stop():
    await mgr.stop_preview()
    return {"success": True, "message": "Preview stopped"}


@app.post("/session/start")
async def session_start(req: StartRequest):
    try:
        session = mgr.start(req.taskId, req.subjectCode, req.actionName)
        return {"success": True, "data": session}
    except RuntimeError as e:
        return {"success": False, "message": str(e)}


@app.post("/session/stop")
async def session_stop():
    try:
        session = mgr.stop()
        return {"success": True, "data": session}
    except RuntimeError as e:
        return {"success": False, "message": str(e)}


@app.get("/session/current")
async def session_current():
    return mgr.get_status()


@app.get("/stream/{source_name}")
async def stream_video(source_name: str):
    if source_name not in mgr._sources:
        raise HTTPException(status_code=404, detail=f"Unknown source: {source_name}")
    source = mgr.get_source(source_name)
    if not source or not source.available:
        raise HTTPException(status_code=404, detail=f"Source not available: {source_name}")
    return StreamingResponse(
        mgr.generate_mjpeg(source_name),
        media_type="multipart/x-mixed-replace; boundary=frame",
        headers={
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Connection": "close",
            "X-Accel-Buffering": "no"
        }
    )


@app.websocket("/ws/realtime")
async def ws_realtime(ws: WebSocket):
    await ws.accept()
    mgr.register_ws(ws)
    try:
        await ws.send_json(mgr.get_status())
        while True:
            data = await ws.receive_text()
            if data == "ping":
                await ws.send_text("pong")
    except WebSocketDisconnect:
        pass
    finally:
        mgr.unregister_ws(ws)


@app.get("/session/history")
async def session_history():
    """List past sessions from output/ directory."""
    output_dir = cfg.get("output", {}).get("dir", "output")
    sessions = []
    if os.path.isdir(output_dir):
        for fname in sorted(os.listdir(output_dir), reverse=True):
            if fname.endswith("_manifest.json"):
                path = os.path.join(output_dir, fname)
                try:
                    with open(path, "r", encoding="utf-8") as f:
                        manifest = json.load(f)
                    sessions.append({
                        "sessionId": manifest.get("sessionId", ""),
                        "taskId": manifest.get("taskId", ""),
                        "subjectCode": manifest.get("subjectCode", ""),
                        "actionName": manifest.get("actionName", ""),
                        "startedAt": manifest.get("startedAt", ""),
                        "durationMs": manifest.get("durationMs", 0),
                        "manifestFile": fname,
                    })
                except Exception:
                    pass
    return {"sessions": sessions}


@app.post("/session/upload")
async def session_upload(req: UploadRequest):
    """Package a session and upload to platform."""
    import aiohttp

    output_dir = cfg.get("output", {}).get("dir", "output")
    if not os.path.isdir(output_dir):
        return {"success": False, "message": f"Output directory not found: {output_dir}"}

    # Find the session manifest
    session_id = req.sessionId.strip()
    manifest_path = None
    if session_id:
        candidate = os.path.join(output_dir, f"{session_id}_manifest.json")
        if os.path.isfile(candidate):
            manifest_path = candidate
    else:
        # Find the latest session
        manifests = sorted(
            [f for f in os.listdir(output_dir) if f.endswith("_manifest.json")],
            reverse=True
        )
        if manifests:
            manifest_path = os.path.join(output_dir, manifests[0])

    if not manifest_path:
        return {"success": False, "message": "No session found to upload"}

    with open(manifest_path, "r", encoding="utf-8") as f:
        manifest = json.load(f)

    sid = manifest.get("sessionId", "")
    if not sid:
        return {"success": False, "message": "Invalid manifest: missing sessionId"}

    # Collect files: manifest + jsonl + mp4
    file_fields = []

    # Manifest
    file_fields.append(("manifest", (os.path.basename(manifest_path),
                                     open(manifest_path, "rb"),
                                     "application/json")))

    # JSONL files
    for source_name, source_info in manifest.get("sources", {}).items():
        if source_info.get("status") == "missing":
            continue
        jsonl_path = source_info.get("outputFile", "")
        if jsonl_path and os.path.isfile(jsonl_path):
            file_fields.append(("files", (os.path.basename(jsonl_path),
                                          open(jsonl_path, "rb"),
                                          "application/octet-stream")))

    # MP4 files (from config.yaml source paths)
    sources_cfg = cfg.get("sources", {})
    for source_name, source_info in manifest.get("sources", {}).items():
        if source_info.get("status") == "missing" or source_info.get("type") != "video":
            continue
        src_cfg = sources_cfg.get(source_name, {})
        mp4_path = src_cfg.get("path", "")
        if mp4_path and os.path.isfile(mp4_path):
            file_fields.append(("files", (os.path.basename(mp4_path),
                                          open(mp4_path, "rb"),
                                          "video/mp4")))

    # Build multipart form data
    form = aiohttp.FormData()
    for field_name, (filename, fh, content_type) in file_fields:
        form.add_field(field_name, fh, filename=filename, content_type=content_type)

    platform_url = req.platformUrl.rstrip("/")
    upload_url = f"{platform_url}/api/tasks/{req.taskId}/sessions/import"

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(upload_url, data=form, timeout=aiohttp.ClientTimeout(total=120)) as resp:
                body = await resp.json()
                if resp.status == 200 and body.get("success"):
                    data = body.get("data", {})
                    return {
                        "success": True,
                        "message": f"Session {sid} uploaded to platform",
                        "platformResponse": data,
                    }
                else:
                    return {
                        "success": False,
                        "message": body.get("message", f"Platform returned {resp.status}"),
                    }
    except Exception as e:
        return {"success": False, "message": f"Upload failed: {str(e)}"}
    finally:
        for _, (_, fh, _) in file_fields:
            fh.close()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host=cfg["agent"]["host"], port=cfg["agent"]["port"], reload=False)
