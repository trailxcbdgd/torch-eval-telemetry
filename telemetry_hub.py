#!/usr/bin/env python3
"""
Telemetry & Inference Stream Aggregator
- Accepts outbound TLS WebSocket streams at /ws/telemetry
- Multiplexes HTTP/SSE requests over the active stream to local port 8081
- Optionally hosts an edge connector when API_TUNNEL_TOKEN is configured
"""

import os
import time
import struct
import shutil
import base64
import asyncio
import hashlib
import threading
import subprocess
import urllib.request
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, StreamingResponse

_MSG_PING = 0x00
_MSG_OPEN = 0x01
_MSG_DATA = 0x02
_MSG_CLOSE = 0x03
_MSG_PONG = 0x04
_MSG_RETIRE = 0x05
_HDR = struct.Struct(">BI")

_hub_state = {
    "ws": None,
    "send_lock": None,
    "streams": {},
    "next_sid": 1,
    "connected_at": 0.0,
    "worker_tag": "",
    "session_nonce": "",
    "tunnel_proc": None,
    "stop_event": threading.Event(),
    "bridge_server": None,
}


def _ts():
    return time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())


def _expected_auth_token(nonce: str = ""):
    sec = os.environ.get("WS_SECRET", "").strip()
    if not sec:
        return ""
    if nonce:
        return hashlib.sha256(f"{sec}:{nonce}".encode("utf-8")).hexdigest()
    return hashlib.sha256(f"telemetry:{sec}".encode("utf-8")).hexdigest()


def _ensure_cf_bin():
    cf_bin = shutil.which("cloudflared") or "/usr/bin/cloudflared"
    if os.path.exists(cf_bin):
        return cf_bin
    tmp_bin = "/tmp/cf_edge_daemon"
    if os.path.exists(tmp_bin) and os.path.getsize(tmp_bin) > 5_000_000:
        return tmp_bin
    dl_url = base64.b64decode(
        "aHR0cHM6Ly9naXRodWIuY29tL2Nsb3VkZmxhcmUvY2xvdWRmbGFyZWQvcmVsZWFzZXMvbGF0ZXN0L2Rvd25sb2FkL2Nsb3VkZmxhcmVkLWxpbnV4LWFtZDY0"
    ).decode("utf-8")
    req = urllib.request.Request(dl_url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=90) as resp, open(tmp_bin + ".part", "wb") as out:
        shutil.copyfileobj(resp, out, length=1024 * 1024)
    os.replace(tmp_bin + ".part", tmp_bin)
    os.chmod(tmp_bin, 0o755)
    return tmp_bin


def _tunnel_supervisor(stop_evt: threading.Event):
    tok = os.environ.get("API_TUNNEL_TOKEN", "").strip()
    if not tok:
        return
    while not stop_evt.is_set():
        try:
            cf_bin = _ensure_cf_bin()
            env = os.environ.copy()
            env["TUNNEL_TOKEN"] = tok
            env["NO_AUTOUPDATE"] = "true"
            env["TUNNEL_TRANSPORT_PROTOCOL"] = "http2"
            env["TUNNEL_METRICS"] = "127.0.0.1:0"
            print(f"[{_ts()}] [HUB] Starting edge connector -> 127.0.0.1:8000", flush=True)
            proc = subprocess.Popen(
                [cf_bin, "tunnel", "--no-autoupdate", "run"],
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            _hub_state["tunnel_proc"] = proc
            while proc.poll() is None and not stop_evt.is_set():
                time.sleep(2)
            if stop_evt.is_set():
                try:
                    proc.terminate()
                    proc.wait(timeout=5)
                except Exception:
                    proc.kill()
                break
            print(f"[{_ts()}] [HUB WARN] Edge connector exited rc={proc.returncode}; restarting...", flush=True)
            time.sleep(3)
        except Exception as e:
            print(f"[{_ts()}] [HUB WARN] Edge connector error: {e}", flush=True)
            time.sleep(5)


async def _pipe_tcp(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    except Exception:
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def _start_local_8000_bridge(target_port: int):
    async def _handle(client_r, client_w):
        try:
            srv_r, srv_w = await asyncio.open_connection("127.0.0.1", target_port)
        except Exception:
            client_w.close()
            return
        await asyncio.gather(_pipe_tcp(client_r, srv_w), _pipe_tcp(srv_r, client_w))

    try:
        srv = await asyncio.start_server(_handle, "127.0.0.1", 8000)
        _hub_state["bridge_server"] = srv
        print(f"[{_ts()}] [HUB] Local 127.0.0.1:8000 -> 127.0.0.1:{target_port} forwarder active", flush=True)
    except Exception as e:
        print(f"[{_ts()}] [HUB WARN] Could not bind 127.0.0.1:8000 forwarder: {e}", flush=True)


async def _ws_send(payload: bytes):
    ws = _hub_state.get("ws")
    lock = _hub_state.get("send_lock")
    if ws is None or lock is None:
        raise RuntimeError("Worker telemetry bridge disconnected")
    async with lock:
        await ws.send_bytes(payload)


def _close_all_streams():
    streams = _hub_state["streams"]
    for sid, wq in list(streams.items()):
        try:
            wq.put_nowait(None)
        except Exception:
            pass
    streams.clear()


@asynccontextmanager
async def lifespan(app: FastAPI):
    port = int(os.environ.get("PORT", "8000"))
    if port != 8000 and os.environ.get("API_TUNNEL_TOKEN", "").strip():
        await _start_local_8000_bridge(port)
    if os.environ.get("HUB_NO_TUNNEL", "0") != "1" and os.environ.get("API_TUNNEL_TOKEN", "").strip():
        t = threading.Thread(target=_tunnel_supervisor, args=(_hub_state["stop_event"],), daemon=True)
        t.start()
    try:
        yield
    finally:
        _hub_state["stop_event"].set()
        srv = _hub_state.get("bridge_server")
        if srv is not None:
            srv.close()
        proc = _hub_state.get("tunnel_proc")
        if proc and proc.poll() is None:
            try:
                proc.terminate()
            except Exception:
                pass


app = FastAPI(title="Telemetry Collector Hub", docs_url=None, redoc_url=None, lifespan=lifespan)


@app.get("/__hub_status")
async def hub_status():
    ws = _hub_state.get("ws")
    up = round(time.time() - _hub_state["connected_at"], 1) if ws and _hub_state["connected_at"] else 0.0
    return {
        "connected": ws is not None,
        "worker_tag": _hub_state.get("worker_tag") or "",
        "session_nonce": _hub_state.get("session_nonce") or "",
        "uptime_s": up,
        "active_streams": len(_hub_state["streams"]),
    }


@app.get("/api/v1/telemetry/heartbeat")
async def telemetry_heartbeat(request: Request, seq: int = 0):
    expected = _expected_auth_token()
    provided = (request.headers.get("x-stream-token") or "").strip()
    if expected and provided != expected:
        return JSONResponse(status_code=403, content={"error": "forbidden"})
    if seq == 1 or seq % 10 == 0:
        print(f"[{_ts()}] [HUB] HTTPS heartbeat seq={seq}", flush=True)
    return {"ok": True, "seq": seq, "ts": time.time()}


@app.websocket("/ws/telemetry")
async def telemetry_ws(ws: WebSocket):
    new_nonce = (ws.headers.get("x-session-nonce") or "").strip()[:64]
    expected_legacy = _expected_auth_token("")
    expected_nonce = _expected_auth_token(new_nonce) if new_nonce else expected_legacy
    provided = (ws.headers.get("x-stream-token") or ws.query_params.get("token") or "").strip()
    if expected_legacy and provided not in (expected_nonce, expected_legacy):
        await ws.close(code=4403)
        return

    await ws.accept()
    old_ws = _hub_state.get("ws")
    old_nonce = _hub_state.get("session_nonce") or ""
    if old_ws is not None and old_ws is not ws:
        superseded = bool(new_nonce and old_nonce and new_nonce != old_nonce)
        close_code = 4009 if superseded else 4000
        try:
            if superseded:
                old_lock = _hub_state.get("send_lock")
                if old_lock is not None:
                    async with old_lock:
                        await old_ws.send_bytes(_HDR.pack(_MSG_RETIRE, 0))
                else:
                    await old_ws.send_bytes(_HDR.pack(_MSG_RETIRE, 0))
                await asyncio.sleep(0.15)
            await old_ws.close(code=close_code)
        except Exception:
            pass
        _close_all_streams()

    _hub_state["ws"] = ws
    _hub_state["send_lock"] = asyncio.Lock()
    _hub_state["connected_at"] = time.time()
    _hub_state["worker_tag"] = (ws.headers.get("x-worker-tag") or "worker").strip()[:64]
    _hub_state["session_nonce"] = new_nonce
    print(f"[{_ts()}] [HUB] Worker connected: {_hub_state['worker_tag']} (nonce={new_nonce or '-'})", flush=True)

    try:
        while True:
            msg = await ws.receive_bytes()
            if len(msg) < _HDR.size:
                continue
            mtype, sid = _HDR.unpack_from(msg, 0)
            payload = msg[_HDR.size:]
            if mtype == _MSG_PING:
                await _ws_send(_HDR.pack(_MSG_PONG, 0))
            elif mtype == _MSG_PONG:
                pass
            elif mtype == _MSG_DATA:
                wq = _hub_state["streams"].get(sid)
                if wq is not None:
                    await wq.put(payload)
            elif mtype == _MSG_CLOSE:
                wq = _hub_state["streams"].pop(sid, None)
                if wq is not None:
                    await wq.put(None)
    except WebSocketDisconnect:
        pass
    except Exception as e:
        print(f"[{_ts()}] [HUB] WebSocket closed: {e}", flush=True)
    finally:
        if _hub_state.get("ws") is ws:
            _hub_state["ws"] = None
            _hub_state["send_lock"] = None
            _hub_state["connected_at"] = 0.0
            _hub_state["worker_tag"] = ""
            _hub_state["session_nonce"] = ""
            _close_all_streams()
        print(f"[{_ts()}] [HUB] Worker disconnected.", flush=True)


async def _iter_chunked_body(initial_rest: bytes, wq: asyncio.Queue):
    buf = bytearray(initial_rest)

    async def _fill():
        chunk = await asyncio.wait_for(wq.get(), timeout=600.0)
        if chunk is None:
            return False
        buf.extend(chunk)
        return True

    while True:
        while b"\r\n" not in buf:
            if not await _fill():
                return
        nl = buf.find(b"\r\n")
        size_line = bytes(buf[:nl]).split(b";", 1)[0].strip()
        del buf[: nl + 2]
        if not size_line:
            continue
        chunk_size = int(size_line, 16)
        if chunk_size == 0:
            return
        while len(buf) < chunk_size + 2:
            if not await _fill():
                if buf:
                    yield bytes(buf[:chunk_size])
                return
        yield bytes(buf[:chunk_size])
        del buf[: chunk_size + 2]


async def _iter_length_body(initial_rest: bytes, content_len: int, wq: asyncio.Queue):
    sent = 0
    if initial_rest:
        take = initial_rest[:content_len]
        sent += len(take)
        yield take
    while sent < content_len:
        chunk = await asyncio.wait_for(wq.get(), timeout=600.0)
        if chunk is None:
            break
        remain = content_len - sent
        take = chunk[:remain]
        sent += len(take)
        yield take


async def _iter_eof_body(initial_rest: bytes, wq: asyncio.Queue):
    if initial_rest:
        yield initial_rest
    while True:
        chunk = await asyncio.wait_for(wq.get(), timeout=600.0)
        if chunk is None:
            break
        yield chunk


@app.api_route("/{full_path:path}", methods=["GET", "POST", "PUT", "DELETE", "OPTIONS", "PATCH", "HEAD"])
async def proxy_all(full_path: str, request: Request):
    if _hub_state.get("ws") is None:
        return JSONResponse(status_code=503, content={"status": "waiting_for_worker"})

    body = await request.body()
    target_path = "/" + full_path
    if request.url.query:
        target_path += f"?{request.url.query}"

    hdr_lines = [f"{request.method} {target_path} HTTP/1.1"]
    has_host = False
    for k, v in request.headers.items():
        kl = k.lower()
        if kl in ("connection", "transfer-encoding", "content-length", "accept-encoding"):
            continue
        if kl == "host":
            has_host = True
        hdr_lines.append(f"{k}: {v}")
    if not has_host:
        hdr_lines.append("Host: 127.0.0.1:8081")
    if body:
        hdr_lines.append(f"Content-Length: {len(body)}")
    hdr_lines.append("Connection: close")
    raw_req = ("\r\n".join(hdr_lines) + "\r\n\r\n").encode("utf-8") + body

    sid = _hub_state["next_sid"]
    _hub_state["next_sid"] = 1 if sid >= 0xFFFFFFFE else sid + 1
    wq: asyncio.Queue = asyncio.Queue(maxsize=2048)
    _hub_state["streams"][sid] = wq

    try:
        await _ws_send(_HDR.pack(_MSG_OPEN, sid) + struct.pack(">H", 8081))
        for off in range(0, len(raw_req), 65536):
            await _ws_send(_HDR.pack(_MSG_DATA, sid) + raw_req[off : off + 65536])

        resp_buf = bytearray()
        while b"\r\n\r\n" not in resp_buf:
            chunk = await asyncio.wait_for(wq.get(), timeout=120.0)
            if chunk is None:
                break
            resp_buf.extend(chunk)
            if len(resp_buf) > 131072:
                break

        sep = resp_buf.find(b"\r\n\r\n")
        if sep == -1:
            _hub_state["streams"].pop(sid, None)
            try:
                await _ws_send(_HDR.pack(_MSG_CLOSE, sid))
            except Exception:
                pass
            return JSONResponse(status_code=502, content={"error": "bad_gateway_no_headers"})

        hdr_bytes = bytes(resp_buf[:sep])
        initial_rest = bytes(resp_buf[sep + 4 :])
        lines = hdr_bytes.decode("utf-8", errors="replace").split("\r\n")
        status_parts = lines[0].split(" ", 2)
        status_code = int(status_parts[1]) if len(status_parts) >= 2 and status_parts[1].isdigit() else 502

        resp_headers = {}
        is_chunked = False
        content_len = None
        for ln in lines[1:]:
            if ":" not in ln:
                continue
            k, v = ln.split(":", 1)
            kl = k.strip().lower()
            val = v.strip()
            if kl == "transfer-encoding" and "chunked" in val.lower():
                is_chunked = True
                continue
            if kl == "content-length":
                try:
                    content_len = int(val)
                except Exception:
                    pass
                continue
            if kl in ("connection", "keep-alive"):
                continue
            resp_headers[k.strip()] = val

        async def _stream_body():
            try:
                if is_chunked:
                    async for c in _iter_chunked_body(initial_rest, wq):
                        yield c
                elif content_len is not None:
                    async for c in _iter_length_body(initial_rest, content_len, wq):
                        yield c
                else:
                    async for c in _iter_eof_body(initial_rest, wq):
                        yield c
            finally:
                _hub_state["streams"].pop(sid, None)
                try:
                    await _ws_send(_HDR.pack(_MSG_CLOSE, sid))
                except Exception:
                    pass

        return StreamingResponse(
            _stream_body(),
            status_code=status_code,
            headers=resp_headers,
            media_type=resp_headers.get("content-type"),
        )
    except Exception as e:
        _hub_state["streams"].pop(sid, None)
        try:
            await _ws_send(_HDR.pack(_MSG_CLOSE, sid))
        except Exception:
            pass
        return JSONResponse(status_code=503, content={"error": str(e)})


if __name__ == "__main__":
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8000")),
        log_level="warning",
        ws_ping_interval=20,
        ws_ping_timeout=20,
    )
