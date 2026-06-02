import asyncio
import logging
import os
import tempfile
import time
from contextlib import asynccontextmanager
from typing import Dict

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from shutdown_manager import ShutdownManager, ShutdownPriority
from interview_hooks import (
    cancel_ai_requests,
    close_database_connections,
    close_temp_files,
    close_websocket_connections,
    flush_metrics,
    flush_transcript_buffer,
    save_active_sessions,
    stop_audio_streams,
    stop_background_tasks,
    write_shutdown_audit_log,
)

logger = logging.getLogger("main")

ACTIVE_SESSIONS: Dict[str, dict] = {}

shutdown_manager = ShutdownManager(
    graceful_timeout=30.0,
    force_exit_code=1,
)


def _register_all_hooks() -> None:
    shutdown_manager.register_hook(
        name="close_database", callback=close_database_connections,
        priority=ShutdownPriority.CRITICAL, timeout=10.0, is_async=True,
    )
    shutdown_manager.register_hook(
        name="flush_transcripts", callback=flush_transcript_buffer,
        priority=ShutdownPriority.CRITICAL, timeout=8.0, is_async=True,
    )
    shutdown_manager.register_hook(
        name="save_sessions", callback=lambda: save_active_sessions(ACTIVE_SESSIONS),
        priority=ShutdownPriority.HIGH, timeout=15.0, is_async=True,
    )
    shutdown_manager.register_hook(
        name="stop_audio_streams", callback=stop_audio_streams,
        priority=ShutdownPriority.HIGH, timeout=5.0, is_async=True,
    )
    shutdown_manager.register_hook(
        name="cancel_ai_requests", callback=cancel_ai_requests,
        priority=ShutdownPriority.HIGH, timeout=5.0, is_async=True,
    )
    shutdown_manager.register_hook(
        name="close_websockets", callback=close_websocket_connections,
        priority=ShutdownPriority.MEDIUM, timeout=5.0, is_async=True,
    )
    shutdown_manager.register_hook(
        name="stop_background_tasks", callback=stop_background_tasks,
        priority=ShutdownPriority.MEDIUM, timeout=5.0, is_async=True,
    )
    shutdown_manager.register_hook(
        name="close_temp_files", callback=close_temp_files,
        priority=ShutdownPriority.MEDIUM, timeout=3.0, is_async=False,
    )
    shutdown_manager.register_hook(
        name="flush_metrics", callback=flush_metrics,
        priority=ShutdownPriority.LOW, timeout=5.0, is_async=True,
    )
    shutdown_manager.register_hook(
        name="write_audit_log",
        callback=lambda: asyncio.get_event_loop().run_in_executor(
            None, write_shutdown_audit_log, shutdown_manager.get_audit_log(),
        ),
        priority=ShutdownPriority.LOW, timeout=3.0, is_async=True,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Application starting up...")
    _register_all_hooks()
    shutdown_manager.start()
    logger.info("Application ready.")
    yield
    logger.info("Lifespan exit — initiating graceful shutdown...")
    await shutdown_manager.shutdown(reason="lifespan_exit")


app = FastAPI(
    title="AI Voice Interview System",
    description="Phase 6 — Task 4: Graceful Shutdown & Cleanup",
    lifespan=lifespan,
)


@app.get("/health")
async def health():
    return {"status": "ok", "timestamp": time.time()}


@app.get("/shutdown/status")
async def shutdown_status():
    return shutdown_manager.status()


@app.get("/shutdown/audit")
async def shutdown_audit():
    return {"audit_log": shutdown_manager.get_audit_log()}


@app.post("/session/start")
async def start_session(session_id: str):
    if session_id in ACTIVE_SESSIONS:
        raise HTTPException(status_code=409, detail="Session already exists.")

    ACTIVE_SESSIONS[session_id] = {
        "session_id": session_id,
        "started_at": time.time(),
        "transcript": [],
        "status": "active",
    }

    shutdown_manager.add_pending_save(
        save_id=f"session_{session_id}",
        data=ACTIVE_SESSIONS[session_id],
        flush_fn=_mock_save_session,
    )

    return {"session_id": session_id, "status": "started"}


@app.post("/session/end")
async def end_session(session_id: str):
    if session_id not in ACTIVE_SESSIONS:
        raise HTTPException(
            status_code=404,
            detail=f"Session '{session_id}' not found. Start it first via /session/start."
        )

    try:
        _mock_save_session(ACTIVE_SESSIONS[session_id])
        shutdown_manager.remove_pending_save(f"session_{session_id}")
        ACTIVE_SESSIONS.pop(session_id)
    except Exception as exc:
        logger.error("Error ending session '%s': %s", session_id, exc)
        raise HTTPException(status_code=500, detail=f"Failed to end session: {str(exc)}")

    return {"session_id": session_id, "status": "ended"}


@app.get("/session/list")
async def list_sessions():
    return {"active_sessions": list(ACTIVE_SESSIONS.keys())}


@app.post("/admin/shutdown")
async def admin_shutdown():
    asyncio.create_task(shutdown_manager.shutdown(reason="admin_api"))
    return JSONResponse(status_code=202, content={"message": "Graceful shutdown initiated."})


def _mock_save_session(data: dict) -> None:
    """Save session data to OS temp directory (works on Windows & Linux)."""
    import json
    tmp_dir = tempfile.gettempdir()
    path = os.path.join(tmp_dir, f"session_{data['session_id']}.json")
    with open(path, "w") as fh:
        json.dump(data, fh, indent=2)
    logger.info("Session '%s' saved to '%s'", data["session_id"], path)