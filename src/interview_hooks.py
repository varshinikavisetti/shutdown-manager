import asyncio
import logging
import time
from typing import Any, Dict, Optional

logger = logging.getLogger("InterviewHooks")


# ─────────────────────────────────────────────────────────────────────────────
# CRITICAL priority hooks  (run first)
# ─────────────────────────────────────────────────────────────────────────────

async def close_database_connections() -> None:
    """
    Gracefully close all active database connections.
    Replace the body with your actual ORM/driver teardown.
    e.g. await engine.dispose()  (SQLAlchemy async)
         await pool.close()      (asyncpg)
    """
    logger.info("[DB] Closing database connections…")
    await asyncio.sleep(0.1)   # ← replace with real teardown
    logger.info("[DB] All database connections closed.")


async def flush_transcript_buffer(transcript_buffer: Optional[Any] = None) -> None:
    """
    Flush any in-memory transcript segments to persistent storage
    before the process exits.

    Parameters
    ----------
    transcript_buffer : your in-memory buffer object (mocked here)
    """
    logger.info("[Transcript] Flushing transcript buffer…")
    # Example real call:
    # await transcript_service.force_flush()
    await asyncio.sleep(0.05)
    logger.info("[Transcript] Transcript buffer flushed.")


# ─────────────────────────────────────────────────────────────────────────────
# HIGH priority hooks
# ─────────────────────────────────────────────────────────────────────────────

async def save_active_sessions(session_store: Optional[Dict] = None) -> None:
    """
    Persist all active interview sessions so they can be resumed
    after a restart (works together with Task 3 — Session Crash Recovery).

    Parameters
    ----------
    session_store : dict mapping session_id → session state
    """
    store = session_store or {}
    if not store:
        logger.info("[Sessions] No active sessions to save.")
        return

    logger.info("[Sessions] Saving %d active session(s)…", len(store))
    for session_id, state in store.items():
        # Example real call:
        # await db.sessions.upsert(session_id, state)
        logger.debug("  → Saving session '%s'", session_id)
        await asyncio.sleep(0.02)   # simulate I/O
    logger.info("[Sessions] All sessions saved.")


async def stop_audio_streams() -> None:
    """
    Gracefully stop all active STT / TTS audio streams.
    Prevents partial audio chunks from being corrupted on disk.
    """
    logger.info("[Audio] Stopping audio streams…")
    # Example real calls:
    # await stt_service.stop_all()
    # await tts_service.stop_all()
    await asyncio.sleep(0.05)
    logger.info("[Audio] Audio streams stopped.")


async def cancel_ai_requests() -> None:
    """
    Cancel any in-flight GPT / AI service requests.
    Prevents orphaned API calls from accumulating on the provider side.
    """
    logger.info("[AI] Cancelling in-flight AI requests…")
    # Example real call:
    # await ai_client.cancel_all_pending()
    await asyncio.sleep(0.05)
    logger.info("[AI] AI requests cancelled.")


# ─────────────────────────────────────────────────────────────────────────────
# MEDIUM priority hooks
# ─────────────────────────────────────────────────────────────────────────────

async def close_websocket_connections() -> None:
    """
    Send a graceful close frame to all connected WebSocket clients
    before the server goes down.
    """
    logger.info("[WebSocket] Closing WebSocket connections…")
    # Example real call:
    # for ws in connection_manager.active_connections:
    #     await ws.close(code=1001)  # 1001 = Going Away
    await asyncio.sleep(0.1)
    logger.info("[WebSocket] WebSocket connections closed.")


def close_temp_files() -> None:
    """
    Synchronous hook: delete any temporary audio/transcript files
    that were created during interview sessions.
    """
    import glob
    import os

    pattern = "/tmp/interview_*.tmp"
    files = glob.glob(pattern)
    if not files:
        logger.info("[TempFiles] No temporary files to clean up.")
        return

    removed = 0
    for path in files:
        try:
            os.remove(path)
            removed += 1
        except OSError as exc:
            logger.warning("[TempFiles] Could not remove '%s': %s", path, exc)

    logger.info("[TempFiles] Removed %d temporary file(s).", removed)


async def stop_background_tasks() -> None:
    """
    Cancel all asyncio background tasks (polling loops, schedulers, etc.).
    """
    logger.info("[Tasks] Stopping background tasks…")
    current = asyncio.current_task()
    tasks = [t for t in asyncio.all_tasks() if t is not current]

    if not tasks:
        logger.info("[Tasks] No background tasks running.")
        return

    logger.info("[Tasks] Cancelling %d task(s)…", len(tasks))
    for task in tasks:
        task.cancel()

    results = await asyncio.gather(*tasks, return_exceptions=True)
    cancelled = sum(1 for r in results if isinstance(r, asyncio.CancelledError))
    errors    = sum(1 for r in results if isinstance(r, Exception) and
                    not isinstance(r, asyncio.CancelledError))
    logger.info("[Tasks] %d cancelled, %d errors.", cancelled, errors)


# ─────────────────────────────────────────────────────────────────────────────
# LOW priority hooks
# ─────────────────────────────────────────────────────────────────────────────

async def flush_metrics() -> None:
    """
    Flush any buffered metrics/telemetry to your observability backend
    (e.g. Prometheus push-gateway, Datadog, CloudWatch).
    """
    logger.info("[Metrics] Flushing metrics…")
    # Example: await metrics_client.flush()
    await asyncio.sleep(0.05)
    logger.info("[Metrics] Metrics flushed.")


def write_shutdown_audit_log(audit_log: list) -> None:
    """
    Write the ShutdownManager audit log to disk for post-mortem analysis.

    Parameters
    ----------
    audit_log : list of audit records from ShutdownManager.get_audit_log()
    """
    import json
    import os

    log_path = f"/tmp/shutdown_audit_{int(time.time())}.json"
    try:
        with open(log_path, "w") as fh:
            json.dump(audit_log, fh, indent=2)
        logger.info("[Audit] Shutdown audit log written to '%s'", log_path)
    except OSError as exc:
        logger.warning("[Audit] Could not write audit log: %s", exc)
