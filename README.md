# Task 4 — Graceful Shutdown & Cleanup System
**Phase 6: Robustness & Failure Handling — AI Voice Interview System**
**Author: Varshini Kavisetti | Module: Reliability**

---

## What This Delivers

| Deliverable | File |
|---|---|
| **Shutdown Manager** (core) | `src/shutdown_manager.py` |
| **Interview Cleanup Hooks** | `src/interview_hooks.py` |
| **FastAPI Integration** | `src/main.py` |
| **Test Suite** (21 tests, all passing) | `tests/test_shutdown_manager.py` |

---

## Architecture Overview

```
SIGTERM / SIGINT / Ctrl+C / atexit
          │
          ▼
  ┌─────────────────────┐
  │   ShutdownManager   │◄── register_hook() / add_pending_save()
  └─────────┬───────────┘
            │
            ├─ 1. Start force-exit watchdog timer (30s)
            │
            ├─ 2. Flush all pending saves (transcript buffer, sessions)
            │
            ├─ 3. Run cleanup hooks by priority (concurrent within same level)
            │      CRITICAL → HIGH → MEDIUM → LOW
            │
            ├─ 4. Cancel watchdog
            │
            └─ 5. Write audit log → process exits cleanly
```

---

## Shutdown Priority Order

| Priority | Value | Used For |
|---|---|---|
| `CRITICAL` | 0 | DB connections, transcript flush |
| `HIGH` | 10 | Save sessions, stop audio/AI streams |
| `MEDIUM` | 20 | Close WebSockets, cancel tasks, delete temp files |
| `LOW` | 30 | Flush metrics, write audit log |

Hooks at the **same priority run concurrently**. Each hook has its own timeout — a slow hook does not block others at the same level.

---

## Forced Termination Guard

If the graceful sequence takes longer than `graceful_timeout` (default **30 seconds**), a background watchdog calls `os._exit(1)`. This prevents the process from hanging forever when a hook is deadlocked or a downstream service is completely unresponsive.

```
[00:00]  Shutdown initiated
[00:01]  Pending saves flushed
[00:05]  Hooks running…
[00:30]  ← watchdog fires → os._exit(1)   ← FORCED EXIT (if not done)
```

---

## Quick Start

### 1. Install dependencies
```bash
pip install -r requirements.txt
```

### 2. Run the FastAPI server
```bash
cd src
uvicorn main:app --host 0.0.0.0 --port 8000
```

### 3. Test graceful shutdown
```bash
# Start a session
curl -X POST "http://localhost:8000/session/start?session_id=interview_001"

# Trigger graceful shutdown via admin endpoint
curl -X POST "http://localhost:8000/admin/shutdown"

# OR press Ctrl+C in the terminal — same result
```

### 4. Run tests
```bash
pytest tests/ -v --asyncio-mode=auto
```

---

## How to Add a New Cleanup Hook

```python
# 1. Write the hook (sync or async)
async def close_redis_pool() -> None:
    await redis_client.close()

# 2. Register it with the shutdown manager
shutdown_manager.register_hook(
    name     = "close_redis",
    callback = close_redis_pool,
    priority = ShutdownPriority.CRITICAL,
    timeout  = 5.0,
    is_async = True,
)
```

## How to Track Unsaved Data

```python
# When data is created / modified
save_id = shutdown_manager.add_pending_save(
    save_id  = f"session_{session_id}",
    data     = session_state,
    flush_fn = save_to_database,      # called automatically on shutdown
)

# When you save it yourself (normal path)
await save_to_database(session_state)
shutdown_manager.remove_pending_save(save_id)
```

---

## API Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Health check |
| `GET` | `/shutdown/status` | ShutdownManager state |
| `GET` | `/shutdown/audit` | Full audit log |
| `POST` | `/session/start?session_id=X` | Start interview session |
| `POST` | `/session/end?session_id=X` | End interview session |
| `POST` | `/admin/shutdown` | Trigger graceful shutdown |

---

## Edge Cases Handled

| Edge Case | How It Is Handled |
|---|---|
| **Forced termination (SIGKILL)** | Watchdog timer calls `os._exit()` after timeout |
| **Hook raises an exception** | Logged + skipped; other hooks continue |
| **Hook times out** | Cancelled after `timeout` seconds; others continue |
| **Duplicate shutdown call** | Thread lock ensures only the first call proceeds |
| **No event loop (sync context)** | `atexit` handler creates a new loop to run cleanup |
| **Pending save flush fails** | Error logged; other saves continue |
| **SIGINT (Ctrl+C) mid-interview** | Signal handler bridges to async `shutdown()` |
