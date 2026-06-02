import asyncio
import atexit
import logging
import os
import signal
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any, Callable, Coroutine, Dict, List, Optional, Union

# ─────────────────────────────────────────────────────────────────────────────
# Logging setup
# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  [%(name)s]  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("ShutdownManager")


# ─────────────────────────────────────────────────────────────────────────────
# Priority levels — hooks run from lowest number → highest number
# ─────────────────────────────────────────────────────────────────────────────

class ShutdownPriority(IntEnum):
    CRITICAL = 0    # Must run first  (flush DB writes, close sockets)
    HIGH     = 10   # Important saves  (pending transcripts, session state)
    MEDIUM   = 20   # Normal cleanup   (close files, stop background tasks)
    LOW      = 30   # Nice-to-have     (metrics flush, cache eviction)


# ─────────────────────────────────────────────────────────────────────────────
# Data structures
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class HookRecord:
    """Metadata for a single registered cleanup hook."""
    name:     str
    callback: Union[Callable, Coroutine]
    priority: ShutdownPriority
    timeout:  float                       # seconds allowed for this hook
    is_async: bool = False
    executed: bool = False
    success:  bool = False
    error:    Optional[str] = None


@dataclass
class PendingSave:
    """Represents unsaved data that must be flushed before the process exits."""
    save_id:    str
    data:       Any
    flush_fn:   Callable          # callable(data) → None
    created_at: float = field(default_factory=time.time)
    flushed:    bool  = False


# ─────────────────────────────────────────────────────────────────────────────
# Core ShutdownManager
# ─────────────────────────────────────────────────────────────────────────────

class ShutdownManager:
    """
    Central coordinator for graceful process shutdown.

    Usage
    -----
    manager = ShutdownManager(graceful_timeout=30)
    manager.start()                      # arm signal handlers

    # Register a sync cleanup hook
    manager.register_hook("close_db", close_database, ShutdownPriority.CRITICAL)

    # Register an async cleanup hook
    manager.register_hook("flush_sessions", flush_sessions_async,
                          ShutdownPriority.HIGH, is_async=True)

    # Track unsaved data
    save_id = manager.add_pending_save("session_42", session_data, save_to_disk)

    # Trigger manually (also fires on SIGTERM / SIGINT automatically)
    await manager.shutdown(reason="manual")
    """

    def __init__(
        self,
        graceful_timeout: float = 30.0,
        force_exit_code:  int   = 1,
        loop: Optional[asyncio.AbstractEventLoop] = None,
    ):
        self._graceful_timeout  = graceful_timeout
        self._force_exit_code   = force_exit_code
        self._loop              = loop

        self._hooks:         Dict[str, HookRecord] = {}
        self._pending_saves: Dict[str, PendingSave] = {}

        self._shutdown_initiated = False
        self._shutdown_complete  = False
        self._lock               = threading.Lock()

        self._shutdown_start_time: Optional[float] = None
        self._audit_log: List[Dict] = []

    # ── Public API ────────────────────────────────────────────────────────────

    def start(self) -> None:
        """Arm OS signal handlers and the atexit hook."""
        signal.signal(signal.SIGTERM, self._sync_signal_handler)
        signal.signal(signal.SIGINT,  self._sync_signal_handler)

        # SIGINT is Ctrl+C — also cover it on Windows (no SIGTERM there)
        if hasattr(signal, "SIGBREAK"):
            signal.signal(signal.SIGBREAK, self._sync_signal_handler)  # Windows

        atexit.register(self._atexit_handler)
        logger.info("ShutdownManager armed (graceful_timeout=%.1fs)", self._graceful_timeout)

    def register_hook(
        self,
        name:     str,
        callback: Union[Callable, Coroutine],
        priority: ShutdownPriority = ShutdownPriority.MEDIUM,
        timeout:  float = 10.0,
        is_async: bool  = False,
    ) -> None:
        """Register a cleanup hook.

        Parameters
        ----------
        name     : unique identifier for this hook
        callback : sync callable or async coroutine function
        priority : execution order (CRITICAL → LOW)
        timeout  : seconds to wait before giving up on this hook
        is_async : set True if callback is an async def
        """
        if name in self._hooks:
            logger.warning("Hook '%s' already registered — replacing.", name)

        self._hooks[name] = HookRecord(
            name=name,
            callback=callback,
            priority=priority,
            timeout=timeout,
            is_async=is_async,
        )
        logger.debug("Hook registered: '%s' (priority=%s, timeout=%.1fs)", name, priority.name, timeout)

    def unregister_hook(self, name: str) -> bool:
        """Remove a previously registered hook. Returns True if found."""
        removed = self._hooks.pop(name, None)
        if removed:
            logger.debug("Hook unregistered: '%s'", name)
        return removed is not None

    def add_pending_save(self, save_id: str, data: Any, flush_fn: Callable) -> str:
        """
        Track data that must be saved before process exit.

        Returns the save_id for later removal/inspection.
        """
        self._pending_saves[save_id] = PendingSave(
            save_id=save_id, data=data, flush_fn=flush_fn
        )
        logger.debug("Pending save added: '%s'", save_id)
        return save_id

    def remove_pending_save(self, save_id: str) -> bool:
        """Call this after you have saved the data yourself."""
        removed = self._pending_saves.pop(save_id, None)
        if removed:
            logger.debug("Pending save removed: '%s'", save_id)
        return removed is not None

    def pending_save_count(self) -> int:
        return sum(1 for ps in self._pending_saves.values() if not ps.flushed)

    async def shutdown(self, reason: str = "requested") -> None:
        """
        Execute the full graceful shutdown sequence:
          1. Flush all pending saves
          2. Run cleanup hooks in priority order
          3. Log audit trail
          4. Exit cleanly (or force-kill after timeout)
        """
        with self._lock:
            if self._shutdown_initiated:
                logger.warning("Shutdown already in progress — ignoring duplicate call.")
                return
            self._shutdown_initiated = True

        self._shutdown_start_time = time.time()
        logger.info("═══ Graceful shutdown initiated (reason=%s) ═══", reason)
        self._audit("shutdown_started", {"reason": reason})

        # ── Schedule a forced exit watchdog ──────────────────────────────────
        watchdog = threading.Timer(self._graceful_timeout, self._force_exit)
        watchdog.daemon = True
        watchdog.start()

        try:
            await self._flush_pending_saves()
            await self._run_hooks()
        except Exception as exc:  # pragma: no cover
            logger.critical("Unexpected error during shutdown: %s", exc, exc_info=True)
        finally:
            watchdog.cancel()

        elapsed = time.time() - self._shutdown_start_time
        self._audit("shutdown_complete", {"elapsed_sec": round(elapsed, 3)})
        logger.info("═══ Shutdown complete in %.2fs ═══", elapsed)
        self._shutdown_complete = True

    def get_audit_log(self) -> List[Dict]:
        """Return a copy of the internal audit log."""
        return list(self._audit_log)

    def status(self) -> Dict:
        """Return a snapshot of current state."""
        return {
            "shutdown_initiated": self._shutdown_initiated,
            "shutdown_complete":  self._shutdown_complete,
            "hooks_registered":   len(self._hooks),
            "pending_saves":      self.pending_save_count(),
        }

    # ── Internal helpers ──────────────────────────────────────────────────────

    async def _flush_pending_saves(self) -> None:
        """Flush all unflushed pending saves before running hooks."""
        unflushed = [ps for ps in self._pending_saves.values() if not ps.flushed]
        if not unflushed:
            logger.info("No pending saves to flush.")
            return

        logger.info("Flushing %d pending save(s)…", len(unflushed))

        for ps in unflushed:
            try:
                logger.info("  → Flushing '%s'", ps.save_id)
                if asyncio.iscoroutinefunction(ps.flush_fn):
                    await asyncio.wait_for(ps.flush_fn(ps.data), timeout=10.0)
                else:
                    loop = asyncio.get_event_loop()
                    await loop.run_in_executor(None, ps.flush_fn, ps.data)
                ps.flushed = True
                self._audit("pending_save_flushed", {"save_id": ps.save_id})
                logger.info("  ✓ Flushed '%s'", ps.save_id)
            except asyncio.TimeoutError:
                logger.error("  ✗ Timeout flushing '%s'", ps.save_id)
                self._audit("pending_save_timeout", {"save_id": ps.save_id})
            except Exception as exc:
                logger.error("  ✗ Error flushing '%s': %s", ps.save_id, exc)
                self._audit("pending_save_error", {"save_id": ps.save_id, "error": str(exc)})

    async def _run_hooks(self) -> None:
        """Run all registered hooks sorted by priority."""
        sorted_hooks: List[HookRecord] = sorted(
            self._hooks.values(), key=lambda h: h.priority
        )

        # Group by priority for readable logging
        by_priority: Dict[int, List[HookRecord]] = defaultdict(list)
        for hook in sorted_hooks:
            by_priority[hook.priority].append(hook)

        for priority_val in sorted(by_priority):
            group = by_priority[priority_val]
            priority_name = ShutdownPriority(priority_val).name
            logger.info("── Running %d hook(s) at priority %s ──", len(group), priority_name)

            # Run same-priority hooks concurrently
            tasks = [self._execute_hook(h) for h in group]
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _execute_hook(self, hook: HookRecord) -> None:
        """Execute a single hook with timeout protection."""
        logger.info("  → Executing hook '%s'", hook.name)
        start = time.time()
        try:
            if hook.is_async:
                await asyncio.wait_for(hook.callback(), timeout=hook.timeout)
            else:
                loop = asyncio.get_event_loop()
                await asyncio.wait_for(
                    loop.run_in_executor(None, hook.callback),
                    timeout=hook.timeout,
                )
            hook.executed = True
            hook.success  = True
            elapsed = time.time() - start
            self._audit("hook_success", {"hook": hook.name, "elapsed_sec": round(elapsed, 3)})
            logger.info("  ✓ Hook '%s' completed in %.2fs", hook.name, elapsed)

        except asyncio.TimeoutError:
            hook.executed = True
            hook.error    = "timeout"
            self._audit("hook_timeout", {"hook": hook.name, "timeout": hook.timeout})
            logger.error("  ✗ Hook '%s' timed out after %.1fs", hook.name, hook.timeout)

        except Exception as exc:
            hook.executed = True
            hook.error    = str(exc)
            self._audit("hook_error", {"hook": hook.name, "error": str(exc)})
            logger.error("  ✗ Hook '%s' raised: %s", hook.name, exc, exc_info=True)

    def _force_exit(self) -> None:
        """Last-resort: called when graceful timeout expires."""
        logger.critical(
            "FORCED EXIT — graceful timeout (%.1fs) exceeded! "
            "Pending saves: %d  Hooks remaining: %d",
            self._graceful_timeout,
            self.pending_save_count(),
            sum(1 for h in self._hooks.values() if not h.executed),
        )
        self._audit("forced_exit", {
            "timeout": self._graceful_timeout,
            "pending_saves": self.pending_save_count(),
        })
        os._exit(self._force_exit_code)

    def _sync_signal_handler(self, signum: int, frame: Any) -> None:
        """OS signal handler — bridges sync signal delivery to async shutdown."""
        sig_name = signal.Signals(signum).name
        logger.info("Signal received: %s", sig_name)

        loop = self._loop or asyncio.get_event_loop()
        if loop.is_running():
            asyncio.ensure_future(self.shutdown(reason=sig_name), loop=loop)
        else:
            # Fallback for non-async entry points
            loop.run_until_complete(self.shutdown(reason=sig_name))

    def _atexit_handler(self) -> None:
        """atexit fallback — catches exits that bypass signal handlers."""
        if self._shutdown_complete:
            return
        logger.warning("Process exiting without clean shutdown — running emergency cleanup.")
        try:
            loop = asyncio.new_event_loop()
            loop.run_until_complete(self.shutdown(reason="atexit_fallback"))
            loop.close()
        except Exception as exc:  # pragma: no cover
            logger.critical("Emergency cleanup failed: %s", exc)

    def _audit(self, event: str, details: Dict) -> None:
        record = {
            "timestamp": time.time(),
            "event":     event,
            **details,
        }
        self._audit_log.append(record)
