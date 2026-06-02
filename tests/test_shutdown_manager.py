"""
test_shutdown_manager.py
========================
Run:
    pytest tests/test_shutdown_manager.py -v
"""

import asyncio
import time
import sys
import os

import pytest

# Make src importable when running from repo root
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shutdown_manager import ShutdownManager, ShutdownPriority


# ─────────────────────────────────────────────────────────────────────────────
# Fixtures
# ─────────────────────────────────────────────────────────────────────────────

@pytest.fixture
def manager():
    """Fresh ShutdownManager for each test (don't call .start() so we don't arm signals)."""
    return ShutdownManager(graceful_timeout=5.0)


# ─────────────────────────────────────────────────────────────────────────────
# Hook registration
# ─────────────────────────────────────────────────────────────────────────────

class TestHookRegistration:

    def test_register_sync_hook(self, manager):
        called = []
        manager.register_hook("sync_hook", lambda: called.append(1), ShutdownPriority.MEDIUM)
        assert "sync_hook" in manager._hooks

    def test_register_async_hook(self, manager):
        async def noop(): pass
        manager.register_hook("async_hook", noop, ShutdownPriority.HIGH, is_async=True)
        assert manager._hooks["async_hook"].is_async is True

    def test_unregister_hook(self, manager):
        manager.register_hook("removable", lambda: None)
        assert manager.unregister_hook("removable") is True
        assert "removable" not in manager._hooks

    def test_unregister_nonexistent_returns_false(self, manager):
        assert manager.unregister_hook("ghost") is False

    def test_duplicate_registration_replaces(self, manager):
        manager.register_hook("dup", lambda: "first")
        manager.register_hook("dup", lambda: "second")
        assert len(manager._hooks) == 1  # not doubled


# ─────────────────────────────────────────────────────────────────────────────
# Pending saves
# ─────────────────────────────────────────────────────────────────────────────

class TestPendingSaves:

    def test_add_pending_save(self, manager):
        manager.add_pending_save("s1", {"key": "val"}, lambda d: None)
        assert manager.pending_save_count() == 1

    def test_remove_pending_save(self, manager):
        manager.add_pending_save("s1", {}, lambda d: None)
        manager.remove_pending_save("s1")
        assert manager.pending_save_count() == 0

    def test_remove_nonexistent_returns_false(self, manager):
        assert manager.remove_pending_save("ghost") is False


# ─────────────────────────────────────────────────────────────────────────────
# Shutdown execution
# ─────────────────────────────────────────────────────────────────────────────

class TestShutdownExecution:

    @pytest.mark.asyncio
    async def test_sync_hooks_are_called(self, manager):
        called = []
        manager.register_hook("sync", lambda: called.append("ran"), ShutdownPriority.MEDIUM)
        await manager.shutdown(reason="test")
        assert called == ["ran"]

    @pytest.mark.asyncio
    async def test_async_hooks_are_called(self, manager):
        called = []

        async def async_hook():
            called.append("async_ran")

        manager.register_hook("async", async_hook, ShutdownPriority.HIGH, is_async=True)
        await manager.shutdown(reason="test")
        assert called == ["async_ran"]

    @pytest.mark.asyncio
    async def test_priority_ordering(self, manager):
        order = []

        manager.register_hook("low",      lambda: order.append("low"),      ShutdownPriority.LOW)
        manager.register_hook("critical", lambda: order.append("critical"),  ShutdownPriority.CRITICAL)
        manager.register_hook("medium",   lambda: order.append("medium"),    ShutdownPriority.MEDIUM)
        manager.register_hook("high",     lambda: order.append("high"),      ShutdownPriority.HIGH)

        await manager.shutdown(reason="test")
        assert order == ["critical", "high", "medium", "low"]

    @pytest.mark.asyncio
    async def test_pending_saves_flushed_before_hooks(self, manager):
        timeline = []

        manager.add_pending_save("s1", "data", lambda d: timeline.append("flush"))
        manager.register_hook("hook", lambda: timeline.append("hook"), ShutdownPriority.CRITICAL)

        await manager.shutdown(reason="test")
        assert timeline == ["flush", "hook"]

    @pytest.mark.asyncio
    async def test_duplicate_shutdown_is_ignored(self, manager):
        count = []
        manager.register_hook("once", lambda: count.append(1))
        await asyncio.gather(
            manager.shutdown(reason="first"),
            manager.shutdown(reason="second"),
        )
        # Hook should run exactly once
        assert len(count) == 1

    @pytest.mark.asyncio
    async def test_hook_timeout_does_not_block_others(self):
        slow_manager = ShutdownManager(graceful_timeout=10.0)
        called = []

        async def slow():
            await asyncio.sleep(99)          # deliberately long

        manager2 = ShutdownManager(graceful_timeout=10.0)
        manager2.register_hook("slow",  slow,                   ShutdownPriority.MEDIUM, timeout=0.2, is_async=True)
        manager2.register_hook("fast",  lambda: called.append(1), ShutdownPriority.LOW,   timeout=5.0)

        await manager2.shutdown(reason="test")
        assert called == [1]                  # fast hook ran despite slow timeout

    @pytest.mark.asyncio
    async def test_failing_hook_does_not_block_others(self, manager):
        called = []

        def bad_hook():
            raise RuntimeError("I am broken")

        manager.register_hook("bad",  bad_hook,                ShutdownPriority.MEDIUM)
        manager.register_hook("good", lambda: called.append(1), ShutdownPriority.LOW)

        await manager.shutdown(reason="test")
        assert called == [1]

    @pytest.mark.asyncio
    async def test_pending_save_flushed_correctly(self, manager):
        flushed_data = []
        manager.add_pending_save("s1", {"answer": 42}, lambda d: flushed_data.append(d))
        await manager.shutdown(reason="test")
        assert flushed_data == [{"answer": 42}]


# ─────────────────────────────────────────────────────────────────────────────
# Audit log
# ─────────────────────────────────────────────────────────────────────────────

class TestAuditLog:

    @pytest.mark.asyncio
    async def test_audit_log_contains_start_and_complete(self, manager):
        await manager.shutdown(reason="test")
        events = [r["event"] for r in manager.get_audit_log()]
        assert "shutdown_started" in events
        assert "shutdown_complete" in events

    @pytest.mark.asyncio
    async def test_audit_log_records_hook_success(self, manager):
        manager.register_hook("ok_hook", lambda: None, ShutdownPriority.MEDIUM)
        await manager.shutdown(reason="test")
        events = [r["event"] for r in manager.get_audit_log()]
        assert "hook_success" in events

    @pytest.mark.asyncio
    async def test_audit_log_records_hook_timeout(self):
        m = ShutdownManager(graceful_timeout=10.0)

        async def slow():
            await asyncio.sleep(99)

        m.register_hook("slow", slow, ShutdownPriority.MEDIUM, timeout=0.1, is_async=True)
        await m.shutdown(reason="test")
        events = [r["event"] for r in m.get_audit_log()]
        assert "hook_timeout" in events


# ─────────────────────────────────────────────────────────────────────────────
# Status
# ─────────────────────────────────────────────────────────────────────────────

class TestStatus:

    def test_initial_status(self, manager):
        s = manager.status()
        assert s["shutdown_initiated"] is False
        assert s["shutdown_complete"]  is False

    @pytest.mark.asyncio
    async def test_status_after_shutdown(self, manager):
        await manager.shutdown(reason="test")
        s = manager.status()
        assert s["shutdown_initiated"] is True
        assert s["shutdown_complete"]  is True
