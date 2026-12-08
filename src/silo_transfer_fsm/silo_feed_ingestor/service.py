"""Bounded streaming byte buffer and multi-shift session feed ingestor."""

from __future__ import annotations

import threading

from silo_transfer_fsm.silo_feed_ingestor.contracts import (
    BackpressureLimitError,
    BackpressurePolicy,
    BufferMetrics,
    IngestReceipt,
    SessionChannelSnapshot,
    SessionNotOpenError,
)
from silo_transfer_fsm.silo_schedule_wal.contracts import SessionLifecycle
from silo_transfer_fsm.silo_schedule_wal.service import SiloScheduleWalService


class BoundedByteRing:
    """Amortized O(1) read/write byte buffer backed by bytearray and cursor offset."""

    def __init__(
        self,
        *,
        max_buffer_bytes: int = 65536,
        compaction_threshold: int = 4096,
    ) -> None:
        if max_buffer_bytes <= 0:
            raise ValueError("max_buffer_bytes must be positive")
        self._max_buffer_bytes = int(max_buffer_bytes)
        self._compaction_threshold = max(64, int(compaction_threshold))
        self._buf = bytearray()
        self._head: int = 0
        self._peak_buffered: int = 0
        self._total_ingested: int = 0
        self._total_drained: int = 0
        self._compactions: int = 0
        self._backpressure_events: int = 0

    @property
    def buffered_bytes(self) -> int:
        return len(self._buf) - self._head

    @property
    def max_buffer_bytes(self) -> int:
        return self._max_buffer_bytes

    def append(
        self,
        chunk: bytes | bytearray | memoryview,
        *,
        policy: BackpressurePolicy = BackpressurePolicy.REJECT,
    ) -> int:
        """Append raw bytes enforcing hard memory cap; returns count of evicted bytes if any."""
        data = chunk
        evicted = 0
        if self.buffered_bytes + len(data) > self._max_buffer_bytes:
            self._backpressure_events += 1
            if policy == BackpressurePolicy.REJECT or len(data) > self._max_buffer_bytes:
                raise BackpressureLimitError(
                    f"Session buffer limit exceeded: unread={self.buffered_bytes}, "
                    f"incoming={len(data)}, cap={self._max_buffer_bytes}"
                )
            evicted = self.buffered_bytes
            self._buf.clear()
            self._head = 0

        if data:
            self._buf.extend(data)
            self._total_ingested += len(data)
            cur = self.buffered_bytes
            if cur > self._peak_buffered:
                self._peak_buffered = cur
        return evicted

    def drain(self, max_bytes: int | None = None) -> bytes:
        """Consume up to max_bytes unread bytes without O(N^2) prefix reallocation."""
        avail = self.buffered_bytes
        if avail <= 0:
            return b""
        take = avail if max_bytes is None else min(avail, max(0, int(max_bytes)))
        if take == 0:
            return b""
        view = memoryview(self._buf)[self._head : self._head + take]
        out = view.tobytes()
        view.release()
        self._head += take
        self._total_drained += take
        self._maybe_compact()
        return out

    def peek(self, max_bytes: int = 256) -> bytes:
        avail = self.buffered_bytes
        if avail <= 0:
            return b""
        take = min(avail, max(0, int(max_bytes)))
        return bytes(self._buf[self._head : self._head + take])

    def clear_unread(self) -> bytes:
        dropped = self.drain()
        return dropped

    def metrics(self) -> BufferMetrics:
        return BufferMetrics(
            buffered_bytes=self.buffered_bytes,
            max_buffer_bytes=self._max_buffer_bytes,
            peak_buffered_bytes=self._peak_buffered,
            total_ingested_bytes=self._total_ingested,
            total_drained_bytes=self._total_drained,
            compaction_count=self._compactions,
            backpressure_events=self._backpressure_events,
        )

    def _maybe_compact(self) -> None:
        if self._head >= len(self._buf):
            self._buf.clear()
            self._head = 0
            return
        if self._head >= self._compaction_threshold and self._head * 2 >= len(self._buf):
            del self._buf[: self._head]
            self._head = 0
            self._compactions += 1


class _ShiftFeedChannel:
    """Per-shift mutable channel state guarded by its own lock so concurrent shifts do not
    convoy on a service-wide lock while feeding small chunks."""

    __slots__ = (
        "session_id",
        "shift_name",
        "bound_policy_version",
        "ring",
        "closed",
        "pending_wal_bytes",
        "lock",
    )

    def __init__(
        self,
        session_id: str,
        shift_name: str,
        bound_policy_version: int,
        ring: BoundedByteRing,
    ) -> None:
        self.session_id = session_id
        self.shift_name = shift_name
        self.bound_policy_version = bound_policy_version
        self.ring = ring
        self.closed = False
        self.pending_wal_bytes = 0
        self.lock = threading.RLock()


class SiloFeedIngestorService:
    """Manages isolated shift streaming sessions, policy bindings, and bounded intake buffers."""

    def __init__(
        self,
        wal: SiloScheduleWalService,
        *,
        max_session_buffer_bytes: int = 65536,
        compaction_threshold: int = 4096,
    ) -> None:
        self._wal = wal
        self._max_session_buffer_bytes = int(max_session_buffer_bytes)
        self._compaction_threshold = int(compaction_threshold)
        # Registry lock guards only the channel dictionary; per-channel locks guard the
        # hot byte-buffer path so multi-shift chunk feeds run without cross-shift blocking.
        self._registry_lock = threading.RLock()
        self._channels: dict[str, _ShiftFeedChannel] = {}

    def open_session(
        self,
        session_id: str,
        shift_name: str = "SHIFT-DEFAULT",
        *,
        max_buffer_bytes: int | None = None,
    ) -> SessionChannelSnapshot:
        active_policy = self._wal.get_active_policy()
        cap = self._max_session_buffer_bytes if max_buffer_bytes is None else int(max_buffer_bytes)
        ring = BoundedByteRing(
            max_buffer_bytes=cap,
            compaction_threshold=min(self._compaction_threshold, max(64, cap // 4)),
        )
        channel = _ShiftFeedChannel(
            session_id=session_id,
            shift_name=shift_name,
            bound_policy_version=active_policy.version,
            ring=ring,
        )
        with self._registry_lock:
            self._channels[session_id] = channel
        self._wal.register_session(session_id, shift_name, active_policy.version)
        return self._snapshot(channel, active_policy.version)

    def ensure_session(self, session_id: str, shift_name: str = "SHIFT-DEFAULT") -> SessionChannelSnapshot:
        channel = self._get_channel(session_id)
        if channel is None:
            return self.open_session(session_id, shift_name)
        active_ver = self._wal.get_active_policy().version
        return self._snapshot(channel, active_ver)

    def push_chunk(
        self,
        session_id: str,
        chunk: bytes | bytearray,
        *,
        backpressure_policy: BackpressurePolicy = BackpressurePolicy.REJECT,
    ) -> IngestReceipt:
        channel = self._require_channel(session_id)
        with channel.lock:
            evicted = channel.ring.append(chunk, policy=backpressure_policy)
            active_ver = self._wal.cached_active_policy_version()
            channel.pending_wal_bytes += len(chunk)
            if channel.pending_wal_bytes >= self._compaction_threshold:
                pending = channel.pending_wal_bytes
                channel.pending_wal_bytes = 0
                self._wal.update_session_metrics(session_id, delta_bytes=pending)
            return IngestReceipt(
                session_id=channel.session_id,
                shift_name=channel.shift_name,
                bound_policy_version=channel.bound_policy_version,
                accepted_bytes=len(chunk),
                buffered_bytes=channel.ring.buffered_bytes,
                evicted_bytes=evicted,
                policy_stale=channel.bound_policy_version != active_ver,
            )

    def drain_chunk(self, session_id: str, max_bytes: int | None = None) -> bytes:
        channel = self._require_channel(session_id)
        with channel.lock:
            return channel.ring.drain(max_bytes=max_bytes)

    def ingest_chunk(
        self,
        session_id: str,
        chunk: bytes | bytearray,
        *,
        backpressure_policy: BackpressurePolicy = BackpressurePolicy.REJECT,
    ) -> tuple[IngestReceipt, bytes]:
        """Append one chunk and immediately drain all buffered bytes under a single channel
        lock acquisition. The coordinator feeds each network chunk exactly once, so the
        separate push/drain round trips and their repeated registry/lock lookups are pure
        overhead on the streaming hot path."""
        channel = self._require_channel(session_id)
        with channel.lock:
            evicted = channel.ring.append(chunk, policy=backpressure_policy)
            active_ver = self._wal.cached_active_policy_version()
            channel.pending_wal_bytes += len(chunk)
            if channel.pending_wal_bytes >= self._compaction_threshold:
                pending = channel.pending_wal_bytes
                channel.pending_wal_bytes = 0
                self._wal.update_session_metrics(session_id, delta_bytes=pending)
            receipt = IngestReceipt(
                session_id=channel.session_id,
                shift_name=channel.shift_name,
                bound_policy_version=channel.bound_policy_version,
                accepted_bytes=len(chunk),
                buffered_bytes=channel.ring.buffered_bytes,
                evicted_bytes=evicted,
                policy_stale=channel.bound_policy_version != active_ver,
            )
            drained = channel.ring.drain()
            return receipt, drained

    def clear_session_buffer(self, session_id: str) -> bytes:
        channel = self._require_channel(session_id)
        with channel.lock:
            return channel.ring.clear_unread()

    def get_bound_policy_version(self, session_id: str) -> int:
        channel = self._require_channel(session_id)
        with channel.lock:
            return channel.bound_policy_version

    def get_shift_name(self, session_id: str) -> str:
        channel = self._require_channel(session_id)
        with channel.lock:
            return channel.shift_name

    def update_shift_name(self, session_id: str, shift_name: str) -> None:
        channel = self._require_channel(session_id)
        with channel.lock:
            if shift_name:
                channel.shift_name = str(shift_name)

    def rebind_session_policy(
        self,
        session_id: str,
        new_policy_version: int,
        *,
        shift_name: str | None = None,
    ) -> SessionChannelSnapshot:
        channel = self._require_channel(session_id)
        with channel.lock:
            channel.bound_policy_version = int(new_policy_version)
            if shift_name:
                channel.shift_name = str(shift_name)
            self._wal.register_session(
                channel.session_id,
                channel.shift_name,
                channel.bound_policy_version,
            )
            active_ver = self._wal.get_active_policy().version
            return self._snapshot(channel, active_ver)

    def find_stale_sessions(self, active_policy_version: int) -> list[str]:
        with self._registry_lock:
            channels = list(self._channels.items())
        stale: list[str] = []
        for sid, channel in channels:
            with channel.lock:
                is_stale = (not channel.closed) and channel.bound_policy_version != int(active_policy_version)
            if is_stale:
                stale.append(sid)
                self._wal.update_session_metrics(sid, status=SessionLifecycle.REVOKED_STALE)
        return sorted(stale)

    def list_sessions(self) -> list[SessionChannelSnapshot]:
        with self._registry_lock:
            channels = sorted(self._channels.items(), key=lambda item: item[0])
        active_ver = self._wal.cached_active_policy_version()
        return [self._snapshot(channel, active_ver) for _, channel in channels]

    def flush_session_metrics(self, session_id: str) -> None:
        channel = self._require_channel(session_id)
        with channel.lock:
            if channel.pending_wal_bytes > 0:
                pending = channel.pending_wal_bytes
                channel.pending_wal_bytes = 0
                self._wal.update_session_metrics(session_id, delta_bytes=pending)

    def close_session(self, session_id: str) -> SessionChannelSnapshot:
        channel = self._require_channel(session_id)
        with channel.lock:
            channel.closed = True
            pending = channel.pending_wal_bytes
            channel.pending_wal_bytes = 0
            self._wal.update_session_metrics(session_id, delta_bytes=pending, status=SessionLifecycle.CLOSED)
            active_ver = self._wal.get_active_policy().version
            return self._snapshot(channel, active_ver)

    def _get_channel(self, session_id: str) -> _ShiftFeedChannel | None:
        with self._registry_lock:
            return self._channels.get(session_id)

    def _require_channel(self, session_id: str) -> _ShiftFeedChannel:
        channel = self._get_channel(session_id)
        if channel is None:
            raise SessionNotOpenError(f"Shift feed session '{session_id}' is not open")
        return channel

    @staticmethod
    def _snapshot(channel: _ShiftFeedChannel, active_ver: int) -> SessionChannelSnapshot:
        with channel.lock:
            return SessionChannelSnapshot(
                session_id=channel.session_id,
                shift_name=channel.shift_name,
                bound_policy_version=channel.bound_policy_version,
                active_policy_version=active_ver,
                policy_stale=channel.bound_policy_version != active_ver,
                metrics=channel.ring.metrics(),
            )
