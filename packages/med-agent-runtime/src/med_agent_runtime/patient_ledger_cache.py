"""Bounded, memory-only, single-flight cache for a patient's full clinical ledger."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from dataclasses import dataclass, field
import threading
from typing import Any, Awaitable, Callable, Hashable, Mapping, Optional, Sequence

from med_agent_core.ports import InconsistentSnapshotError

FetchFn = Callable[[Optional[str]], Awaitable[Any]]


def _is_snapshot_race(exc: BaseException) -> bool:
    return isinstance(exc, InconsistentSnapshotError) or type(exc).__name__ == "InconsistentSnapshotError"


@dataclass(frozen=True)
class _CacheEntry:
    records: tuple[dict[str, Any], ...]
    snapshot_id: str
    etag: str
    projection_complete: bool
    patient_uuid: str = ""
    completeness: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CachedPatientLedger:
    """Validated ledger snapshot supporting both hub (`snapshot_id`) and engine (`snapshot_version`) callers."""

    records: tuple[dict[str, Any], ...]
    snapshot_id: str
    projection_complete: bool = True
    patient_uuid: str = ""
    completeness: Mapping[str, Any] = field(default_factory=dict)
    etag: str = ""

    @property
    def snapshot_version(self) -> str:
        return self.snapshot_id


class PatientLedgerCache:
    """Thread-safe bounded LRU cache with per-key async single-flight locks and ETag revalidation."""

    def __init__(self, max_entries: int = 128) -> None:
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        self._max_entries = max_entries
        self._lock = threading.Lock()
        self._entries: "OrderedDict[Hashable, _CacheEntry]" = OrderedDict()
        self._locks: "OrderedDict[Hashable, asyncio.Lock]" = OrderedDict()

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    @property
    def size(self) -> int:
        return len(self)

    def __contains__(self, key: Hashable) -> bool:
        with self._lock:
            return key in self._entries

    def _lock_for(self, key: Hashable) -> asyncio.Lock:
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock

    def _forget_lock_if_idle(self, key: Hashable) -> None:
        lock = self._locks.get(key)
        if lock is not None and not lock.locked():
            del self._locks[key]

    @staticmethod
    def _to_cached(entry: _CacheEntry) -> CachedPatientLedger:
        return CachedPatientLedger(
            records=entry.records,
            snapshot_id=entry.snapshot_id,
            projection_complete=entry.projection_complete,
            patient_uuid=entry.patient_uuid,
            completeness=entry.completeness,
            etag=entry.etag,
        )

    def get(self, patient_uuid: str, snapshot_version: str) -> CachedPatientLedger | None:
        if not patient_uuid or not snapshot_version:
            return None
        key = (patient_uuid, snapshot_version)
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None
            self._entries.move_to_end(key)
            return self._to_cached(entry)

    def get_latest_for_patient(self, patient_uuid: str) -> CachedPatientLedger | None:
        if not patient_uuid:
            return None
        with self._lock:
            for key in reversed(self._store_keys()):
                if (isinstance(key, tuple) and key and key[0] == patient_uuid) or key == patient_uuid:
                    entry = self._entries[key]
                    self._entries.move_to_end(key)
                    return self._to_cached(entry)
        return None

    def _store_keys(self) -> list[Hashable]:
        return list(self._entries.keys())

    def put(
        self,
        patient_uuid: str,
        snapshot_version: str,
        records: Sequence[Mapping[str, Any]],
        completeness: Mapping[str, Any] | None = None,
        *,
        etag: str = "",
        projection_complete: bool = True,
    ) -> CachedPatientLedger:
        if not patient_uuid or not snapshot_version:
            raise ValueError("patient_uuid and snapshot_version are required")
        comp: dict[str, Any] = dict(completeness or {})
        complete = bool(comp.get("projection_complete", projection_complete))
        entry = _CacheEntry(
            records=tuple(dict(r) for r in records),
            snapshot_id=snapshot_version,
            etag=etag,
            projection_complete=complete,
            patient_uuid=patient_uuid,
            completeness=comp,
        )
        with self._lock:
            stale_keys = [
                k
                for k in self._entries
                if isinstance(k, tuple) and len(k) == 2 and k[0] == patient_uuid and k[1] != snapshot_version
            ]
            for stale in stale_keys:
                del self._entries[stale]
                self._forget_lock_if_idle(stale)
            key = (patient_uuid, snapshot_version)
            self._entries[key] = entry
            self._entries.move_to_end(key)
            while len(self._entries) > self._max_entries:
                evicted_key, _ = self._entries.popitem(last=False)
                self._forget_lock_if_idle(evicted_key)
        return self._to_cached(entry)

    def invalidate_patient(self, patient_uuid: str) -> int:
        with self._lock:
            keys = [
                k
                for k in self._entries
                if k == patient_uuid or (isinstance(k, tuple) and k and k[0] == patient_uuid)
            ]
            for k in keys:
                del self._entries[k]
                self._forget_lock_if_idle(k)
            return len(keys)

    async def get_ledger(self, key: Hashable, fetch: FetchFn) -> CachedPatientLedger:
        """Return the current records and verified snapshot, single-flighted per key."""
        async with self._lock_for(key):
            with self._lock:
                cached = self._entries.get(key)
            if_none_match = cached.etag if cached else None
            try:
                result = await fetch(if_none_match)
            except Exception as exc:
                if not _is_snapshot_race(exc):
                    raise
                result = await fetch(if_none_match)

            if result.not_modified:
                if cached is None:
                    raise RuntimeError(
                        "Querystore reported 304 Not Modified for an uncached patient chart"
                    )
                with self._lock:
                    self._entries.move_to_end(key)
                return self._to_cached(cached)

            assert result.records is not None
            assert result.snapshot_id is not None
            assert result.etag is not None
            entry = _CacheEntry(
                records=tuple(result.records),
                snapshot_id=result.snapshot_id,
                etag=result.etag,
                projection_complete=result.projection_complete,
                patient_uuid=key if isinstance(key, str) else "",
            )
            with self._lock:
                self._entries[key] = entry
                self._entries.move_to_end(key)
                while len(self._entries) > self._max_entries:
                    evicted_key, _ = self._entries.popitem(last=False)
                    self._forget_lock_if_idle(evicted_key)
            return self._to_cached(entry)

    async def get_records(self, key: Hashable, fetch: FetchFn) -> list[dict[str, Any]]:
        """Compatibility view of :meth:`get_ledger` returning a mutable list of records."""
        ledger = await self.get_ledger(key, fetch)
        return list(ledger.records)

    async def get_or_fetch(self, patient_uuid: str, client: Any) -> CachedPatientLedger:
        """Revalidate against a client exposing ``fetch_patient_ledger`` behind a per-patient lock."""
        async with self._lock_for(patient_uuid):
            current = self.get_latest_for_patient(patient_uuid)
            if_none_match = (current.etag or None) if current is not None else None
            try:
                fetched = await client.fetch_patient_ledger(
                    patient_uuid, if_none_match=if_none_match
                )
            except Exception as exc:
                if not _is_snapshot_race(exc):
                    raise
                fetched = await client.fetch_patient_ledger(
                    patient_uuid, if_none_match=if_none_match
                )
            if fetched.not_modified and current is not None:
                return current
            records = list(fetched.records or [])
            version = str(fetched.snapshot_id or fetched.etag or f"count:{len(records)}")
            return self.put(
                patient_uuid,
                version,
                records,
                {"projection_complete": fetched.projection_complete},
                etag=str(fetched.etag or ""),
                projection_complete=fetched.projection_complete,
            )


_default_cache: Optional[PatientLedgerCache] = None


def default_patient_ledger_cache() -> PatientLedgerCache:
    global _default_cache
    if _default_cache is None:
        _default_cache = PatientLedgerCache()
    return _default_cache


def reset_default_patient_ledger_cache() -> None:
    """Clear the process-level singleton. Test isolation only."""
    global _default_cache
    _default_cache = None
