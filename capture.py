"""Bounded item-ID frontier capture with durable item-page snapshots.

This is an experiment build of vinted-realtime-monitor. It keeps the frontier/pending-set
logic but adds:
  * a small, bounded session/proxy pool
  * every probe outcome persisted in Postgres
  * first-seen item rows inserted before any page enrichment
  * a separate retrying item-page snapshot worker

Run with:  python capture.py
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import signal
import socket
import time
import zlib
from datetime import datetime, timezone

from dotenv import load_dotenv

from extractor import RotatingSession, SessionFactory
from preindex_snapshot import fetch_item_snapshot
from preindex_store import CaptureLocked, Store
from vinted import (
    CATALOG_SAMPLES, DOMAIN, err, find_frontier, newest_catalog_id,
    probe_detailed, require_proxy,
)

load_dotenv()

# This is the small pilot configuration. The upstream defaults (200 sessions / 150
# concurrency) are explicitly NOT the capture defaults.
CONCURRENCY = int(os.getenv("CONCURRENCY", "4"))
SESSIONS = int(os.getenv("SESSIONS", "8"))
LOOKAHEAD = int(os.getenv("LOOKAHEAD", "250"))
SAMPLE_STRIDE = max(1, int(os.getenv("SAMPLE_STRIDE", "1")))
MAX_AGE = float(os.getenv("MAX_AGE", "90"))
PROBE_INTERVAL = float(os.getenv("PROBE_INTERVAL", "1.0"))
PENDING_CAP = int(os.getenv("PENDING_CAP", "5000"))
HEARTBEAT = float(os.getenv("HEARTBEAT", "10"))
ENRICH_SESSIONS = int(os.getenv("ENRICH_SESSIONS", "2"))
ENRICH_POLL_SECONDS = float(os.getenv("ENRICH_POLL_SECONDS", "2"))
ENRICH_MAX_ATTEMPTS = int(os.getenv("ENRICH_MAX_ATTEMPTS", "3"))
ENRICH_RETRY_SECONDS = int(os.getenv("ENRICH_RETRY_SECONDS", "60"))
BLOCK_COOLDOWN = float(os.getenv("BLOCK_COOLDOWN", "20"))
RESYNC_ENABLED = os.getenv("RESYNC_ENABLED", "1") == "1"
RESYNC_INTERVAL = float(os.getenv("RESYNC_INTERVAL", "60"))
RESYNC_CATCHUP_INTERVAL = float(os.getenv("RESYNC_CATCHUP_INTERVAL", "15"))
RESYNC_CATCHUP_FACTOR = max(1.0, float(os.getenv("RESYNC_CATCHUP_FACTOR", "2")))
RESYNC_MAX_LOOKAHEAD = int(os.getenv("RESYNC_MAX_LOOKAHEAD", "8000"))
RESYNC_PROBE_OFFSETS = tuple(
    int(part) for part in os.getenv("RESYNC_PROBE_OFFSETS", "1,251,501").split(",")
    if part.strip()
) or (1,)
ENRICH_ALL = os.getenv("ENRICH_ALL", "0") == "1"
ENRICH_TITLE_REGEX = os.getenv("ENRICH_TITLE_REGEX", "").strip()
ENRICH_SAMPLE_MOD = max(0, int(os.getenv("ENRICH_SAMPLE_MOD", "0")))
DURATION_MINUTES = float(os.getenv("PREINDEX_DURATION_MINUTES", "0"))
SEED_ITEM_ID = int(os.getenv("SEED_ITEM_ID", "0") or 0)
SKIP_FRONTIER_SEARCH = os.getenv("SKIP_FRONTIER_SEARCH", "0") == "1"
PREINDEX_DATABASE_URL = os.getenv("PREINDEX_DATABASE_URL", "")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger("preindex")
logging.Formatter.converter = time.gmtime


class Stats:
    def __init__(self, top):
        self.top = top
        self.pending = 0
        self.born = 0
        self.absent = 0
        self.blocked = 0
        self.error = 0
        self.unexpected = 0
        self.gaveup = 0
        self.sampled_ids = 0
        self.last_probe_ms = None
        self.started = time.monotonic()
        self.lookahead = LOOKAHEAD
        self.resync_checks = 0
        self.resync_expands = 0
        self.resync_clears = 0
        self.resync_hard = 0


def should_snapshot(item_id: int, title: str) -> bool:
    """Choose which detections get the heavy full-page snapshot.

    Detection is always recorded. Set ENRICH_ALL=1 to snapshot everything (viable only
    for a short sentinel run), or use a title regex and/or deterministic 1-in-N sample.
    """
    if ENRICH_ALL:
        return True
    if ENRICH_TITLE_REGEX and re.search(ENRICH_TITLE_REGEX, title or "", re.I):
        return True
    if ENRICH_SAMPLE_MOD and zlib.crc32(str(item_id).encode()) % ENRICH_SAMPLE_MOD == 0:
        return True
    return False


def sample_id_for_block(block: int, stride: int) -> int:
    """One deterministic pseudo-random sample per block of `stride` consecutive IDs."""
    if stride <= 1:
        return block
    return block * stride + zlib.crc32(str(block).encode()) % stride


class LimitedSession:
    """Give find_frontier/newest_catalog_id a bounded view of the session pool."""

    def __init__(self, session, semaphore):
        self.session = session
        self.semaphore = semaphore

    async def get(self, *args, **kwargs):
        async with self.semaphore:
            return await self.session.get(*args, **kwargs)


def _attempt_outcome(detail):
    outcome = detail["outcome"]
    if outcome in ("born", "absent", "blocked", "error", "unexpected"):
        return outcome
    return "unexpected"


async def watch(factory, store, run_id, top, stop_event, deadline, stats):
    """Chase the sampled frontier, writing first-seen rows and all probe attempts."""
    sem = asyncio.Semaphore(max(1, CONCURRENCY))
    base_lookahead = max(1, LOOKAHEAD)
    lookahead = base_lookahead
    pending = {}  # id -> [first_enrolled, last_probe, attempts]
    next_block = top // SAMPLE_STRIDE + 1
    blocked_until = 0.0
    next_resync_check = (
        time.monotonic() + RESYNC_INTERVAL if RESYNC_ENABLED else float("inf")
    )

    async def probe_one(item_id, attempt_no):
        async with sem:
            ext = factory.acquire()
            if ext is None:
                return {
                    "item_id": item_id, "outcome": "error", "http_status": None,
                    "duration_ms": None, "error_code": "no-session",
                    "observed_at": datetime.now(timezone.utc), "proxy_label": None,
                    "attempt_no": attempt_no, "title": "", "slug": "", "location": "",
                }
            detail = await probe_detailed(ext.session, item_id)
            observed_at = datetime.now(timezone.utc)
            outcome = _attempt_outcome(detail)
            release_status = "error"
            release_reason = str(detail["http_status"] or detail["error_code"] or "net")
            if outcome == "born":
                release_status, release_reason = "born", detail["title"]
            elif outcome == "absent":
                release_status, release_reason = "absent", ""
            await factory.release(ext, release_status, release_reason)
            return {
                "item_id": item_id, "outcome": outcome,
                "http_status": detail["http_status"], "duration_ms": detail["duration_ms"],
                "error_code": detail["error_code"], "observed_at": observed_at,
                "proxy_label": ext.proxy_label, "attempt_no": attempt_no,
                "title": detail["title"], "slug": detail["slug"],
                "location": detail["location"],
            }

    async def boundary_resync_check():
        """Probe just beyond the base lookahead to detect that top has fallen behind."""
        ids = [top + base_lookahead + offset for offset in RESYNC_PROBE_OFFSETS]
        checks = await asyncio.gather(*(probe_one(item_id, 0) for item_id in ids))
        await store.record_attempts([
            {
                "run_id": run_id, "item_id": result["item_id"],
                "observed_at": result["observed_at"], "outcome": result["outcome"],
                "http_status": result["http_status"], "elapsed_ms": result["duration_ms"],
                "attempt_no": 0, "proxy_label": result["proxy_label"],
                "error_code": result["error_code"],
            }
            for result in checks
        ])
        return checks

    while not stop_event.is_set() and (deadline is None or time.monotonic() < deadline):
        now = time.time()
        if now < blocked_until:
            await asyncio.sleep(min(5.0, blocked_until - now))
            continue

        # Automatic frontier resync watchdog. Probe just outside the base lookahead;
        # a born result means the sampled top has fallen behind. First try catching up by
        # widening LOOKAHEAD (without dropping the pending set); only after the maximum
        # is reached do we fall back to a hard frontier sweep that intentionally skips
        # the gap, which is recorded in preindex_resync_events.
        if RESYNC_ENABLED and time.monotonic() >= next_resync_check:
            stats.resync_checks += 1
            checks = await boundary_resync_check()
            blocked_checks = sum(1 for r in checks if r["outcome"] == "blocked")
            if blocked_checks:
                blocked_until = max(blocked_until, time.time() + BLOCK_COOLDOWN)
                log.warning("resync check blocked %d; cooling down %.0fs",
                            blocked_checks, BLOCK_COOLDOWN)
                next_resync_check = time.monotonic() + RESYNC_CATCHUP_INTERVAL
                continue
            born_checks = [r for r in checks if r["outcome"] == "born"]
            if born_checks:
                trigger = min(r["item_id"] for r in born_checks)
                old_lookahead = lookahead
                if lookahead < RESYNC_MAX_LOOKAHEAD:
                    lookahead = min(
                        RESYNC_MAX_LOOKAHEAD,
                        max(lookahead + 1, int(lookahead * RESYNC_CATCHUP_FACTOR)),
                    )
                    stats.lookahead = lookahead
                    stats.resync_expands += 1
                    await store.record_resync_event(
                        run_id, "catchup_expand", old_top=top, new_top=top,
                        old_lookahead=old_lookahead, new_lookahead=lookahead,
                        trigger_item_id=trigger,
                        detail="boundary probe returned born",
                    )
                    log.warning(
                        "resync drift: +%s is born; LOOKAHEAD %s -> %s",
                        trigger, old_lookahead, lookahead,
                    )
                    next_resync_check = time.monotonic() + RESYNC_CATCHUP_INTERVAL
                else:
                    old_top = top
                    try:
                        from latency import sweep_frontier
                        frontier = await sweep_frontier(factory, top)
                    except Exception as error:
                        log.warning("hard resync sweep failed: %s: %s",
                                    error.__class__.__name__, str(error)[:200])
                        await store.record_resync_event(
                            run_id, "hard_resync_failed", old_top=old_top, new_top=old_top,
                            old_lookahead=lookahead, new_lookahead=base_lookahead,
                            trigger_item_id=trigger,
                            detail=f"{error.__class__.__name__}: {str(error)[:300]}",
                        )
                        next_resync_check = time.monotonic() + RESYNC_INTERVAL
                    else:
                        new_top = max(top, int(frontier))
                        old_lookahead = lookahead
                        if new_top > top:
                            skipped = new_top - old_top
                            top = new_top
                            stats.top = top
                            pending.clear()
                            next_block = top // SAMPLE_STRIDE + 1
                            lookahead = base_lookahead
                            stats.lookahead = lookahead
                            stats.resync_hard += 1
                            await store.record_resync_event(
                                run_id, "hard_resync", old_top=old_top, new_top=new_top,
                                old_lookahead=old_lookahead, new_lookahead=lookahead,
                                skipped_count=skipped, trigger_item_id=trigger,
                                detail="frontier sweep after max lookahead was exceeded",
                            )
                            log.warning(
                                "HARD RESYNC top %s -> %s (skipped %s IDs); LOOKAHEAD -> %s",
                                old_top, new_top, skipped, lookahead,
                            )
                        else:
                            await store.record_resync_event(
                                run_id, "hard_resync_failed", old_top=old_top, new_top=old_top,
                                old_lookahead=old_lookahead, new_lookahead=base_lookahead,
                                trigger_item_id=trigger,
                                detail=f"sweep returned {frontier}; no progress",
                            )
                            log.warning("hard resync made no progress: frontier=%s", frontier)
                        next_resync_check = time.monotonic() + RESYNC_INTERVAL
                continue
            if all(r["outcome"] == "absent" for r in checks):
                if lookahead > base_lookahead:
                    old_lookahead = lookahead
                    lookahead = base_lookahead
                    stats.lookahead = lookahead
                    stats.resync_clears += 1
                    await store.record_resync_event(
                        run_id, "catchup_clear", old_top=top, new_top=top,
                        old_lookahead=old_lookahead, new_lookahead=lookahead,
                        detail="boundary probes absent; returned to base lookahead",
                    )
                    log.info("resync caught up; LOOKAHEAD %s -> %s",
                             old_lookahead, lookahead)
                next_resync_check = time.monotonic() + RESYNC_INTERVAL
            else:
                # No born result, but some probes were blocked/errored: inconclusive.
                log.warning("resync check inconclusive; will retry")
                next_resync_check = time.monotonic() + RESYNC_CATCHUP_INTERVAL
            continue

        # Enroll one sampled ID per block. With SAMPLE_STRIDE=1 this is the original
        # contiguous loop. The first sample just above the horizon is allowed when the
        # pending set is empty, so a run of holes cannot stall the whole sampler.
        while True:
            candidate = sample_id_for_block(next_block, SAMPLE_STRIDE)
            if candidate <= top:
                next_block += 1
                continue
            if candidate > top + lookahead and pending:
                break
            pending.setdefault(candidate, [now, now, 0])
            next_block += 1
            stats.sampled_ids += 1
            if candidate > top + lookahead:
                break

        # Abandon only by time. This is what catches IDs that become live out of order.
        for item_id, state in list(pending.items()):
            if now - state[0] >= MAX_AGE:
                del pending[item_id]
                stats.gaveup += 1
        if len(pending) > PENDING_CAP:
            for item_id in sorted(pending, key=lambda key: pending[key][0])[:len(pending) - PENDING_CAP]:
                del pending[item_id]
                stats.gaveup += 1

        stats.pending = len(pending)
        due = [item_id for item_id, state in pending.items()
               if now - state[1] >= PROBE_INTERVAL]
        if not due:
            await asyncio.sleep(min(1.0, PROBE_INTERVAL))
            continue

        attempts = {}
        for item_id in due:
            state = pending[item_id]
            state[1] = now
            state[2] += 1
            attempts[item_id] = state[2]

        results = await asyncio.gather(
            *(probe_one(item_id, attempts[item_id]) for item_id in due)
        )
        blocked_count = sum(1 for result in results if result["outcome"] == "blocked")
        if blocked_count:
            blocked_until = max(blocked_until, time.time() + BLOCK_COOLDOWN)
            log.warning("blocked %d probes; cooling down %.0fs", blocked_count, BLOCK_COOLDOWN)
        await store.record_attempts([
            {
                "run_id": run_id, "item_id": result["item_id"],
                "observed_at": result["observed_at"], "outcome": result["outcome"],
                "http_status": result["http_status"], "elapsed_ms": result["duration_ms"],
                "attempt_no": result["attempt_no"], "proxy_label": result["proxy_label"],
                "error_code": result["error_code"],
            }
            for result in results
        ])

        for result in results:
            item_id = result["item_id"]
            outcome = result["outcome"]
            if outcome == "born":
                if item_id not in pending:
                    continue
                pending.pop(item_id, None)
                if result["duration_ms"] is not None:
                    stats.last_probe_ms = result["duration_ms"]
                phase = "scan"
                inserted = await store.record_detection(
                    {
                        "item_id": item_id, "first_seen_at": result["observed_at"],
                        "http_status": result["http_status"], "location": result["location"],
                        "slug": result["slug"], "title": result["title"],
                        "duration_ms": result["duration_ms"], "proxy_label": result["proxy_label"],
                        "run_id": run_id, "phase": phase,
                    },
                    enqueue=should_snapshot(item_id, result["title"]),
                )
                stats.born += 1
                if item_id > top:
                    top = item_id
                    stats.top = top
                log.info("born %d %s%s", item_id, result["title"],
                         "" if inserted else " (already recorded)")
            elif outcome == "absent":
                stats.absent += 1
            elif outcome == "blocked":
                stats.blocked += 1
            elif outcome == "error":
                stats.error += 1
            else:
                stats.unexpected += 1

        # Purge candidates that became irrelevant? They stay until MAX_AGE so late births
        # are still captured; no distance-based dropping beyond PENDING_CAP above.
        await asyncio.sleep(0)


async def heartbeat(stats, store, factory, enrich_factory, stop_event):
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=HEARTBEAT)
        except asyncio.TimeoutError:
            pass
        if stop_event.is_set():
            return
        try:
            queue = await store.queue_stats()
            log.info(
                "top=%s lookahead=%s pending=%s born=%s absent=%s blocked=%s error=%s "
                "gaveup=%s resync[c=%s e=%s clear=%s hard=%s] "
                "detector_pool=%s/%s enrich_pool=%s/%s queue=%s",
                stats.top, stats.lookahead, stats.pending, stats.born, stats.absent, stats.blocked,
                stats.error, stats.gaveup,
                stats.resync_checks, stats.resync_expands, stats.resync_clears,
                stats.resync_hard, factory.live_count(), SESSIONS,
                enrich_factory.live_count(), ENRICH_SESSIONS, queue,
            )
        except Exception as error:
            log.warning("heartbeat query failed: %s", error.__class__.__name__)


async def enrichment_loop(store, factory, stop_event, stats):
    """Fetch pages for new detections without blocking the frontier probe loop."""
    while not stop_event.is_set():
        ext = factory.acquire()
        if ext is None:
            await asyncio.sleep(ENRICH_POLL_SECONDS)
            continue
        item_id = None
        try:
            item_id = await store.claim_enrichment()
            if item_id is None:
                await factory.release(ext, "absent", "")
                await asyncio.sleep(ENRICH_POLL_SECONDS)
                continue
            result = await fetch_item_snapshot(ext.session, item_id, DOMAIN)
            if result.get("ok"):
                await store.save_snapshot(result["snapshot"])
                await store.mark_enrichment_done(item_id)
                log.info("snapshot %d bytes=%d", item_id, result["snapshot"]["content_bytes"])
                await factory.release(ext, "born", "snapshot")
            else:
                await store.mark_enrichment_failure(
                    item_id, result.get("error", "unknown"),
                    ENRICH_MAX_ATTEMPTS, ENRICH_RETRY_SECONDS,
                )
                log.warning("snapshot failed %d: %s", item_id, result.get("error", "unknown"))
                status = result.get("http_status")
                await factory.release(ext, "error", str(status) if status else "net")
        except Exception as error:
            try:
                await store.mark_enrichment_failure(
                    item_id, error.__class__.__name__, ENRICH_MAX_ATTEMPTS,
                    ENRICH_RETRY_SECONDS,
                )
            except Exception:
                pass
            log.warning("enrichment error: %s: %s", error.__class__.__name__, str(error)[:300])
            await factory.release(ext, "error", "net")
        await asyncio.sleep(0.2)


def _config(top):
    return {
        "concurrency": CONCURRENCY, "sessions": SESSIONS, "lookahead": LOOKAHEAD,
        "sample_stride": SAMPLE_STRIDE, "max_age": MAX_AGE,
        "probe_interval": PROBE_INTERVAL, "pending_cap": PENDING_CAP,
        "enrich_sessions": ENRICH_SESSIONS, "domain": DOMAIN, "seed_top": top,
        "enrich_all": ENRICH_ALL, "enrich_title_regex": ENRICH_TITLE_REGEX,
        "enrich_sample_mod": ENRICH_SAMPLE_MOD, "duration_minutes": DURATION_MINUTES,
        "block_cooldown": BLOCK_COOLDOWN,
        "resync_enabled": RESYNC_ENABLED, "resync_interval": RESYNC_INTERVAL,
        "resync_catchup_interval": RESYNC_CATCHUP_INTERVAL,
        "resync_catchup_factor": RESYNC_CATCHUP_FACTOR,
        "resync_max_lookahead": RESYNC_MAX_LOOKAHEAD,
        "resync_probe_offsets": list(RESYNC_PROBE_OFFSETS),
    }


async def main():
    if not PREINDEX_DATABASE_URL:
        raise SystemExit("PREINDEX_DATABASE_URL is required")
    require_proxy()
    if CONCURRENCY > SESSIONS:
        raise SystemExit("CONCURRENCY must not exceed SESSIONS")
    if SAMPLE_STRIDE < 1:
        raise SystemExit("SAMPLE_STRIDE must be at least 1")
    if RESYNC_ENABLED and RESYNC_MAX_LOOKAHEAD < LOOKAHEAD:
        raise SystemExit("RESYNC_MAX_LOOKAHEAD must be >= LOOKAHEAD")

    store = Store(PREINDEX_DATABASE_URL)
    await store.connect()
    try:
        # The caller can resume from a fresh explicit seed, otherwise continue from the
        # highest detection already stored. If neither exists we ask the current search
        # endpoint for an initial seed, then use item-page probes to find its frontier.
        seed = max(SEED_ITEM_ID, await store.latest_state_top() or 0)
        factory = SessionFactory(target=SESSIONS, create_concurrency=min(4, SESSIONS))
        enrich_factory = SessionFactory(target=ENRICH_SESSIONS, create_concurrency=1)
        await factory.prewarm(SESSIONS)
        await enrich_factory.prewarm(ENRICH_SESSIONS)
        if factory.live_count() == 0:
            raise SystemExit("no sessions could be created (check FR proxy / Vinted access)")
        if enrich_factory.live_count() == 0:
            raise SystemExit("no enrichment sessions could be created")
        event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, event.set)
            except NotImplementedError:
                pass
        replenisher = asyncio.create_task(factory.replenish_loop())
        enrich_replenisher = asyncio.create_task(enrich_factory.replenish_loop())
        try:
            boot = LimitedSession(
                RotatingSession(factory), asyncio.Semaphore(max(1, CONCURRENCY)),
            )
            if seed <= 0:
                seed = await newest_catalog_id(
                    boot, samples=min(CATALOG_SAMPLES, SESSIONS), retries=2,
                )
                log.info("seed from search: %s", seed)
            if not seed:
                raise SystemExit("could not obtain a seed item ID")
            if not SKIP_FRONTIER_SEARCH:
                top = await find_frontier(boot, seed)
            else:
                top = seed
            log.info("frontier top=%s seed=%s stride=%s", top, seed, SAMPLE_STRIDE)
            log.info(
                "resync policy: enabled=%s interval=%ss catchup=%ss factor=%s max=%s",
                RESYNC_ENABLED, RESYNC_INTERVAL, RESYNC_CATCHUP_INTERVAL,
                RESYNC_CATCHUP_FACTOR, RESYNC_MAX_LOOKAHEAD,
            )
            log.info(
                "snapshot policy: all=%s title_regex=%r sample_mod=%s",
                ENRICH_ALL, ENRICH_TITLE_REGEX, ENRICH_SAMPLE_MOD,
            )
            run_id = await store.start_run(_config(top), socket.gethostname(), os.getpid())
            stats = Stats(top)
            hb = asyncio.create_task(heartbeat(
                stats, store, factory, enrich_factory, event,
            ))
            enrich = asyncio.create_task(enrichment_loop(store, enrich_factory, event, stats))
            deadline = time.monotonic() + DURATION_MINUTES * 60 if DURATION_MINUTES > 0 else None
            reason = "error"
            try:
                await watch(factory, store, run_id, top, event, deadline, stats)
                reason = "duration" if deadline is not None and time.monotonic() >= deadline else "stopped"
            finally:
                event.set()
                await asyncio.gather(hb, enrich, return_exceptions=True)
                await store.finish_run(run_id, reason)
        finally:
            replenisher.cancel()
            enrich_replenisher.cancel()
            await asyncio.gather(replenisher, enrich_replenisher, return_exceptions=True)
            await factory.close()
            await enrich_factory.close()
    finally:
        await store.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except CaptureLocked as error:
        err(str(error))
        raise SystemExit(2)
    except KeyboardInterrupt:
        err("stopped.")
