"""Postgres ledger and durable enrichment queue for the pre-index capture service."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg

# One process on the host should own the scanner. The number is arbitrary but stable.
SCANNER_LOCK_KEY = 71_002_024


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class CaptureLocked(RuntimeError):
    pass


class Store:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self.pool = None
        self.lock_conn = None

    async def connect(self) -> None:
        self.pool = await asyncpg.create_pool(
            self.dsn, min_size=1, max_size=4, command_timeout=20,
        )
        # Advisory locks belong to a session, so keep this connection for the process
        # lifetime rather than returning it to the pool.
        self.lock_conn = await asyncpg.connect(self.dsn, timeout=15)
        locked = await self.lock_conn.fetchval(
            "SELECT pg_try_advisory_lock($1)", SCANNER_LOCK_KEY,
        )
        if not locked:
            await self.lock_conn.close()
            self.lock_conn = None
            await self.pool.close()
            self.pool = None
            raise CaptureLocked("another pre-index scanner owns this database")

    async def close(self) -> None:
        if self.lock_conn is not None:
            try:
                await self.lock_conn.execute("SELECT pg_advisory_unlock($1)", SCANNER_LOCK_KEY)
            except Exception:
                pass
            await self.lock_conn.close()
            self.lock_conn = None
        if self.pool is not None:
            await self.pool.close()
            self.pool = None

    async def start_run(self, config: dict[str, Any], host: str, pid: int) -> int:
        # A previous crash may have left a run open. Only the holder of the advisory lock
        # can get here, so closing any older open rows is safe.
        async with self.pool.acquire() as conn:
            await conn.execute("""
                UPDATE preindex_runs
                SET finished_at=COALESCE(finished_at, now()),
                    stop_reason=COALESCE(stop_reason, 'process restart')
                WHERE finished_at IS NULL
            """)
        return await self.pool.fetchval("""
            INSERT INTO preindex_runs (host, pid, config)
            VALUES ($1, $2, $3::jsonb)
            RETURNING id
        """, host, pid, json.dumps(config, sort_keys=True))

    async def finish_run(self, run_id: int, reason: str) -> None:
        await self.pool.execute("""
            UPDATE preindex_runs
            SET finished_at=now(), stop_reason=$2
            WHERE id=$1
        """, run_id, reason)

    async def latest_detection_id(self) -> int | None:
        return await self.pool.fetchval("SELECT max(item_id) FROM preindex_detections")

    async def latest_state_top(self) -> int | None:
        # Detection maximum is the highest sampled ID known to be live. Use it as the
        # resume seed when there is no explicit SEED_ITEM_ID. A hard resync can move the
        # anchor above the last sampled detection, so include those too.
        return await self.pool.fetchval("""
            SELECT greatest(
                (SELECT max(item_id) FROM preindex_detections),
                (SELECT max(new_top) FROM preindex_resync_events
                 WHERE action='hard_resync' AND new_top IS NOT NULL)
            )
        """)

    async def count_detections(self) -> int:
        return await self.pool.fetchval("SELECT count(*) FROM preindex_detections")

    async def record_attempts(self, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        await self.pool.executemany("""
            INSERT INTO preindex_probe_attempts
              (run_id,item_id,observed_at,outcome,http_status,elapsed_ms,attempt_no,proxy_label,error_code)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
        """, [(
            row.get("run_id"), row["item_id"], row["observed_at"], row["outcome"],
            row.get("http_status"), row.get("elapsed_ms"), row.get("attempt_no"),
            row.get("proxy_label"), row.get("error_code"),
        ) for row in rows])

    async def record_resync_event(self, run_id: int, action: str,
                                  old_top: int | None = None, new_top: int | None = None,
                                  old_lookahead: int | None = None,
                                  new_lookahead: int | None = None,
                                  skipped_count: int = 0,
                                  trigger_item_id: int | None = None,
                                  detail: str = "") -> None:
        await self.pool.execute("""
            INSERT INTO preindex_resync_events
              (run_id,action,old_top,new_top,old_lookahead,new_lookahead,
               skipped_count,trigger_item_id,detail)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
        """, run_id, action, old_top, new_top, old_lookahead, new_lookahead,
            skipped_count, trigger_item_id, detail[:1000])

    async def record_detection(self, detection: dict[str, Any], enqueue: bool = True) -> bool:
        """Insert the immutable first sighting. Return True only for the first one."""
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                inserted = await conn.fetchval("""
                    INSERT INTO preindex_detections
                      (item_id,first_seen_at,first_http_status,first_location,first_slug,
                       first_title,first_duration_ms,first_proxy_label,first_run_id,discovery_phase)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
                    ON CONFLICT (item_id) DO NOTHING
                    RETURNING item_id
                """, detection["item_id"], detection["first_seen_at"],
                    detection["http_status"], detection.get("location"),
                    detection.get("slug"), detection.get("title"),
                    detection.get("duration_ms"), detection.get("proxy_label"),
                    detection.get("run_id"), detection.get("phase", "scan"))
                if inserted is None:
                    return False
                if enqueue:
                    await conn.execute("""
                        INSERT INTO preindex_enrichment_queue (item_id)
                        VALUES ($1)
                        ON CONFLICT (item_id) DO NOTHING
                    """, inserted)
                return True

    async def claim_enrichment(self, lock_seconds: int = 300) -> int | None:
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("""
                    UPDATE preindex_enrichment_queue
                    SET state='pending', locked_until=NULL, updated_at=now()
                    WHERE state='running' AND locked_until < now()
                """)
                row = await conn.fetchrow("""
                    SELECT item_id
                    FROM preindex_enrichment_queue
                    WHERE state='pending' AND available_at <= now()
                    ORDER BY available_at, item_id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                """)
                if row is None:
                    return None
                await conn.execute("""
                    UPDATE preindex_enrichment_queue
                    SET state='running', attempts=attempts+1,
                        locked_until=now() + ($2::text || ' seconds')::interval,
                        updated_at=now()
                    WHERE item_id=$1
                """, row["item_id"], str(lock_seconds))
                return row["item_id"]

    async def mark_enrichment_done(self, item_id: int) -> None:
        await self.pool.execute("""
            UPDATE preindex_enrichment_queue
            SET state='done', locked_until=NULL, last_error=NULL, updated_at=now()
            WHERE item_id=$1
        """, item_id)

    async def mark_enrichment_failure(self, item_id: int, error: str,
                                      max_attempts: int = 3, retry_seconds: int = 60) -> None:
        await self.pool.execute("""
            UPDATE preindex_enrichment_queue
            SET state=CASE WHEN attempts >= $2 THEN 'failed' ELSE 'pending' END,
                available_at=CASE WHEN attempts >= $2 THEN available_at
                                  ELSE now() + ($3::text || ' seconds')::interval END,
                locked_until=NULL, last_error=$4, updated_at=now()
            WHERE item_id=$1
        """, item_id, max_attempts, str(retry_seconds), error[:1000])

    async def save_snapshot(self, snapshot: dict[str, Any]) -> None:
        await self.pool.execute("""
            INSERT INTO preindex_item_snapshots
              (item_id,fetched_at,final_url,http_status,content_sha256,content_bytes,
               extractor_version,raw_html,payloads,normalized,response_meta)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10::jsonb,$11::jsonb)
            ON CONFLICT (item_id, content_sha256) DO NOTHING
        """, snapshot["item_id"], snapshot["fetched_at"], snapshot["final_url"],
            snapshot["http_status"], snapshot["content_sha256"], snapshot["content_bytes"],
            snapshot["extractor_version"], snapshot["raw_html"],
            json.dumps(snapshot["payloads"], ensure_ascii=False),
            json.dumps(snapshot["normalized"], ensure_ascii=False),
            json.dumps(snapshot["response_meta"], ensure_ascii=False))

    async def queue_stats(self) -> dict[str, int]:
        row = await self.pool.fetchrow("""
            SELECT
              count(*) FILTER (WHERE state='pending') AS pending,
              count(*) FILTER (WHERE state='running') AS running,
              count(*) FILTER (WHERE state='done') AS done,
              count(*) FILTER (WHERE state='failed') AS failed
            FROM preindex_enrichment_queue
        """)
        return {key: int(row[key]) for key in ("pending", "running", "done", "failed")}
