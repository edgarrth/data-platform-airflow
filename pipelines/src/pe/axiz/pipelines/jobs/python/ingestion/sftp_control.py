"""Registro de generaciones SFTP y reservas de P30/P01 en platform_control."""

import re
import stat
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from uuid import uuid4

import yaml
from pe.axiz.data_engineering.ingestion.sftp import Attributes, Observation, Policy, observe
from psycopg.rows import dict_row

SOURCE = "sftp_settlements"


@dataclass(frozen=True)
class Route:
    directory: str
    pattern: str
    mode: str
    stability: Policy
    max_entries: int
    max_bytes: int
    chunk: int
    rehash_files: int
    rehash_bytes: int
    rehash_seconds: int
    lookback: int
    timeout: int
    dataset: str = "settlements"

    @classmethod
    def load(cls, path: Path, settings, dataset="settlements"):
        route = yaml.safe_load(path.read_text())["routes"][dataset]
        if (
            dataset not in ("settlements", "fees", "adjustments")
            or route["dataset"] != dataset
            or (route["source_id"], route["contract_version"], route["protection"])
            != (
                SOURCE,
                "2" if dataset == "settlements" else "1",
                "CRY-SFTP-01" if dataset == "settlements" else "original",
            )
        ):
            raise ValueError("Ruta de liquidaciones no autorizada")
        mode = settings.get("SFTP_ROUTE_POLICY", route["policy"])
        if mode not in ("scheduled", "hybrid", "event"):
            raise ValueError("Política de entrega no válida")
        result = cls(
            route["directory"],
            route["pattern"],
            mode,
            Policy.from_settings(settings),
            *(
                int(settings["SFTP_" + k])
                for k in (
                    "MAX_LIST_ENTRIES",
                    "MAX_FILE_BYTES",
                    "READ_CHUNK_BYTES",
                    "REHASH_MAX_FILES_PER_RUN",
                    "REHASH_MAX_BYTES_PER_RUN",
                    "REHASH_INTERVAL_SECONDS",
                    "REHASH_LOOKBACK_HOURS",
                    "EXPECTED_FILE_TIMEOUT_SECONDS",
                )
            ),
            dataset,
        )
        if (
            not 0 < result.max_bytes <= result.rehash_bytes
            or not 0 < result.chunk <= 2**20
            or min(
                result.timeout,
                result.max_entries,
                result.rehash_files,
                result.rehash_seconds,
                result.lookback,
            )
            <= 0
        ):
            raise ValueError("Presupuesto SFTP insuficiente")
        return result


def attrs(info):
    return Attributes(info.st_size, info.st_mtime)


def history(row):
    return Observation(
        Attributes(row["size_bytes"], row["remote_mtime"]),
        row["last_changed_at"],
        row["last_observed_at"],
        row["last_counted_at"],
        row["stable_observation_count"],
        row["observation_gap"],
        row["awaiting_extra"],
    )


def register(conn, route, path, day, attributes, *, revision=None, rehash_owner=None):
    """Serializa el avance de una ruta. Un cambio invalida también un claim en curso."""
    with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (SOURCE + path,))
        row = cur.execute(
            """
            SELECT * FROM control.sftp_observation WHERE source_id=%s AND remote_path=%s
            AND current_generation FOR UPDATE
        """,
            (SOURCE, path),
        ).fetchone()
        now = cur.execute("SELECT clock_timestamp() AS observed").fetchone()["observed"]
        if revision is not None and (not row or str(row["candidate_id"]) != revision):
            return False
        if rehash_owner is not None and (
            revision is None
            or row["claim_owner"] != rehash_owner
            or row["lease_until"] is None
            or row["lease_until"] <= now
            or row["status"] not in ("RAW_COMMITTED", "DUPLICATE")
        ):
            return False
        if not row or history(row).attributes != attributes or revision:
            if row:
                cur.execute(
                    """
                    UPDATE control.sftp_observation SET current_generation=false,
                    status=CASE WHEN status IN ('RAW_COMMITTED','DUPLICATE','QUARANTINED') THEN status
                                ELSE 'SUPERSEDED' END,updated_at=%s WHERE candidate_id=%s
                """,
                    (now, row["candidate_id"]),
                )
            cur.execute(
                """
                INSERT INTO control.sftp_observation(
                    source_id,remote_path,observation_generation,dataset_id,route_policy,expected_window,
                    size_bytes,remote_mtime,first_seen_at,last_observed_at,last_changed_at,last_counted_at,
                    stable_observation_count,status,candidate_id,deadline_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,1,%s,%s,%s)
            """,
                (
                    SOURCE,
                    path,
                    row["observation_generation"] + 1 if row else 1,
                    route.dataset,
                    route.mode,
                    day,
                    attributes.size,
                    attributes.mtime,
                    now,
                    now,
                    now,
                    now,
                    "REVISION_PENDING" if revision else ("WRITING" if row else "OBSERVED"),
                    uuid4(),
                    now + timedelta(seconds=route.timeout),
                ),
            )
            return True
        if row["status"] in ("RAW_COMMITTED", "DUPLICATE", "QUARANTINED"):
            return
        if row["status"] == "CLAIMED" and row["lease_until"] > now:
            return
        obs = observe(history(row), attributes, now, route.stability)
        eligible = (
            obs.eligible(route.stability, allow_empty=route.dataset == "fees")
            and attributes.size <= route.max_bytes
        )
        cur.execute(
            """
            UPDATE control.sftp_observation SET status=%s,last_observed_at=%s,last_counted_at=%s,
                stable_observation_count=%s,observation_gap=%s,awaiting_extra=%s,
                updated_at=%s,lease_until=NULL,claim_owner=NULL,last_error_code=%s
            WHERE candidate_id=%s
        """,
            (
                "STABLE_CANDIDATE" if eligible else "WRITING",
                now,
                obs.counted_at,
                obs.count,
                obs.had_gap,
                obs.awaiting_extra,
                now,
                "OVERSIZE" if attributes.size > route.max_bytes else None,
                row["candidate_id"],
            ),
        )
        if eligible and row["route_policy"] != "scheduled":
            cur.execute(
                """
                INSERT INTO control.sftp_signal(event_id,candidate_id)
                VALUES (%s,%s) ON CONFLICT(candidate_id) DO NOTHING
            """,
                (uuid4(), row["candidate_id"]),
            )


def discover(conn, sftp, route):
    for n, entry in enumerate(sftp.listdir_iter(route.directory, read_aheads=1)):
        if n >= route.max_entries:
            raise OverflowError("Demasiadas entradas para el sondeo")
        match = re.fullmatch(route.pattern, entry.filename)
        if match and stat.S_ISREG(entry.st_mode):
            day = date.fromisoformat(match["day"])
            register(conn, route, route.directory + "/" + entry.filename, day, attrs(entry))


def pending_signals(conn, *, reserve=False, dataset="settlements"):
    with conn.transaction():
        rows = conn.execute(
            """
            SELECT s.event_id FROM control.sftp_signal s JOIN control.sftp_observation o USING(candidate_id)
            WHERE o.current_generation AND o.status='STABLE_CANDIDATE' AND o.source_id=%s AND o.dataset_id=%s
                AND o.route_policy<>'scheduled' AND s.consumed_at IS NULL
                AND (s.emitted_at IS NULL OR s.emitted_at<clock_timestamp()-interval '5 minutes')
            ORDER BY s.created_at LIMIT 32 FOR UPDATE OF s SKIP LOCKED
        """,
            (SOURCE, dataset),
        ).fetchall()
        if reserve and rows:
            conn.execute(
                "UPDATE control.sftp_signal SET emitted_at=clock_timestamp() WHERE event_id=ANY(%s)",
                ([row[0] for row in rows],),
            )
        return len(rows)


def candidates(conn, *, scheduled: bool, dataset="settlements", path=None):
    return [
        str(row[0])
        for row in conn.execute(
            """
        SELECT candidate_id FROM control.sftp_observation WHERE current_generation AND source_id=%s
            AND status='STABLE_CANDIDATE' AND dataset_id=%s
            AND (route_policy<>%s OR %s::text IS NOT NULL) AND (%s::text IS NULL OR remote_path=%s)
        ORDER BY last_changed_at,candidate_id LIMIT 32
    """,
            (SOURCE, dataset, "event" if scheduled else "scheduled", path, path, path),
        ).fetchall()
    ]


def claim(conn, ids, owner):
    result = []
    with conn.transaction():
        for candidate in ids:
            row = conn.execute(
                """
                UPDATE control.sftp_observation SET status='CLAIMED',claim_owner=%s,
                    lease_until=clock_timestamp()+interval '15 minutes',
                    attempt_id=CASE WHEN claim_owner=%s THEN attempt_id ELSE %s END,
                    fence_version=fence_version+CASE WHEN claim_owner=%s THEN 0 ELSE 1 END
                WHERE candidate_id=%s AND current_generation AND
                    (status='STABLE_CANDIDATE' OR (status='CLAIMED' AND claim_owner=%s AND lease_until>clock_timestamp()))
                RETURNING fence_version,attempt_id
            """,
                (owner, owner, uuid4(), owner, candidate, owner),
            ).fetchone()
            if row:
                result.append({"candidate": candidate, "fence": row[0], "attempt_id": str(row[1])})
    return result


def locked(conn, ref):
    with conn.cursor(row_factory=dict_row) as cur:
        row = cur.execute(
            """
            SELECT * FROM control.sftp_observation WHERE candidate_id=%s AND current_generation
              AND fence_version=%s AND attempt_id=%s AND status='CLAIMED' AND lease_until>clock_timestamp()
            FOR UPDATE
        """,
            (ref["candidate"], ref["fence"], ref["attempt_id"]),
        ).fetchone()
        if row is None:
            raise ValueError("Reserva SFTP vencida o sustituida")
        return row


def rehash_due(conn, route, owner):
    with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        rows = cur.execute(
            """
          SELECT * FROM control.sftp_observation WHERE current_generation AND source_id=%s
            AND status IN ('RAW_COMMITTED','DUPLICATE') AND rehash_due_at<=clock_timestamp()
            AND rehash_scope_until>=clock_timestamp() AND (lease_until IS NULL OR lease_until<=clock_timestamp())
          ORDER BY rehash_due_at,remote_path LIMIT %s FOR UPDATE SKIP LOCKED
        """,
            (SOURCE, route.rehash_files),
        ).fetchall()
        reserved = []
        remaining = route.rehash_bytes
        for row in rows:
            if row["size_bytes"] > remaining:
                break
            cur.execute(
                """
                UPDATE control.sftp_observation SET claim_owner=%s,lease_until=clock_timestamp()+interval '5 minutes'
                WHERE candidate_id=%s
            """,
                (owner, row["candidate_id"]),
            )
            reserved.append(str(row["candidate_id"]))
            remaining -= row["size_bytes"]
        return reserved
