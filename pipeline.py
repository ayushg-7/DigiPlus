import sqlite3
import time
from multiprocessing import Pool
from pathlib import Path

import pandas as pd

from config import MAX_LATENESS_HOURS


def _process_chunk(args):
    chunk, cells, prb_scales = args
    chunk = chunk.copy()
    chunk["ts"] = pd.to_datetime(chunk["ts"], utc=True, errors="coerce")
    chunk = chunk[chunk["ts"].notna()]
    chunk = chunk.merge(
        cells[["cell_id", "vendor"]],
        on="cell_id",
        how="left",
        validate="many_to_one",
    )

    for vendor, scale in prb_scales.items():
        mask = chunk["vendor"].eq(vendor)
        chunk.loc[mask, "prb_util"] = chunk.loc[mask, "prb_util"] * scale

    chunk = (
        chunk.sort_values(["ts", "cell_id", "ingest_seq"])
        .drop_duplicates(["ts", "cell_id"], keep="last")
    )
    columns = [
        "ingest_seq",
        "ts",
        "cell_id",
        "dl_bytes_total",
        "prb_util",
        "rrc_conn",
        "drop_calls",
        "call_attempts",
        "avail_sec",
    ]
    return [
        (
            int(row.ingest_seq),
            row.ts.isoformat(),
            row.cell_id,
            int(row.dl_bytes_total),
            None if pd.isna(row.prb_util) else float(row.prb_util),
            int(row.rrc_conn),
            int(row.drop_calls),
            int(row.call_attempts),
            int(row.avail_sec),
        )
        for row in chunk[columns].itertuples(index=False)
    ]


class KpiStreamingPipeline:
    def __init__(
        self,
        data_dir="data",
        staging_db="outputs/pipeline.db",
        chunksize=50_000,
        worker_count=1,
    ):
        self.data_path = Path(data_dir)
        self.staging_db = Path(staging_db)
        self.chunksize = chunksize
        self.worker_count = worker_count

    def _inspect_prb_scales(self, cells):
        stats = {}
        usecols = ["ts", "cell_id", "prb_util"]
        for chunk in pd.read_csv(
            self.data_path / "kpi_5min.csv",
            usecols=usecols,
            chunksize=self.chunksize,
        ):
            merged = chunk[["cell_id", "prb_util"]].merge(
                cells[["cell_id", "vendor"]],
                on="cell_id",
                how="left",
            )
            for vendor, values in merged.groupby("vendor")["prb_util"]:
                valid = values.dropna()
                if valid.empty:
                    continue
                item = stats.setdefault(
                    vendor,
                    {"count": 0, "max": 0.0, "over_one": 0},
                )
                item["count"] += len(valid)
                item["max"] = max(item["max"], float(valid.max()))
                item["over_one"] += int(valid.gt(1.0).sum())

        scales = {}
        for vendor, item in stats.items():
            fraction_like = (
                item["count"] > 0
                and item["max"] <= 1.0
                and item["over_one"] == 0
            )
            scales[vendor] = 100.0 if fraction_like else 1.0
        return scales

    def _create_database(self):
        self.staging_db.parent.mkdir(parents=True, exist_ok=True)
        if self.staging_db.exists():
            self.staging_db.unlink()
        conn = sqlite3.connect(self.staging_db)
        conn.execute(
            """
            CREATE TABLE kpi_raw (
                ingest_seq INTEGER,
                ts TEXT,
                cell_id TEXT,
                dl_bytes_total INTEGER,
                prb_util REAL,
                rrc_conn INTEGER,
                drop_calls INTEGER,
                call_attempts INTEGER,
                avail_sec INTEGER,
                PRIMARY KEY (cell_id, ts)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE kpi_processed (
                ts TEXT,
                cell_id TEXT,
                dl_bytes_total INTEGER,
                prb_util REAL,
                rrc_conn INTEGER,
                drop_calls INTEGER,
                call_attempts INTEGER,
                avail_sec INTEGER,
                traffic_gb REAL,
                throughput_mbps REAL,
                drop_rate REAL,
                availability_pct REAL,
                PRIMARY KEY (cell_id, ts)
            )
            """
        )
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def run(self):
        start = time.perf_counter()
        cells = pd.read_csv(self.data_path / "cells.csv")
        prb_scales = self._inspect_prb_scales(cells)
        conn = self._create_database()
        upsert = """
            INSERT INTO kpi_raw (
                ingest_seq, ts, cell_id, dl_bytes_total, prb_util,
                rrc_conn, drop_calls, call_attempts, avail_sec
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(cell_id, ts) DO UPDATE SET
                ingest_seq=excluded.ingest_seq,
                dl_bytes_total=excluded.dl_bytes_total,
                prb_util=excluded.prb_util,
                rrc_conn=excluded.rrc_conn,
                drop_calls=excluded.drop_calls,
                call_attempts=excluded.call_attempts,
                avail_sec=excluded.avail_sec
            WHERE excluded.ingest_seq > kpi_raw.ingest_seq
        """

        csv_chunks = pd.read_csv(
            self.data_path / "kpi_5min.csv",
            chunksize=self.chunksize,
        )
        rows_seen = 0

        if self.worker_count > 1:
            pool = Pool(processes=min(4, self.worker_count))
            work = (
                (chunk, cells[["cell_id", "vendor"]], prb_scales)
                for chunk in csv_chunks
            )
            try:
                for rows in pool.imap(_process_chunk, work, chunksize=1):
                    rows_seen += len(rows)
                    conn.executemany(upsert, rows)
            finally:
                pool.close()
                pool.join()
        else:
            for chunk in csv_chunks:
                rows = _process_chunk(
                    (chunk, cells[["cell_id", "vendor"]], prb_scales)
                )
                rows_seen += len(rows)
                conn.executemany(upsert, rows)

        conn.commit()

        cursor = conn.execute(
            """
            SELECT ts, cell_id, dl_bytes_total, prb_util, rrc_conn,
                   drop_calls, call_attempts, avail_sec
            FROM kpi_raw
            ORDER BY cell_id, ts
            """
        )
        previous_cell = None
        previous_counter = None
        insert_processed = """
            INSERT OR REPLACE INTO kpi_processed (
                ts, cell_id, dl_bytes_total, prb_util, rrc_conn,
                drop_calls, call_attempts, avail_sec, traffic_gb,
                throughput_mbps, drop_rate, availability_pct
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        while True:
            batch = cursor.fetchmany(10_000)
            if not batch:
                break
            processed = []
            for (
                ts,
                cell_id,
                dl_bytes,
                prb_util,
                rrc_conn,
                drop_calls,
                call_attempts,
                avail_sec,
            ) in batch:
                if cell_id != previous_cell:
                    traffic_gb = 0.0
                else:
                    delta = dl_bytes - previous_counter
                    traffic_gb = (dl_bytes if delta < 0 else delta) / 1_000_000_000

                previous_cell = cell_id
                previous_counter = dl_bytes
                throughput_mbps = traffic_gb * 8 * 1000 / 300
                drop_rate = (
                    drop_calls / call_attempts if call_attempts > 0 else None
                )
                availability_pct = avail_sec / 300 * 100
                processed.append(
                    (
                        ts,
                        cell_id,
                        dl_bytes,
                        prb_util,
                        rrc_conn,
                        drop_calls,
                        call_attempts,
                        avail_sec,
                        traffic_gb,
                        throughput_mbps,
                        drop_rate,
                        availability_pct,
                    )
                )
            conn.executemany(insert_processed, processed)
        conn.commit()

        elapsed = time.perf_counter() - start
        rows_processed = conn.execute("SELECT COUNT(*) FROM kpi_processed").fetchone()[0]
        stats = {
            "rows_seen": rows_seen,
            "rows_processed": rows_processed,
            "worker_count": self.worker_count,
            "elapsed_seconds": elapsed,
            "rows_per_second": rows_processed / elapsed if elapsed else 0,
            "prb_scales": prb_scales,
        }
        conn.close()
        return stats

    def apply_late_file(self, late_file="kpi_late.csv"):
        start = time.perf_counter()
        late_path = self.data_path / late_file
        if not self.staging_db.exists():
            raise FileNotFoundError(
                f"Processed database not found: {self.staging_db}. "
                "Build the original pipeline before applying late rows."
            )

        conn = sqlite3.connect(self.staging_db)
        cells = pd.read_csv(self.data_path / "cells.csv")
        late = pd.read_csv(late_path)
        vendors = late.merge(
            cells[["cell_id", "vendor"]],
            on="cell_id",
            how="left",
            validate="many_to_one",
        )
        prb_scales = {}
        for vendor, values in vendors.groupby("vendor")["prb_util"]:
            valid = values.dropna()
            if not valid.empty:
                prb_scales[vendor] = 100.0 if valid.max() <= 1.0 else 1.0

        late_rows = _process_chunk(
            (late, cells[["cell_id", "vendor"]], prb_scales)
        )
        upsert = """
            INSERT INTO kpi_raw (
                ingest_seq, ts, cell_id, dl_bytes_total, prb_util,
                rrc_conn, drop_calls, call_attempts, avail_sec
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(cell_id, ts) DO UPDATE SET
                ingest_seq=excluded.ingest_seq,
                dl_bytes_total=excluded.dl_bytes_total,
                prb_util=excluded.prb_util,
                rrc_conn=excluded.rrc_conn,
                drop_calls=excluded.drop_calls,
                call_attempts=excluded.call_attempts,
                avail_sec=excluded.avail_sec
            WHERE excluded.ingest_seq > kpi_raw.ingest_seq
        """

        accepted = []
        new_intervals = 0
        changed_since = {}
        for row in late_rows:
            ingest_seq, ts, cell_id = row[:3]
            existing = conn.execute(
                "SELECT ingest_seq FROM kpi_raw WHERE cell_id = ? AND ts = ?",
                (cell_id, ts),
            ).fetchone()
            if existing is None:
                new_intervals += 1
                accepted.append(row)
                previous = changed_since.get(cell_id)
                changed_since[cell_id] = (
                    ts if previous is None else min(previous, ts)
                )
            elif ingest_seq > existing[0]:
                accepted.append(row)
                previous = changed_since.get(cell_id)
                changed_since[cell_id] = (
                    ts if previous is None else min(previous, ts)
                )

        conn.executemany(upsert, accepted)
        conn.commit()

        update_processed = """
            INSERT OR REPLACE INTO kpi_processed (
                ts, cell_id, dl_bytes_total, prb_util, rrc_conn,
                drop_calls, call_attempts, avail_sec, traffic_gb,
                throughput_mbps, drop_rate, availability_pct
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        recalculated_rows = 0
        for cell_id, earliest_ts in changed_since.items():
            previous = conn.execute(
                """
                SELECT dl_bytes_total
                FROM kpi_raw
                WHERE cell_id = ? AND ts < ?
                ORDER BY ts DESC
                LIMIT 1
                """,
                (cell_id, earliest_ts),
            ).fetchone()
            previous_counter = previous[0] if previous else None
            cursor = conn.execute(
                """
                SELECT ts, dl_bytes_total, prb_util, rrc_conn, drop_calls,
                       call_attempts, avail_sec
                FROM kpi_raw
                WHERE cell_id = ? AND ts >= ?
                ORDER BY ts
                """,
                (cell_id, earliest_ts),
            )

            while True:
                rows = cursor.fetchmany(2_000)
                if not rows:
                    break
                processed = []
                for ts, counter, prb, rrc, drops, attempts, availability in rows:
                    if previous_counter is None:
                        traffic_gb = 0.0
                    else:
                        delta = counter - previous_counter
                        traffic_gb = (
                            counter if delta < 0 else delta
                        ) / 1_000_000_000
                    previous_counter = counter
                    processed.append(
                        (
                            ts,
                            cell_id,
                            counter,
                            prb,
                            rrc,
                            drops,
                            attempts,
                            availability,
                            traffic_gb,
                            traffic_gb * 8 * 1000 / 300,
                            drops / attempts if attempts > 0 else None,
                            availability / 300 * 100,
                        )
                    )
                conn.executemany(update_processed, processed)
                recalculated_rows += len(processed)

        conn.commit()
        rows_processed = conn.execute(
            "SELECT COUNT(*) FROM kpi_processed"
        ).fetchone()[0]
        elapsed = time.perf_counter() - start
        conn.close()

        return {
            "late_rows": len(late_rows),
            "accepted_rows": len(accepted),
            "new_intervals": new_intervals,
            "affected_cells": len(changed_since),
            "recalculated_rows": recalculated_rows,
            "rows_processed": rows_processed,
            "elapsed_seconds": elapsed,
        }

    def existing_stats(self):
        conn = sqlite3.connect(self.staging_db)
        rows_processed = conn.execute(
            "SELECT COUNT(*) FROM kpi_processed"
        ).fetchone()[0]
        conn.close()
        return {
            "rows_seen": rows_processed,
            "rows_processed": rows_processed,
            "worker_count": self.worker_count,
            "elapsed_seconds": 0.0,
            "rows_per_second": 0.0,
            "prb_scales": {},
        }

    def read_recent(self, hours=24):
        conn = sqlite3.connect(self.staging_db)
        max_row = conn.execute("SELECT MAX(ts) FROM kpi_processed").fetchone()
        if not max_row or not max_row[0]:
            conn.close()
            return pd.DataFrame()

        end_ts = pd.Timestamp(max_row[0])
        start_ts = end_ts - pd.Timedelta(hours=hours)
        query = """
            SELECT *
            FROM kpi_processed
            WHERE ts >= ? AND ts <= ?
        """
        conn.close()

        staging_conn = sqlite3.connect(self.staging_db)
        staging_conn.row_factory = sqlite3.Row
        # Cells are not stored in SQLite. Read them separately and merge below.
        staging_conn.close()

        cells = pd.read_csv(self.data_path / "cells.csv")
        conn = sqlite3.connect(self.staging_db)
        frame = pd.read_sql_query(
            query,
            conn,
            params=(start_ts.isoformat(), end_ts.isoformat()),
        )
        conn.close()
        frame["ts"] = pd.to_datetime(frame["ts"], utc=True, errors="coerce")
        frame = frame.merge(
            cells[
                ["cell_id", "site_id", "cluster", "vendor", "band_mhz", "status",
                 "decommissioned_at"]
            ],
            on="cell_id",
            how="left",
            suffixes=("", "_cell"),
        )
        for column in [
            "site_id",
            "cluster",
            "vendor",
            "band_mhz",
            "status",
            "decommissioned_at",
        ]:
            cell_column = f"{column}_cell"
            if cell_column in frame.columns:
                frame[column] = frame.pop(cell_column)
        return frame


def load_inputs(data_dir="data", worker_count=1, recent_hours=24):
    data_path = Path(data_dir)
    pipeline = KpiStreamingPipeline(
        data_dir=data_dir,
        staging_db="outputs/pipeline.db",
        worker_count=worker_count,
    )
    if pipeline.staging_db.exists():
        stats = pipeline.existing_stats()
    else:
        stats = pipeline.run()
    late_path = data_path / "kpi_late.csv"
    if late_path.exists():
        late_stats = pipeline.apply_late_file()
        stats["late_rows_applied"] = late_stats["accepted_rows"]
        stats["rows_processed"] = late_stats["rows_processed"]
    kpi = pipeline.read_recent(recent_hours)
    cells = pd.read_csv(data_path / "cells.csv")
    maintenance = pd.read_csv(data_path / "maintenance.csv")
    cells["decommissioned_at"] = pd.to_datetime(
        cells["decommissioned_at"], utc=True, errors="coerce"
    )
    maintenance["start_ist"] = pd.to_datetime(
        maintenance["start_ist"], format="%Y-%m-%d %H:%M"
    ).dt.tz_localize("Asia/Kolkata")
    maintenance["end_ist"] = pd.to_datetime(
        maintenance["end_ist"], format="%Y-%m-%d %H:%M"
    ).dt.tz_localize("Asia/Kolkata")
    maintenance["start_utc"] = maintenance["start_ist"].dt.tz_convert("UTC")
    maintenance["end_utc"] = maintenance["end_ist"].dt.tz_convert("UTC")
    return kpi, cells, maintenance, stats


def filter_window(kpi: pd.DataFrame, hours: int, end_ts=None):
    if end_ts is None:
        end_ts = kpi["ts"].max()
    if pd.isna(end_ts):
        return kpi.copy()
    start_ts = end_ts - pd.Timedelta(hours=hours)
    return kpi[(kpi["ts"] >= start_ts) & (kpi["ts"] <= end_ts)].copy()
