import pandas as pd

from config import (
    AVAIL_SEC_LOW,
    DROP_RATE_HIGH,
    MIN_CALL_ATTEMPTS,
    PRB_UTIL_HIGH,
    RRC_CONN_HIGH,
    DOWN_INTERVAL_REQUIREMENT,
    SLEEPING_DAY2_RATIO,
    SLEEPING_MIN_COMPARABLE_HOURS,
    SLEEPING_TRAFFIC_GB,
)


def find_issues(kpi: pd.DataFrame, maintenance: pd.DataFrame):
    base_columns = [
        "ts",
        "cell_id",
        "site_id",
        "cluster",
        "vendor",
        "band_mhz",
    ]
    base = kpi[base_columns].copy()
    issue_frames = []

    def add_issue(name, mask):
        if mask.any():
            frame = base.loc[mask].copy()
            frame["issue"] = name
            issue_frames.append(frame)

    add_issue("Missing PRB utilisation", kpi["prb_util"].isna())
    add_issue(
        "High PRB utilisation",
        kpi["prb_util"].ge(PRB_UTIL_HIGH),
    )
    add_issue("Low availability", kpi["avail_sec"].lt(AVAIL_SEC_LOW))
    add_issue(
        "High drop-call rate",
        kpi["call_attempts"].ge(MIN_CALL_ATTEMPTS)
        & kpi["drop_rate"].ge(DROP_RATE_HIGH),
    )
    add_issue("High RRC connection count", kpi["rrc_conn"].ge(RRC_CONN_HIGH))
    add_issue(
        "Decommissioned cell reporting KPI",
        kpi["status"].eq("decommissioned"),
    )

    jobs = kpi[base_columns].merge(
        maintenance[
            ["ticket", "site_id", "activity", "start_utc", "end_utc"]
        ],
        on="site_id",
        how="inner",
    )
    active_jobs = jobs[
        (jobs["start_utc"] <= jobs["ts"]) & (jobs["end_utc"] >= jobs["ts"])
    ]
    if not active_jobs.empty:
        maintenance_issues = active_jobs[base_columns].copy()
        maintenance_issues["issue"] = (
            "Maintenance active: "
            + active_jobs["activity"].astype(str)
            + " ("
            + active_jobs["ticket"].astype(str)
            + ")"
        )
        issue_frames.append(maintenance_issues)

    if not issue_frames:
        return pd.DataFrame(columns=base_columns + ["issue"])
    return pd.concat(issue_frames, ignore_index=True)


def summarize_issues(issues: pd.DataFrame):
    if issues.empty:
        return pd.DataFrame(
            columns=["cell_id", "site_id", "issue_count", "issue_types"]
        )

    summary = (
        issues.groupby(["cell_id", "site_id"], as_index=False)
        .agg(
            issue_count=("issue", "count"),
            issue_types=("issue", lambda values: ", ".join(sorted(set(values)))),
        )
        .sort_values(["issue_count", "cell_id"], ascending=[False, True])
    )
    return summary


def _merge_intervals(intervals):
    if not intervals:
        return []
    merged = []
    current_start, current_end, current_cells = intervals[0]
    for start, end, cells in intervals[1:]:
        if start <= current_end:
            current_end = max(current_end, end)
            current_cells = current_cells.union(cells)
        else:
            merged.append((current_start, current_end, current_cells))
            current_start, current_end, current_cells = start, end, cells
    merged.append((current_start, current_end, current_cells))
    return merged


def detect_incidents(kpi: pd.DataFrame, maintenance: pd.DataFrame):
    down = kpi[kpi["avail_sec"].eq(0)].copy()
    down = down.sort_values(["cell_id", "ts"])
    cell_intervals = {}

    for cell_id, rows in down.groupby("cell_id", sort=False):
        rows = rows.sort_values("ts")
        timestamps = list(rows["ts"])
        if not timestamps:
            continue

        start = timestamps[0]
        previous = timestamps[0]
        down_count = 1
        for ts in timestamps[1:]:
            if ts - previous == pd.Timedelta(minutes=5):
                down_count += 1
            else:
                if down_count >= DOWN_INTERVAL_REQUIREMENT:
                    end = previous + pd.Timedelta(minutes=5)
                    site_id = rows.loc[rows["ts"].eq(previous), "site_id"].iloc[0]
                    cell_intervals.setdefault(site_id, []).append(
                        (start, end, {cell_id})
                    )
                start = ts
                down_count = 1
            previous = ts

        if down_count >= DOWN_INTERVAL_REQUIREMENT:
            end = previous + pd.Timedelta(minutes=5)
            site_id = rows.loc[rows["ts"].eq(previous), "site_id"].iloc[0]
            cell_intervals.setdefault(site_id, []).append(
                (start, end, {cell_id})
            )

    records = []
    incident_number = 1
    for site_id, intervals in cell_intervals.items():
        intervals.sort(key=lambda item: item[0])
        for start, end, affected_cells in _merge_intervals(intervals):
            matching = maintenance[
                (maintenance["site_id"] == site_id)
                & (maintenance["start_utc"] <= start)
                & (maintenance["end_utc"] >= end)
            ]
            if matching.empty:
                classification = "unplanned"
                tickets = ""
                activities = ""
            else:
                classification = "planned"
                tickets = "; ".join(sorted(set(matching["ticket"].astype(str))))
                activities = "; ".join(sorted(set(matching["activity"].astype(str))))

            records.append(
                {
                    "incident_id": f"INC-{incident_number:05d}",
                    "site_id": site_id,
                    "start_utc": start,
                    "end_utc": end,
                    "duration_minutes": int((end - start).total_seconds() / 60),
                    "affected_cells": "; ".join(sorted(affected_cells)),
                    "classification": classification,
                    "ticket": tickets,
                    "activity": activities,
                }
            )
            incident_number += 1

    columns = [
        "incident_id",
        "site_id",
        "start_utc",
        "end_utc",
        "duration_minutes",
        "affected_cells",
        "classification",
        "ticket",
        "activity",
    ]
    return pd.DataFrame(records, columns=columns)


def detect_sleeping_cells(kpi: pd.DataFrame, cells: pd.DataFrame):
    if kpi.empty:
        return pd.DataFrame(
            columns=[
                "cell_id",
                "site_id",
                "cluster",
                "vendor",
                "day1_mean_hourly_gb",
                "day2_mean_hourly_gb",
                "day2_to_day1_ratio",
                "comparable_hours",
                "evidence",
            ]
        )

    end_ts = kpi["ts"].max()
    day2_start = end_ts - pd.Timedelta(hours=24)
    recent = kpi[kpi["ts"] >= day2_start].copy()
    historical = kpi[kpi["ts"] < day2_start].copy()

    def hourly(frame):
        available = frame[frame["avail_sec"].gt(0)].copy()
        if available.empty:
            return pd.DataFrame()
        available["hour"] = available["ts"].dt.floor("h")
        return (
            available.groupby(["cell_id", "hour"], as_index=False)
            .agg(
                traffic_gb=("traffic_gb", "sum"),
                available_intervals=("avail_sec", "count"),
            )
        )

    day1 = hourly(historical)
    day2 = hourly(recent)
    if day1.empty or day2.empty:
        return pd.DataFrame(
            columns=[
                "cell_id",
                "site_id",
                "cluster",
                "vendor",
                "day1_mean_hourly_gb",
                "day2_mean_hourly_gb",
                "day2_to_day1_ratio",
                "comparable_hours",
                "evidence",
            ]
        )

    day1["matched_hour"] = day1["hour"] + pd.Timedelta(hours=24)
    matched = day2.merge(
        day1,
        left_on=["cell_id", "hour"],
        right_on=["cell_id", "matched_hour"],
        suffixes=("_day2", "_day1"),
    )

    active_cells = set(cells.loc[cells["status"].eq("active"), "cell_id"])
    records = []
    for cell_id, rows in matched.groupby("cell_id"):
        if cell_id not in active_cells or len(rows) < SLEEPING_MIN_COMPARABLE_HOURS:
            continue

        day1_mean = rows["traffic_gb_day1"].mean()
        day2_mean = rows["traffic_gb_day2"].mean()
        if day1_mean <= 0:
            continue

        ratio = day2_mean / day1_mean
        if (
            day2_mean <= SLEEPING_TRAFFIC_GB
            and ratio <= SLEEPING_DAY2_RATIO
        ):
            metadata = cells[cells["cell_id"].eq(cell_id)].iloc[0]
            records.append(
                {
                    "cell_id": cell_id,
                    "site_id": metadata["site_id"],
                    "cluster": metadata["cluster"],
                    "vendor": metadata["vendor"],
                    "day1_mean_hourly_gb": round(float(day1_mean), 6),
                    "day2_mean_hourly_gb": round(float(day2_mean), 6),
                    "day2_to_day1_ratio": round(float(ratio), 6),
                    "comparable_hours": len(rows),
                    "evidence": (
                        f"Day 2 available traffic averaged {day2_mean:.6f} GB/hour "
                        f"versus {day1_mean:.6f} GB/hour on Day 1 "
                        f"across {len(rows)} comparable hours."
                    ),
                }
            )

    columns = [
        "cell_id",
        "site_id",
        "cluster",
        "vendor",
        "day1_mean_hourly_gb",
        "day2_mean_hourly_gb",
        "day2_to_day1_ratio",
        "comparable_hours",
        "evidence",
    ]
    return pd.DataFrame(records, columns=columns).sort_values(
        ["day2_mean_hourly_gb", "day2_to_day1_ratio", "cell_id"],
        na_position="last",
    )


def run_detection(kpi, cells, maintenance, output_dir="outputs"):
    incidents = detect_incidents(kpi, maintenance)
    sleeping_cells = detect_sleeping_cells(kpi, cells)
    from pathlib import Path

    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)
    incidents.to_csv(output_path / "incidents.csv", index=False)
    sleeping_cells.to_csv(output_path / "sleeping_cells.csv", index=False)
    return incidents, sleeping_cells
