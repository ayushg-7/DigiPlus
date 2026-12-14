from pathlib import Path

import plotly.express as px
import pandas as pd
import streamlit as st

from detection import run_detection
from pipeline import load_inputs


st.set_page_config(
    page_title="Night Shift Handover",
    page_icon=":antenna_bars:",
    layout="wide",
)

st.markdown(
    """
    <style>
        .block-container {padding-top: 1.25rem; padding-bottom: 2rem; max-width: 1500px;}
    [data-testid="stMetric"] {
            background: #f8fafc !important;
            border: 1px solid #dbe3ee;
            border-radius: 12px;
            padding: 16px 18px;
            min-height: 100px;
            box-shadow: 0 2px 8px rgba(15, 23, 42, 0.08);
        }
        [data-testid="stMetricLabel"],
        [data-testid="stMetricLabel"] *,
        [data-testid="stMetricValue"],
        [data-testid="stMetricValue"] *,
        [data-testid="stMetricDelta"],
        [data-testid="stMetricDelta"] * {
            color: #0f172a !important;
            opacity: 1 !important;
        }
        [data-testid="stMetricLabel"] {
            font-size: 0.9rem;
            font-weight: 600;
        }
        [data-testid="stMetricValue"] {
            font-size: clamp(1.35rem, 2.2vw, 2rem);
            line-height: 1.2;
            overflow-wrap: anywhere;
        }
        h1 {letter-spacing: -0.035em;}
        @media (max-width: 760px) {
            .block-container {padding-left: 1rem; padding-right: 1rem;}
    }
    </style>
    """,
    unsafe_allow_html=True,
)

st.title("Night Shift Handover")
st.caption("Network operations summary for the night-shift review")


@st.cache_data(show_spinner="Loading and processing the KPI feed...")
def load_dashboard(worker_count, source_fingerprint):
    return load_inputs("data", worker_count=worker_count, recent_hours=48)


@st.cache_data(show_spinner="Detecting incidents and sleeping cells...")
def detect_dashboard(kpi_feed, cell_feed, maintenance_feed):
    return run_detection(kpi_feed, cell_feed, maintenance_feed)


try:
    with st.sidebar:
        st.header("Dashboard controls")
        worker_count = st.selectbox("Processing workers", [1, 4], index=0)

    source_files = [
        Path("data/kpi_5min.csv"),
        Path("data/kpi_late.csv"),
        Path("data/cells.csv"),
        Path("data/maintenance.csv"),
        Path("outputs/pipeline.db"),
    ]
    source_fingerprint = tuple(
        (str(path), path.stat().st_mtime_ns if path.exists() else None)
        for path in source_files
    )
    kpi, cells, maintenance, stats = load_dashboard(
        worker_count,
        source_fingerprint,
    )
    incidents, sleeping_cells = detect_dashboard(kpi, cells, maintenance)
except FileNotFoundError:
    st.error("Required CSV files are missing. Place all files in the data/ folder.")
    st.stop()
except Exception as exc:
    st.error(f"Unable to prepare dashboard data: {exc}")
    st.stop()

if kpi.empty:
    st.warning("No processed KPI readings are available.")
    st.stop()

kpi["ts"] = pd.to_datetime(kpi["ts"], utc=True, errors="coerce")

with st.sidebar:
    st.subheader("Filters")
    available_dates = sorted(kpi["ts"].dt.date.dropna().unique())
    date_selection = st.selectbox(
        "Date",
        available_dates,
        index=len(available_dates) - 1,
        format_func=lambda value: value.strftime("%Y-%m-%d"),
    )

    site_ids = ["All"] + sorted(kpi["site_id"].dropna().astype(str).unique())
    selected_site = st.selectbox("Site", site_ids)

    incident_statuses = ["All", "planned", "unplanned"]
    selected_status = st.selectbox("Incident status", incident_statuses)

    st.divider()
    st.caption(
        f"{stats['rows_processed']:,} staged readings | "
        f"{stats['rows_per_second']:.0f} rows/sec"
    )

date_kpi = kpi[kpi["ts"].dt.date == date_selection].copy()
if selected_site != "All":
    date_kpi = date_kpi[date_kpi["site_id"].astype(str) == selected_site]

filtered_incidents = incidents.copy()
if not filtered_incidents.empty:
    filtered_incidents["start_utc"] = pd.to_datetime(
        filtered_incidents["start_utc"], utc=True, errors="coerce"
    )
    filtered_incidents = filtered_incidents[
        filtered_incidents["start_utc"].dt.date == date_selection
    ]
    if selected_site != "All":
        filtered_incidents = filtered_incidents[
            filtered_incidents["site_id"].astype(str) == selected_site
        ]
    if selected_status != "All":
        filtered_incidents = filtered_incidents[
            filtered_incidents["classification"].str.lower()
            == selected_status
        ]

filtered_sleeping = sleeping_cells.copy()
if not filtered_sleeping.empty and selected_site != "All":
    filtered_sleeping = filtered_sleeping[
        filtered_sleeping["site_id"].astype(str) == selected_site
    ]

total_traffic = date_kpi["traffic_gb"].sum()
total_incidents = len(filtered_incidents)
planned_incidents = (
    len(filtered_incidents[filtered_incidents["classification"] == "planned"])
    if not filtered_incidents.empty
    else 0
)
unplanned_incidents = (
    len(filtered_incidents[filtered_incidents["classification"] == "unplanned"])
    if not filtered_incidents.empty
    else 0
)

traffic_card, incidents_card, sleeping_card = st.columns(3)
traffic_card.metric("Total traffic (GB)", f"{total_traffic:,.2f}")
incidents_card.metric("Total incidents", f"{total_incidents:,}")
sleeping_card.metric("Sleeping-cell suspects", f"{len(filtered_sleeping):,}")

planned_card, unplanned_card = st.columns(2)
planned_card.metric("Planned incidents", f"{planned_incidents:,}")
unplanned_card.metric("Unplanned incidents", f"{unplanned_incidents:,}")

st.caption(
    f"Showing {date_selection:%Y-%m-%d} UTC · "
    f"Site: {selected_site} · Incident status: {selected_status.title()}"
)

st.divider()

left, right = st.columns([1.35, 1])

with left:
    st.subheader("Incidents")
    if filtered_incidents.empty:
        st.info("No incidents match the selected filters.")
    else:
        incident_table = filtered_incidents.rename(
            columns={
                "incident_id": "Incident ID",
                "site_id": "Site ID",
                "affected_cells": "Cell IDs",
                "start_utc": "Start time",
                "end_utc": "End time",
                "duration_minutes": "Duration (minutes)",
                "classification": "Status",
                "ticket": "Maintenance ticket",
                "activity": "Maintenance activity",
            }
        )
        columns = [
            "Incident ID",
            "Site ID",
            "Cell IDs",
            "Start time",
            "End time",
            "Duration (minutes)",
            "Status",
            "Maintenance ticket",
            "Maintenance activity",
        ]
        st.dataframe(
            incident_table[columns],
            use_container_width=True,
            hide_index=True,
        )

with right:
    st.subheader("Sleeping-cell suspects")
    if filtered_sleeping.empty:
        st.info("No sleeping-cell suspects match the selected site.")
    else:
        sleeping_table = filtered_sleeping.rename(
            columns={
                "cell_id": "Cell ID",
                "site_id": "Site ID",
                "day1_mean_hourly_gb": "Expected (GB/hour)",
                "day2_mean_hourly_gb": "Actual (GB/hour)",
                "comparable_hours": "Comparable hours",
                "evidence": "Evidence",
            }
        )
        columns = [
            "Cell ID",
            "Site ID",
            "Expected (GB/hour)",
            "Actual (GB/hour)",
            "Comparable hours",
            "Evidence",
        ]
        st.dataframe(
            sleeping_table[columns],
            use_container_width=True,
            hide_index=True,
        )

st.divider()
chart_left, chart_right = st.columns([1, 1])

with chart_left:
    st.subheader("Traffic trend")
    if date_kpi.empty:
        st.info("No traffic readings for this date and site.")
    else:
        trend = (
            date_kpi.assign(
                timestamp=date_kpi["ts"].dt.floor("h")
            )
            .groupby("timestamp", as_index=False)
            .agg(traffic_gb=("traffic_gb", "sum"))
        )
        fig = px.area(
            trend,
            x="timestamp",
            y="traffic_gb",
            labels={"timestamp": "Time (UTC)", "traffic_gb": "Traffic (GB)"},
            title="Hourly network traffic",
        )
        fig.update_layout(margin=dict(l=20, r=20, t=50, b=20))
        st.plotly_chart(fig, use_container_width=True)

with chart_right:
    st.subheader("Cell activity heatmap")
    if date_kpi.empty:
        st.info("No activity readings for this date and site.")
    else:
        heatmap = date_kpi.copy()
        heatmap["hour"] = heatmap["ts"].dt.floor("h")
        activity = (
            heatmap.groupby(["cell_id", "hour"], as_index=False)
            .agg(activity=("avail_sec", "mean"))
        )
        top_cells = (
            activity.groupby("cell_id")["activity"].mean()
            .sort_values()
            .head(30)
            .index
        )
        activity = activity[activity["cell_id"].isin(top_cells)]
        pivot = activity.pivot(index="cell_id", columns="hour", values="activity")
        pivot = pivot.sort_index()

        fig = px.imshow(
            pivot,
            aspect="auto",
            color_continuous_scale=[
                [0, "#ef4444"],
                [0.5, "#f59e0b"],
                [1, "#22c55e"],
            ],
            labels={"x": "Time (UTC)", "y": "Cell", "color": "Avail. sec"},
            title="Lowest-average availability cells",
        )
        fig.update_layout(margin=dict(l=20, r=20, t=50, b=20))
        st.plotly_chart(fig, use_container_width=True)
