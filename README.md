# Night Shift Handover

Night Shift Handover is a Streamlit dashboard for reviewing mobile-network KPI data,
identifying incidents and sleeping-cell suspects, and matching incidents with planned
maintenance. It uses supplied CSV files and does not contain synthetic KPI findings.

## Technologies

- Python
- Streamlit
- Pandas
- Plotly
- SQLite staging database
- Python multiprocessing

## Project structure

```text
Digiplus/
|-- app.py
|-- pipeline.py
|-- detection.py
|-- config.py
|-- requirements.txt
|-- README.md
|-- data/
|   |-- kpi_5min.csv
|   |-- kpi_late.csv
|   |-- cells.csv
|   `-- maintenance.csv
`-- outputs/
    |-- incidents.csv
    |-- sleeping_cells.csv
    `-- pipeline.db
```

The CSV files in `data/` and database/report files in `outputs/` are generated or supplied
inputs and are excluded from Git.

## Installation

From the project directory:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Place these supplied files before running:

- `data/kpi_5min.csv`
- `data/cells.csv`
- `data/maintenance.csv`
- `data/kpi_late.csv` (optional incremental late-data update)

## Run the pipeline

The dashboard processes the original feed only when its SQLite staging database does not
exist. If `kpi_late.csv` is present, it merges that small file into the existing staged
data and recalculates affected cells. For a direct test:

```powershell
python -c "from pipeline import load_inputs; print(load_inputs('data', worker_count=1, recent_hours=48)[3])"
```

For a direct 4-worker test:

```powershell
python -c "from pipeline import load_inputs; print(load_inputs('data', worker_count=4, recent_hours=48)[3])"
```

## Launch the dashboard

```powershell
python -m streamlit run app.py
```

Open the URL printed by Streamlit, normally `http://localhost:8501`.

Use `python -m streamlit` on Windows if the `streamlit` command is not recognized.

## Processing logic

`pipeline.py` reads `kpi_5min.csv` in chunks and stages cleaned rows in SQLite. It does
not load the complete source CSV into memory.

- Duplicate readings are identified by `cell_id` and `ts`; the highest `ingest_seq` is kept.
- Late-arriving readings are measured against the supplied maximum lateness setting.
- The first reading for a cell has no measurable traffic and is assigned 0 GB.
- Later traffic is `current counter - previous counter`, converted to GB using
  `1 GB = 1,000,000,000 bytes`.
- A decrease in the counter is treated as a restart and the current counter is used.
- PRB utilisation is inspected by vendor. CHARLIE stores fraction values in the observed
  `0.0` to `1.0` range, so those values are multiplied by 100. ALPHA and BRAVO values are
  already expressed as percentages and are not scaled.
- Missing PRB values are not included in PRB averages.

`detection.py` calculates incidents and sleeping-cell suspects.

- A reading is down only when `avail_sec == 0`; missing readings are not outages.
- An incident needs at least three consecutive 5-minute down intervals.
- Incidents overlapping on the same site are merged.
- An incident is planned only when it is fully inside at least one approved maintenance
  window for that site. All other incidents are unplanned.
- Sleeping cells are compared for at least 12 comparable hours: Day 2 traffic must be
  at or below 0.10 GB/hour and at or below 95% of the matching Day 1 hourly traffic.
- Decommissioned cells and cells with insufficient historical evidence are excluded.

Thresholds are configurable in `config.py`.

## Actual findings

Measured from the supplied dataset:

- Clean readings after original-feed and late-row resolution: **273,136**
- New intervals supplied late: **69**
- Existing readings replaced by a higher `ingest_seq`: **27**
- Total traffic across the 48-hour processed feed: **64,801.73 GB**
- Mean PRB utilisation after late-row resolution: **42.09%**
- Incidents detected with the updated 3-interval rule: **25**
- Planned incidents: **7**
- Unplanned incidents: **18**
- Sleeping-cell suspects: **1**

Updated assignment answers:

- **A6 — Total traffic after the change:** **64,801.73 GB**
- **A7 — Unplanned incidents after the change:** **18**
- Sleeping-cell suspects: **1**

Actual sleeping-cell suspect:

- **MH7117-2** at site **MH7117**
- Day 1 mean hourly traffic: **0.097108 GB/hour**
- Day 2 mean hourly traffic: **0.088070 GB/hour**
- Day 2/Day 1 ratio: **0.906929**
- Comparable evidence: **24 hours**

The 25 incidents contain both planned and unplanned results. These values include the
accepted late records and the updated 3-interval incident rule.

## Incorrect data dictionary entry

The supplied PRB data does not use one scale for every vendor. CHARLIE PRB values are stored
as fractions from `0.0` to `1.0`, rather than percentages. ALPHA and BRAVO are stored as
percentage values from `0` to about `100`. The vendor-independent PRB dictionary description
should therefore not be used without vendor-specific inspection and normalization.

## Benchmark results

Measured on this machine before the incremental late-data update, using
`load_inputs(..., recent_hours=48)`:

| Workers | Rows seen | Rows processed | Elapsed | Rows/second |
|---|---:|---:|---:|---:|
| 1 | 273,205 | 273,067 | 34.28 seconds | 7,965.13 |
| 4 | 273,205 | 273,067 | 39.72 seconds | 6,874.24 |

The benchmark used actual CSV input and actual staged rows. The 4-worker result did not
beat the 1-worker result in this run because SQLite staging, pandas chunk preparation,
and single-file merge work limit multiprocessing benefit.

## Intentionally excluded

- Authentication and login
- Synthetic demo data
- Writing one report on every chart interaction
- Real-time streaming or external database integration
- Unrequested predictive models or external APIs

## Testing

```powershell
python -m compileall -q app.py pipeline.py detection.py config.py
python -c "from pipeline import load_inputs; k,c,m,s=load_inputs('data',worker_count=1,recent_hours=48); print(s)"
python -c "from pipeline import load_inputs; from detection import run_detection; k,c,m,s=load_inputs('data',worker_count=1,recent_hours=48); i,z=run_detection(k,c,m); print(len(i),len(z))"
```

## Git submission

Initialize and commit:

```powershell
git init
git add .
git status
git commit -m "Complete Night Shift Handover dashboard"
git branch -M main
git remote add origin <YOUR_GITHUB_REPOSITORY_URL>
git push -u origin main
```

## Assignment receipt

```text
DGP1.eyJ2IjoxLCJyIjoiMjMyMDYzIiwibiI6IkF5dXNoIFByYWJoYWthciBHdXJhdiIsInMiOjE3OTcyMjc0MDM5MzIsImEiOnsiYTEiOiIyNzMwNjciLCJhMiI6IjY0Nzk3LjY1IiwiYTMiOiIyMiIsImE0IjoiNDIuMDgiLCJhNSI6Ik1INzExNy0yIiwiYTYiOiI2NCw4MDEuNzMgR0IiLCJhNyI6IjE4In0sInQiOnsiYTEiOlszMzA4NDkxLDMzMDg0OTFdLCJhMiI6WzQzMDk1NjksNDMwOTU2OV0sImEzIjpbNDMyNTUxNCw0MzI1NjY5XSwiYTQiOls0MzI4NzExLDQzMzAxNDldLCJhNSI6WzUxMTQ2OTUsNTExNDY5NV0sImE2IjpbNzY3MDE0Myw3NjcwMTQzXSwiYTciOls3NjczMjU4LDc2NzM0NjFdfSwiY3IiOjU2NDc5NTgsImciOjgwMjM0NjB9.ullepg
```
