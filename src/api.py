"""Phase 7: a small REST API on top of the run history.

Start it:   uvicorn src.api:app --port 8000
Docs:       http://localhost:8000/docs   (Swagger UI, generated from this file)
"""

from fastapi import FastAPI, HTTPException

from src import db
from src.pipeline import MONTHS, run_month

app = FastAPI(
    title="NYC Taxi Data Quality Service",
    description="Runs, profiles, alerts and schema history for the NYC Green Taxi pipeline.",
    version="1.0.0",
)

SEVERITIES = ["info", "warning", "critical"]


# Small welcome message so the root URL is not empty
@app.get("/")
def home():
    return {"message": "Data Quality Service is running. See /docs for all endpoints."}


# List the most recent pipeline runs
@app.get("/runs")
def get_runs(limit: int = 50):
    if limit < 1 or limit > 500:
        raise HTTPException(status_code=400, detail="limit must be between 1 and 500")
    return db.list_runs(limit)


# Full profile of one run: run totals, one entry per column, and the rule results
@app.get("/runs/{run_id}/profile")
def get_run_profile(run_id: str):
    run = db.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
    return {
        "run": run,
        "columns": db.get_column_profiles(run_id),
        "rules": db.get_rule_results(run_id),
    }


# All alerts, optionally filtered by severity (?severity=critical)
@app.get("/alerts")
def get_alerts(severity: str = None):
    if severity is not None and severity not in SEVERITIES:
        raise HTTPException(status_code=400, detail=f"severity must be one of {SEVERITIES}")
    return db.list_alerts(severity)


# For each month (latest run): its columns with types, and the schema changes found
@app.get("/schema-history")
def get_schema_history():
    history = []
    for run in db.get_latest_runs():
        columns = db.get_column_profiles(run["run_id"])
        history.append({
            "year": run["year"],
            "month": run["month"],
            "run_id": run["run_id"],
            "column_count": len(columns),
            "columns": {c["column_name"]: c["data_type"] for c in columns},
            "changes": db.get_alerts_for_run(run["run_id"], "schema_drift"),
        })
    return history


# Run the whole pipeline for one month (ingest -> profile -> detect -> Athena check).
# Only the 8 project months are allowed, so the API cannot start unexpected AWS work.
@app.post("/ingest/{year}/{month}")
def ingest_month(year: int, month: int):
    if (year, month) not in MONTHS:
        allowed = [f"{y}-{m:02d}" for y, m in MONTHS]
        raise HTTPException(status_code=400, detail=f"Month not allowed. Allowed: {allowed}")
    try:
        run_id = run_month(year, month)
    except Exception as error:
        raise HTTPException(status_code=500, detail=f"Pipeline failed: {error}")
    return {"run_id": run_id, "status": db.get_run(run_id)["status"],
            "alerts": [a for a in db.list_alerts() if a["run_id"] == run_id]}
