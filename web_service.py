import json
import os
import socket
from fastapi import FastAPI, HTTPException
from config import DEFAULT_CONFIG, SOUTH_PUNJAB_DISTRICTS
from hybrid_pipeline import run_hybrid_pipeline

app = FastAPI(title="South Punjab Crop Monitoring Results API", version="1.0.0")
INSTANCE_ID = os.getenv("INSTANCE_ID", socket.gethostname())


def _load_results():
    path = os.path.join(DEFAULT_CONFIG.output_dir, "latest_results.json")
    if not os.path.exists(path):
        run_hybrid_pipeline(node_workers=2, clear_checkpoints=True)
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


@app.get("/health")
def health():
    return {"status": "ok", "replica": INSTANCE_ID}


@app.get("/districts")
def list_districts():
    data = _load_results()
    return {
        "replica": INSTANCE_ID,
        "mode": data.get("mode"),
        "elapsed_sec": data.get("elapsed_sec"),
        "districts": data.get("district_summaries", {}),
    }


@app.get("/districts/{district_name}")
def district_detail(district_name: str):
    data = _load_results()
    summaries = data.get("district_summaries", {})
    matched = next((d for d in SOUTH_PUNJAB_DISTRICTS if d.lower() == district_name.lower()), None)
    if not matched or matched not in summaries:
        raise HTTPException(status_code=404, detail="District not found")
    alerts = [a for a in data.get("alerts", []) if a["district"] == matched]
    return {
        "replica": INSTANCE_ID,
        "summary": summaries[matched],
        "alerts": alerts,
    }


@app.get("/alerts")
def get_alerts(severity: str | None = None):
    data = _load_results()
    alerts = data.get("alerts", [])
    if severity:
        alerts = [a for a in alerts if a["severity"].upper() == severity.upper()]
    return {"replica": INSTANCE_ID, "count": len(alerts), "alerts": alerts}


@app.post("/pipeline/run")
def trigger_pipeline(workers: int = 2):
    res = run_hybrid_pipeline(node_workers=workers, clear_checkpoints=True)
    return {
        "replica": INSTANCE_ID,
        "status": "completed",
        "elapsed_sec": res["elapsed_sec"] if res else None,
        "total_alerts": len(res["alerts"]) if res else 0,
    }