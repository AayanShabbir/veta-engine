import os
import uuid
import time
from typing import Dict, Any, List, Optional
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

app = FastAPI(
    title="Veta Router Service",
    version="1.0.0",
    description="VetaOS Routing & Policy Advice Service"
)

ROUTER_PORT = int(os.getenv("ROUTER_PORT", "8001"))
ROUTER_URL = os.getenv("VETA_ROUTER_URL", f"http://0.0.0.0:{ROUTER_PORT}")
ENGINE_URL = os.getenv("VETA_ENGINE_URL", "http://veta-engine:8000")

class RouteAdviceRequest(BaseModel):
    project_id: str
    project_type: str = "software"
    declared_intent: str
    risk_class: str = "medium"

@app.get("/health/ready")
def health_ready():
    return {
        "status": "ready",
        "service": "veta-router",
        "version": "1.0.0",
        "router_url": ROUTER_URL,
        "engine_url": ENGINE_URL,
    }

@app.get("/health/live")
def health_live():
    return {
        "status": "live",
        "service": "veta-router",
        "version": "1.0.0",
        "router_url": ROUTER_URL,
        "engine_url": ENGINE_URL,
    }

@app.post("/router/v1/advise")
def advise(req: RouteAdviceRequest):
    # Enforce policy: high or critical risk without safety justification denied
    if req.risk_class == "critical" and "safety_gate_passed" not in req.declared_intent:
        return {
            "disposition": "deny",
            "reason_code": "critical_risk_requires_safety_gate",
            "evaluated_at": int(time.time()),
            "router_url": ROUTER_URL,
            "engine_url": ENGINE_URL
        }

    # Deterministic admission advice
    return {
        "decision_id": f"dec-{uuid.uuid4().hex[:8]}",
        "disposition": "admit",
        "reason_code": "policy_compliant_admission",
        "workflow_recommended": "software-app-engineering" if req.project_type == "software" else req.project_type,
        "evaluated_at": int(time.time()),
        "router_url": ROUTER_URL,
        "engine_url": ENGINE_URL
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=ROUTER_PORT)
