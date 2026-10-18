import pytest
from fastapi.testclient import TestClient
from veta_engine.api import app
from veta_engine.router_service import app as router_app

engine_client = TestClient(app)
router_client = TestClient(router_app)

def test_service_discovery_and_health_probes():
    # 1. Engine health probe checks service and discovered URLs
    r_eng = engine_client.get("/health/ready")
    assert r_eng.status_code == 200
    eng_data = r_eng.json()
    assert eng_data["status"] == "ready"
    assert eng_data["service"] == "veta-engine"
    assert "engine_url" in eng_data
    assert "router_url" in eng_data

    # 2. Router health probe checks service and discovered URLs
    r_rout = router_client.get("/health/ready")
    assert r_rout.status_code == 200
    rout_data = r_rout.json()
    assert rout_data["status"] == "ready"
    assert rout_data["service"] == "veta-router"
    assert "router_url" in rout_data
    assert "engine_url" in rout_data

def test_router_advice_denial_policy():
    # Critical risk without safety justification is denied
    deny_req = {
        "project_id": "proj-danger",
        "project_type": "software",
        "declared_intent": "Run untested high privilege code",
        "risk_class": "critical"
    }
    r = router_client.post("/router/v1/advise", json=deny_req)
    assert r.status_code == 200
    res = r.json()
    assert res["disposition"] == "deny"
    assert res["reason_code"] == "critical_risk_requires_safety_gate"

def test_end_to_end_routed_admission(monkeypatch):
    # Route advice via router client mock/integration
    headers = {
        "X-Veta-Session": "sess-aayan-lead",
        "X-Workspace-Id": "ws-vetaos-canonical"
    }
    payload = {
        "project_id": "proj-e2e-routed",
        "title": "Autonomous Bridge Integration",
        "project_type": "software",
        "declared_intent": "Implement bridge router networking",
        "repositories": ["AayanShabbir/veta-engine"],
        "acceptance_criteria": ["Healthchecks green", "Router advice admitted"],
        "risk_class": "medium"
    }

    # Direct routed admission test (mocking internal router_client call to router_app)
    def mock_get_route_advice(pl):
        resp = router_client.post("/router/v1/advise", json=pl)
        return resp.json()

    import veta_engine.api as api_mod
    monkeypatch.setattr(api_mod.router_client, "get_route_advice", mock_get_route_advice)

    r = engine_client.post("/engine/v1/projects/intake-routed", json=payload, headers=headers)
    assert r.status_code == 201
    data = r.json()
    assert data["status"] == "intake_accepted"
    assert data["router_advice"]["disposition"] == "admit"
    assert data["router_advice"]["reason_code"] == "policy_compliant_admission"
    assert data["state"] == "awaiting_approval"
    assert len(data["tasks"]) == 7

def test_end_to_end_routed_admission_denial(monkeypatch):
    headers = {
        "X-Veta-Session": "sess-aayan-lead",
        "X-Workspace-Id": "ws-vetaos-canonical"
    }
    critical_payload = {
        "project_id": "proj-critical-denied",
        "title": "Unsafe deployment",
        "project_type": "software",
        "declared_intent": "Unsafe direct db wipe",
        "risk_class": "critical"
    }

    def mock_get_route_advice(pl):
        resp = router_client.post("/router/v1/advise", json=pl)
        return resp.json()

    import veta_engine.api as api_mod
    monkeypatch.setattr(api_mod.router_client, "get_route_advice", mock_get_route_advice)

    r = engine_client.post("/engine/v1/projects/intake-routed", json=critical_payload, headers=headers)
    assert r.status_code == 403
    assert "Router denied admission" in r.json()["detail"]
