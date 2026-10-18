import os
import time
import httpx
import pytest

@pytest.mark.skipif(
    os.getenv("RUNNING_IN_DOCKER_NETWORK") != "true",
    reason="Requires active multi-container docker bridge network environment"
)
def test_docker_bridge_end_to_end_routed_admission():
    engine_url = os.getenv("VETA_ENGINE_URL", "http://veta-engine:8000")
    router_url = os.getenv("VETA_ROUTER_URL", "http://veta-router:8001")

    # 1. Verify healthcheck probes across containers in bridge network
    with httpx.Client(timeout=10.0) as client:
        r_eng = client.get(f"{engine_url}/health/ready")
        assert r_eng.status_code == 200
        eng_data = r_eng.json()
        assert eng_data["status"] == "ready"
        assert eng_data["service"] == "veta-engine"

        r_rout = client.get(f"{router_url}/health/ready")
        assert r_rout.status_code == 200
        rout_data = r_rout.json()
        assert rout_data["status"] == "ready"
        assert rout_data["service"] == "veta-router"

        # 2. Verify router advice endpoint directly
        advise_req = {
            "project_id": "proj-bridge-e2e",
            "project_type": "software",
            "declared_intent": "Verify bridge network routing",
            "risk_class": "medium"
        }
        r_adv = client.post(f"{router_url}/router/v1/advise", json=advise_req)
        assert r_adv.status_code == 200
        adv_data = r_adv.json()
        assert adv_data["disposition"] == "admit"

        # 3. Verify routed engine admission exercising end-to-end routing advice into engine admission
        intake_req = {
            "project_id": f"proj-bridge-e2e-{int(time.time())}",
            "title": "Bridge E2E Project",
            "project_type": "software",
            "declared_intent": "Verify bridge network routing",
            "risk_class": "medium",
            "repositories": ["AayanShabbir/veta-engine"],
            "acceptance_criteria": ["Bridge connected", "Engine admitted"]
        }
        headers = {
            "X-Session-Token": "sess-docker-test",
            "X-Workspace-Id": "ws-bridge-veta"
        }
        r_intake = client.post(f"{engine_url}/engine/v1/projects/intake-routed", json=intake_req, headers=headers)
        if r_intake.status_code != 201:
            print("INTAKE ERROR:", r_intake.status_code, r_intake.text)
        assert r_intake.status_code == 201
        intake_res = r_intake.json()
        assert intake_res["status"] == "intake_accepted"
        assert intake_res["router_advice"]["disposition"] == "admit"
        assert intake_res["state"] == "awaiting_approval"
        assert len(intake_res["tasks"]) == 7

        # 4. Verify auth middleware rejection & direct task protocol binding rejection over bridge
        # 4a. Missing token rejected 401
        r_unauth = client.post(
            f"{engine_url}/engine/v1/tasks/submit",
            json={"task_key": "context_repo_inventory"},
            headers={"X-Workspace-Id": "ws-bridge-veta"}
        )
        assert r_unauth.status_code == 401

        # 4b. Workspace ACL rejection 403
        r_acl = client.post(
            f"{engine_url}/engine/v1/tasks/submit",
            json={"task_key": "context_repo_inventory"},
            headers={"X-Session-Token": "sess-docker-test", "X-Workspace-Id": "ws-unauthorized-zone"}
        )
        assert r_acl.status_code == 403

        # 4c. Direct task submission without approved protocol binding rejected 400
        r_nobind = client.post(
            f"{engine_url}/engine/v1/tasks/submit",
            json={"task_key": "context_repo_inventory"},
            headers=headers
        )
        assert r_nobind.status_code == 400
        assert "missing required protocol binding" in r_nobind.json()["detail"]

if __name__ == "__main__":
    test_docker_bridge_end_to_end_routed_admission()
    print("SUCCESS: Docker bridge end-to-end integration verified!")
