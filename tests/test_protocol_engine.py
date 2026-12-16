import pytest
import os
import json
import hashlib
from veta_engine.protocol import (
    EngineProtocol,
    WorkflowCatalog,
    ProjectIntake,
    ProtocolValidationError,
    ProtocolState,
)
from veta_engine.storage import InMemoryProtocolStore
from veta_engine.executor import MockExecutor

def test_workflow_catalog_selection():
    catalog = WorkflowCatalog.default()
    
    # Software request
    wf = catalog.select(project_type="software", risk_class="low", declared_intent="Build a web app service")
    assert wf.workflow_id == "software-app-engineering"
    assert wf.version == "1.0.0"
    
    # Infra request
    wf_infra = catalog.select(project_type="infrastructure", risk_class="high", declared_intent="Migrate database cluster")
    assert wf_infra.workflow_id == "infrastructure-operations"
    assert wf_infra.version == "1.0.0"
    
    # Research request
    wf_res = catalog.select(project_type="research", risk_class="low", declared_intent="Literature review on neural connectomes")
    assert wf_res.workflow_id == "research-nonsoftware"
    assert wf_res.version == "1.0.0"

def test_invalid_workflow_selection_fails_closed():
    catalog = WorkflowCatalog.default()
    with pytest.raises(ProtocolValidationError) as exc:
        catalog.select(project_type="unknown-crypto", risk_class="critical", declared_intent="Run arbitrary script")
    assert "No supported workflow found" in str(exc.value)

def test_protocol_intake_validation(backend):
    store = backend.make_store()
    engine = EngineProtocol(store=store)
    
    # Missing required principal/workspace
    bad_intake = ProjectIntake(
        project_id="proj-123",
        title="Sample Project",
        project_type="software",
        principal_ref="", # missing
        workspace_id="", # missing
        declared_intent="Implement feature",
        repositories=["AayanShabbir/veta-engine"],
        acceptance_criteria=["Tests pass"]
    )
    with pytest.raises(ProtocolValidationError) as exc:
        engine.intake_project(bad_intake)
    assert "principal_ref and workspace_id are required" in str(exc.value)

def test_idempotent_project_intake_and_dag_materialization(backend):
    store = backend.make_store()
    engine = EngineProtocol(store=store)
    
    intake = ProjectIntake(
        project_id="proj-001",
        title="Veta Engine Slice 1",
        project_type="software",
        principal_ref="aayan",
        workspace_id="2224021751154531455",
        declared_intent="Build slice 1 protocol engine",
        repositories=["AayanShabbir/veta-engine"],
        acceptance_criteria=["Deterministic workflow selected", "DAG materialized", "Fake executor invoked only on approved task"]
    )
    
    # 1. Intake creates protocol record & DAG
    record = engine.intake_project(intake)
    assert record.state == ProtocolState.AWAITING_APPROVAL
    assert record.workflow_id == "software-app-engineering"
    assert len(record.tasks) > 0
    
    # Task DAG structure check
    task_keys = [t.task_key for t in record.tasks]
    assert "context_repo_inventory" in task_keys
    assert "architecture_spec_plan" in task_keys
    assert "plan_scope_gate" in task_keys
    assert "implementation" in task_keys
    assert "tests_verification" in task_keys
    assert "independent_review" in task_keys
    assert "verified_completion" in task_keys
    
    # 2. Idempotency: submitting same intake returns identical digest and record
    record2 = engine.intake_project(intake)
    assert record2.protocol_digest == record.protocol_digest
    assert len(record2.tasks) == len(record.tasks)

def test_execution_gate_requires_exact_approval(backend):
    store = backend.make_store()
    executor = MockExecutor()
    engine = EngineProtocol(store=store, executor=executor)
    
    intake = ProjectIntake(
        project_id="proj-002",
        title="Gated Project",
        project_type="software",
        principal_ref="aayan",
        workspace_id="2224021751154531455",
        declared_intent="Build gated feature",
        repositories=["AayanShabbir/veta-engine"],
        acceptance_criteria=["Passes review"]
    )
    record = engine.intake_project(intake)
    
    # First task in DAG
    first_task = record.tasks[0]
    
    # Attempt execution before approval MUST fail closed
    with pytest.raises(ProtocolValidationError) as exc:
        engine.execute_task(record.protocol_id, first_task.task_key)
    assert "Protocol is awaiting human approval" in str(exc.value)
    assert len(executor.executed_runs) == 0
    
    # Approve with wrong digest MUST fail
    with pytest.raises(ProtocolValidationError) as exc:
        engine.approve_protocol(record.protocol_id, approved_digest="mismatched-digest", approver="aayan")
    assert "Digest mismatch during approval" in str(exc.value)
    
    # Approve with exact digest
    approved_record = engine.approve_protocol(record.protocol_id, approved_digest=record.protocol_digest, approver="aayan")
    assert approved_record.state == ProtocolState.APPROVED
    
    # Now execute first task (it has no predecessors)
    receipt = engine.execute_task(record.protocol_id, first_task.task_key)
    assert receipt["status"] == "succeeded"
    assert len(executor.executed_runs) == 1
    assert executor.executed_runs[0]["task_key"] == first_task.task_key

def test_execution_rejects_tasks_with_unmet_dependencies(backend):
    store = backend.make_store()
    executor = MockExecutor()
    engine = EngineProtocol(store=store, executor=executor)
    
    intake = ProjectIntake(
        project_id="proj-003",
        title="Dependency Project",
        project_type="software",
        principal_ref="aayan",
        workspace_id="2224021751154531455",
        declared_intent="Test dependencies",
        repositories=["AayanShabbir/veta-engine"],
        acceptance_criteria=["Deps respected"]
    )
    record = engine.intake_project(intake)
    engine.approve_protocol(record.protocol_id, approved_digest=record.protocol_digest, approver="aayan")
    
    # Attempting to execute 'implementation' before 'plan_scope_gate' MUST fail closed
    with pytest.raises(ProtocolValidationError) as exc:
        engine.execute_task(record.protocol_id, "implementation")
    assert "Unmet dependencies" in str(exc.value)
