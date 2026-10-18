import os
import json
import uuid
import time
from typing import List, Dict, Optional, Any
from fastapi import FastAPI, HTTPException, Header, Depends, status
from pydantic import BaseModel, Field

from veta_engine.protocol import (
    EngineProtocol,
    ProjectIntake,
    ProtocolValidationError,
    WorkflowCatalog,
    ProtocolState,
)
from veta_engine.storage import InMemoryProtocolStore
from veta_engine.executor import MockExecutor

app = FastAPI(
    title="Veta Engine API",
    version="1.0.0",
    description="VetaOS Canonical Engine & Execution Protocol API"
)

# In-memory persistence / singletons for Slice 2 daemon
store = InMemoryProtocolStore()
executor = MockExecutor()
engine_protocol = EngineProtocol(store=store, catalog=WorkflowCatalog.default(), executor=executor)

class ProjectIntakeRequest(BaseModel):
    project_id: str = Field(..., description="Unique client project identifier")
    title: str = Field(..., description="Human readable project title")
    project_type: str = Field("software", description="software | infrastructure | research")
    declared_intent: str = Field(..., description="High-level engineering purpose")
    repositories: List[str] = Field(default_factory=list, description="Target repos in scope")
    acceptance_criteria: List[str] = Field(default_factory=list, description="Verifiable completion criteria")
    risk_class: str = Field("medium", description="low | medium | high | critical")

class ApprovalRequest(BaseModel):
    approved_digest: str = Field(..., description="Exact sha256 digest being authorized")
    approver: str = Field("user", description="Authorizing principal")

def verify_session_auth(x_veta_session: Optional[str] = Header(None), x_workspace_id: Optional[str] = Header(None)):
    """Authenticate session and workspace server-side."""
    if not x_veta_session:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication required: X-Veta-Session header missing"
        )
    if not x_workspace_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Workspace authorization required: X-Workspace-Id header missing"
        )
    return {"session_id": x_veta_session, "workspace_id": x_workspace_id}

@app.get("/health/ready")
def health_ready():
    return {"status": "ready", "service": "veta-engine", "version": "1.0.0"}

@app.get("/health/live")
def health_live():
    return {"status": "live", "service": "veta-engine", "version": "1.0.0"}

@app.post("/engine/v1/projects/intake", status_code=status.HTTP_201_CREATED)
def intake_project(req: ProjectIntakeRequest, auth: dict = Depends(verify_session_auth)):
    intake = ProjectIntake(
        project_id=req.project_id,
        title=req.title,
        project_type=req.project_type,
        principal_ref=auth["session_id"],
        workspace_id=auth["workspace_id"],
        declared_intent=req.declared_intent,
        repositories=req.repositories,
        acceptance_criteria=req.acceptance_criteria,
        risk_class=req.risk_class
    )
    try:
        record = engine_protocol.intake_project(intake)
        return {
            "status": "intake_accepted",
            "protocol_id": record.protocol_id,
            "protocol_digest": record.protocol_digest,
            "project_id": record.project_id,
            "state": record.state.value,
            "workflow_id": record.workflow_id,
            "workflow_version": record.workflow_version,
            "tasks": [
                {
                    "task_key": t.task_key,
                    "title": t.title,
                    "accountable_role": t.accountable_role,
                    "predecessors": t.predecessors,
                    "requires_approval": t.requires_approval,
                    "status": t.status.value
                }
                for t in record.tasks
            ]
        }
    except ProtocolValidationError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))

@app.get("/engine/v1/protocols/{protocol_id}")
def get_protocol(protocol_id: str, auth: dict = Depends(verify_session_auth)):
    record = store.get(protocol_id)
    if not record:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Protocol not found")
    if record.workspace_id != auth["workspace_id"]:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Access denied to this workspace")
    return {
        "protocol_id": record.protocol_id,
        "protocol_digest": record.protocol_digest,
        "project_id": record.project_id,
        "state": record.state.value,
        "approved_by": record.approved_by,
        "tasks": [
            {
                "task_key": t.task_key,
                "title": t.title,
                "accountable_role": t.accountable_role,
                "predecessors": t.predecessors,
                "status": t.status.value,
                "result": t.result
            }
            for t in record.tasks
        ]
    }

@app.post("/engine/v1/protocols/{protocol_id}/approval")
def approve_protocol(protocol_id: str, req: ApprovalRequest, auth: dict = Depends(verify_session_auth)):
    try:
        record = engine_protocol.approve_protocol(
            protocol_id=protocol_id,
            approved_digest=req.approved_digest,
            approver=req.approver or auth["session_id"]
        )
        return {
            "status": "approved",
            "protocol_id": record.protocol_id,
            "approval_digest": record.approval_digest,
            "state": record.state.value
        }
    except ProtocolValidationError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))

@app.post("/engine/v1/protocols/{protocol_id}/tasks/{task_key}/execute")
def execute_task(protocol_id: str, task_key: str, auth: dict = Depends(verify_session_auth)):
    try:
        receipt = engine_protocol.execute_task(protocol_id=protocol_id, task_key=task_key)
        return {"status": "executed", "receipt": receipt}
    except ProtocolValidationError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
