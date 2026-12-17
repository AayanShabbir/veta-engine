import os
import json
import logging
import re
import uuid
import time
from typing import List, Dict, Optional, Any
from fastapi import FastAPI, HTTPException, Header, Depends, Query, status
from pydantic import BaseModel, Field

from veta_engine.protocol import (
    EngineProtocol,
    ProjectIntake,
    ProtocolValidationError,
    PreExecutionValidationError,
    WorkflowCatalog,
    ProtocolState,
    command_content_sha256,
)
from veta_engine.storage import SQLiteProtocolStore
from veta_engine.executor import MockExecutor
from veta_engine.router_client import VetaRouterClient
from veta_engine.auth import VetaSessionService, SessionIdentity
from veta_engine.ledger import SQLiteCommandLedger, LedgerConflict, MAX_LIST_LIMIT, content_approval_key

app = FastAPI(
    title="Veta Engine API",
    version="1.0.0",
    description="VetaOS Canonical Engine & Execution Protocol API"
)

# Service URLs
ENGINE_URL = os.getenv("VETA_ENGINE_URL", "http://0.0.0.0:8000")
ROUTER_URL = os.getenv("VETA_ROUTER_URL", "http://veta-router:8001")
router_client = VetaRouterClient(router_url=ROUTER_URL)
session_service = VetaSessionService()


def _same_db_file(first: str, second: str) -> bool:
    try:
        return os.path.samefile(first, second)
    except OSError:
        return os.path.normcase(os.path.realpath(first)) == os.path.normcase(
            os.path.realpath(second)
        )


logger = logging.getLogger("veta_engine")
# uvicorn's default logging config prints "uvicorn.error" at INFO with no extra setup.
uvicorn_logger = logging.getLogger("uvicorn.error")

dsn = os.getenv("VETA_ENGINE_DSN", "").strip()
if dsn:
    # Postgres backend: protocol store and command ledger both live in schema engine.
    from veta_engine.pg import PgCommandLedger, PgProtocolStore

    store = PgProtocolStore(dsn)
    command_ledger = PgCommandLedger(dsn)
    rehydrated = command_ledger.rehydrate()
    rehydrate_args = (
        "REHYDRATE pending=%d unknown=%d terminal=%d",
        rehydrated["pending"],
        rehydrated["unknown"],
        rehydrated["terminal"],
    )
    logger.info(*rehydrate_args)
    uvicorn_logger.info(*rehydrate_args)
else:
    # Persistent SQLite protocol store (uses VETA_ENGINE_DB or memory)
    db_path = os.getenv("VETA_ENGINE_DB", ":memory:")
    ledger_db_path = os.getenv("VETA_ENGINE_LEDGER_DB", ":memory:")

    store = SQLiteProtocolStore(db_path=db_path)
    # Compare after the store opens the main DB so inode identity (symlinks, hardlinks,
    # case variants) is visible; the ledger path is not opened yet.
    if (
        db_path != ":memory:"
        and ledger_db_path != ":memory:"
        and _same_db_file(db_path, ledger_db_path)
    ):
        raise RuntimeError(
            "Invalid configuration: VETA_ENGINE_DB and VETA_ENGINE_LEDGER_DB resolve to the same file "
            f"({os.path.realpath(db_path)!r}); use distinct file paths or leave both at ':memory:'"
        )
    command_ledger = SQLiteCommandLedger(db_path=ledger_db_path)
    rehydrated = command_ledger.rehydrate()
    rehydrate_args = (
        "REHYDRATE pending=%d unknown=%d terminal=%d",
        rehydrated["pending"],
        rehydrated["unknown"],
        rehydrated["terminal"],
    )
    logger.info(*rehydrate_args)
    uvicorn_logger.info(*rehydrate_args)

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

def verify_session_auth(
    x_session_token: Optional[str] = Header(None, alias="X-Session-Token"),
    x_veta_session: Optional[str] = Header(None, alias="X-Veta-Session"),
    authorization: Optional[str] = Header(None, alias="Authorization"),
    x_workspace_id: Optional[str] = Header(None, alias="X-Workspace-Id")
):
    """
    Authenticate session and enforce server-side workspace access control list.
    Supports X-Session-Token, Authorization: Bearer <token>, and legacy X-Veta-Session.
    """
    token = None
    if x_session_token:
        token = x_session_token.strip()
    elif authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()
    elif x_veta_session:
        token = x_veta_session.strip()

    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication required: X-Session-Token, Authorization Bearer, or X-Veta-Session missing"
        )

    if not x_workspace_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Workspace authorization required: X-Workspace-Id header missing"
        )

    workspace_id = x_workspace_id.strip()

    # Validate against Veta Session Service
    identity = session_service.verify_token(token)
    if not identity:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid session token: identity not recognized"
        )

    if identity.is_expired():
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Session token expired"
        )

    if not identity.is_active:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Session is deactivated"
        )

    # Server-side Workspace ACL check
    if not identity.can_access_workspace(workspace_id):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Access denied: principal '{identity.principal_id}' is not authorized for workspace '{workspace_id}'"
        )

    return {
        "session_id": identity.session_id,
        "principal_id": identity.principal_id,
        "role": identity.role,
        "workspace_id": workspace_id,
        "identity": identity
    }

@app.get("/health/ready")
def health_ready():
    return {
        "status": "ready",
        "service": "veta-engine",
        "version": "1.0.0",
        "engine_url": ENGINE_URL,
        "router_url": ROUTER_URL,
    }

@app.get("/health/live")
def health_live():
    return {
        "status": "live",
        "service": "veta-engine",
        "version": "1.0.0",
        "engine_url": ENGINE_URL,
        "router_url": ROUTER_URL,
    }

@app.post("/engine/v1/projects/intake-routed", status_code=status.HTTP_201_CREATED)
def intake_project_routed(req: ProjectIntakeRequest, auth: dict = Depends(verify_session_auth)):
    """Intake project after consulting VetaRouter advice endpoint."""
    router_advice = None
    try:
        router_advice = router_client.get_route_advice({
            "project_id": req.project_id,
            "project_type": req.project_type,
            "declared_intent": req.declared_intent,
            "risk_class": req.risk_class
        })
    except Exception as e:
        # If router denies or cannot advise, reject admission
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"Router advice failed: {str(e)}"
        )

    if router_advice.get("disposition") == "deny":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Router denied admission: {router_advice.get('reason_code', 'policy_denied')}"
        )

    # Proceed with engine protocol intake
    intake = ProjectIntake(
        project_id=req.project_id,
        title=req.title,
        project_type=req.project_type,
        principal_ref=auth["principal_id"],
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
            "principal_id": auth["principal_id"],
            "workspace_id": auth["workspace_id"],
            "state": record.state.value,
            "workflow_id": record.workflow_id,
            "workflow_version": record.workflow_version,
            "router_advice": router_advice,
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

@app.post("/engine/v1/projects/intake", status_code=status.HTTP_201_CREATED)
def intake_project(req: ProjectIntakeRequest, auth: dict = Depends(verify_session_auth)):
    intake = ProjectIntake(
        project_id=req.project_id,
        title=req.title,
        project_type=req.project_type,
        principal_ref=auth["principal_id"],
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
            "principal_id": auth["principal_id"],
            "workspace_id": auth["workspace_id"],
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
        "workspace_id": record.workspace_id,
        "principal_ref": record.principal_ref,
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
    if auth["role"] not in ("lead_engineer", "architect"):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Approval requires role lead_engineer or architect"
        )
    record = store.get(protocol_id)
    if not record:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Protocol not found")
    if record.workspace_id != auth["workspace_id"]:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Access denied to this workspace")

    try:
        updated_record = engine_protocol.approve_protocol(
            protocol_id=protocol_id,
            approved_digest=req.approved_digest,
            approver=auth["principal_id"]
        )
        return {
            "status": "approved",
            "protocol_id": updated_record.protocol_id,
            "approval_digest": updated_record.approval_digest,
            "state": updated_record.state.value
        }
    except ProtocolValidationError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))

def _approve_and_respond(command_id: str, req: ApprovalRequest, auth: dict) -> dict:
    if auth["role"] not in ("lead_engineer", "architect"):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Approval requires role lead_engineer or architect"
        )
    try:
        approval = command_ledger.approve_command(
            command_id=command_id,
            content_sha256=req.approved_digest,
            approver=auth["principal_id"],
            workspace_id=auth["workspace_id"],
        )
    except ProtocolValidationError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    except LedgerConflict as e:
        raise HTTPException(status_code=e.status_code, detail=str(e))
    return {
        "status": "approved",
        "command_id": approval["command_id"],
        "content_sha256": approval["content_sha256"],
        "approved_by": approval["approved_by"],
        "approved_at": approval["approved_at"],
        "expires_at": approval["expires_at"],
    }

@app.post("/engine/v1/commands/{command_id}/approval")
def approve_command(command_id: str, req: ApprovalRequest, auth: dict = Depends(verify_session_auth)):
    if command_id.startswith("content:"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="command_id prefix 'content:' is reserved for content approvals",
        )
    return _approve_and_respond(command_id, req, auth)

@app.post("/engine/v1/approvals/content")
def approve_content(req: ApprovalRequest, auth: dict = Depends(verify_session_auth)):
    """Approve command-less content; keyed by workspace and content digest."""
    if re.fullmatch(r"[0-9a-f]{64}", req.approved_digest) is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="approved_digest must be a 64-character lowercase hex sha256 digest",
        )
    key = content_approval_key(auth["workspace_id"], req.approved_digest)
    return _approve_and_respond(key, req, auth)

@app.post("/engine/v1/commands/{command_id}/cancel")
def cancel_command(command_id: str, auth: dict = Depends(verify_session_auth)):
    try:
        run = command_ledger.cancel_command(
            command_id=command_id,
            workspace_id=auth["workspace_id"],
        )
    except LedgerConflict as e:
        raise HTTPException(status_code=e.status_code, detail=str(e))
    return {"status": "cancelled", "command_id": command_id, "run": run}

def _execute_with_content_approval(
    workspace_id: str, content_sha256: str, protocol_id: str, task_key: str
) -> Dict[str, Any]:
    """Consume a single-use approval for this exact content before executing."""
    try:
        command_ledger.claim_content_approval(workspace_id, content_sha256)
    except LedgerConflict as e:
        raise HTTPException(status_code=e.status_code, detail=str(e))
    try:
        return engine_protocol.execute_task(protocol_id=protocol_id, task_key=task_key)
    except PreExecutionValidationError:
        # Nothing ran; return the approval so a corrected retry can use it.
        command_ledger.restore_content_approval(workspace_id, content_sha256)
        raise

@app.post("/engine/v1/protocols/{protocol_id}/tasks/{task_key}/execute")
def execute_task(protocol_id: str, task_key: str, auth: dict = Depends(verify_session_auth)):
    record = store.get(protocol_id)
    if not record:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Protocol not found")
    if record.workspace_id != auth["workspace_id"]:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Access denied to this workspace")

    try:
        content_sha256 = command_content_sha256(
            task_key=task_key,
            command=None,
            protocol_id=protocol_id,
            protocol_digest=record.protocol_digest,
        )
        receipt = _execute_with_content_approval(
            auth["workspace_id"], content_sha256, protocol_id, task_key
        )
        return {"status": "executed", "receipt": receipt}
    except ProtocolValidationError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))

@app.get("/api/ledger/runs")
def list_ledger_runs(
    limit: int = Query(50, ge=1, le=MAX_LIST_LIMIT),
    auth: dict = Depends(verify_session_auth),
):
    runs, fetched_at = command_ledger.list_runs(workspace_id=auth["workspace_id"], limit=limit)
    return {
        "state": "live",
        "source": "engine_ledger",
        "fetched_at": fetched_at,
        "runs": runs,
    }


class DirectTaskSubmissionRequest(BaseModel):
    task_key: str = Field(..., description="Task identifier")
    command: Optional[str] = Field(None, description="Direct command to execute")
    protocol_id: Optional[str] = Field(None, description="Bound protocol ID")
    protocol_digest: Optional[str] = Field(None, description="Bound protocol digest")
    command_id: Optional[str] = Field(None, description="Idempotency key; identical commands map to one ledger run")

@app.post("/engine/v1/tasks/submit", status_code=status.HTTP_200_OK)
def submit_direct_task(req: DirectTaskSubmissionRequest, auth: dict = Depends(verify_session_auth)):
    """
    Direct task submission endpoint.
    Strictly enforces requirement: Reject direct task submissions that lack an approved protocol binding.
    """
    if not req.protocol_id or not req.protocol_digest:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Direct task submission rejected: missing required protocol binding (protocol_id and protocol_digest required)"
        )

    record = store.get(req.protocol_id)
    if not record:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Protocol binding invalid: protocol '{req.protocol_id}' not found"
        )

    if record.workspace_id != auth["workspace_id"]:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Access denied: protocol binding belongs to another workspace"
        )

    # Check that protocol digest matches approved protocol digest
    if record.protocol_digest != req.protocol_digest:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Protocol binding rejected: supplied protocol_digest does not match protocol record"
        )

    # Enforce that the protocol is in an approved or executing state
    if record.state not in (ProtocolState.APPROVED, ProtocolState.EXECUTING, ProtocolState.VERIFIED_COMPLETE):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Protocol binding rejected: protocol '{req.protocol_id}' has not been approved (state: {record.state.value})"
        )

    # Verify task exists in protocol DAG
    task = next((t for t in record.tasks if t.task_key == req.task_key), None)
    if not task:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Task '{req.task_key}' is not part of protocol DAG '{req.protocol_id}'"
        )

    # Execute task through canonical engine protocol (or idempotent command ledger when command_id given)
    if req.command_id is not None and not req.command_id.strip():
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="command_id must be a non-blank string when provided"
        )

    if req.command_id is not None and req.command_id.startswith("content:"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="command_id prefix 'content:' is reserved for content approvals",
        )

    try:
        if req.command_id is not None:
            content_sha256 = command_content_sha256(
                task_key=req.task_key,
                command=req.command,
                protocol_id=req.protocol_id,
                protocol_digest=req.protocol_digest,
            )
            try:
                run, receipt, _created = command_ledger.run_command(
                    command_id=req.command_id,
                    workspace_id=auth["workspace_id"],
                    content_sha256=content_sha256,
                    protocol_id=req.protocol_id,
                    task_key=req.task_key,
                    execute_fn=lambda _run_id: engine_protocol.execute_task(
                        protocol_id=req.protocol_id, task_key=req.task_key
                    ),
                )
            except LedgerConflict as e:
                raise HTTPException(status_code=e.status_code, detail=str(e))
            if receipt is None:
                if run["state"] == "unknown":
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail=str(LedgerConflict(
                            "outcome_unknown",
                            f"command '{req.command_id}' has unknown outcome and is not re-executed",
                        )),
                    )
                if run["state"] == "cancelled":
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail=str(LedgerConflict(
                            "command_cancelled",
                            f"command '{req.command_id}' was cancelled",
                        )),
                    )
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Command '{req.command_id}' already recorded with state '{run['state']}' and no receipt"
                )
        else:
            content_sha256 = command_content_sha256(
                task_key=req.task_key,
                command=req.command,
                protocol_id=req.protocol_id,
                protocol_digest=req.protocol_digest,
            )
            receipt = _execute_with_content_approval(
                auth["workspace_id"], content_sha256, req.protocol_id, req.task_key
            )
        return {
            "status": "submitted_and_executed",
            "protocol_binding": {
                "protocol_id": req.protocol_id,
                "protocol_digest": req.protocol_digest,
                "state": record.state.value
            },
            "task_key": req.task_key,
            "receipt": receipt
        }
    except ProtocolValidationError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))

