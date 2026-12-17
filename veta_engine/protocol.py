import hashlib
import json
import threading
import uuid
from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import List, Dict, Optional, Any

class ProtocolState(str, Enum):
    INTAKE = "intake"
    CLASSIFIED = "classified"
    WORKFLOW_SELECTED = "workflow_selected"
    PLAN_READY = "plan_ready"
    AWAITING_APPROVAL = "awaiting_approval"
    APPROVED = "approved"
    GRAPH_MATERIALIZED = "graph_materialized"
    EXECUTING = "executing"
    VERIFIED_COMPLETE = "verified_complete"
    BLOCKED = "blocked"
    FAILED = "failed"

class TaskStatus(str, Enum):
    PENDING = "pending"
    READY = "ready"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    BLOCKED = "blocked"

class ProtocolValidationError(Exception):
    pass


def canonical_json_sha256(content: Dict[str, Any]) -> str:
    """sha256 of canonical JSON: sorted keys, compact separators, UTF-8."""
    raw = json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def command_content_sha256(task_key: Any, command: Any, protocol_id: Any, protocol_digest: Any) -> str:
    """Digest of the exact bytes a command submit binds to its approval."""
    return canonical_json_sha256(
        {
            "task_key": task_key,
            "command": command,
            "protocol_id": protocol_id,
            "protocol_digest": protocol_digest,
        }
    )

class PreExecutionValidationError(ProtocolValidationError):
    """Validation rejection raised before the executor is entered.

    Only this error may release a ledger command_id claim; nothing ran yet.
    """

@dataclass
class ProjectIntake:
    project_id: str
    title: str
    project_type: str
    principal_ref: str
    workspace_id: str
    declared_intent: str
    repositories: List[str]
    acceptance_criteria: List[str]
    risk_class: str = "medium"

@dataclass
class TaskTemplate:
    task_key: str
    title: str
    accountable_role: str
    steps: List[str]
    predecessors: List[str]
    requires_approval: bool = False

@dataclass
class WorkflowDefinition:
    workflow_id: str
    version: str
    scope_description: str
    task_templates: List[TaskTemplate]

class WorkflowCatalog:
    def __init__(self, workflows: Dict[str, WorkflowDefinition]):
        self._workflows = workflows

    @classmethod
    def default(cls) -> "WorkflowCatalog":
        # software-app-engineering@1
        software_wf = WorkflowDefinition(
            workflow_id="software-app-engineering",
            version="1.0.0",
            scope_description="Application, library, service, or UI implementation",
            task_templates=[
                TaskTemplate(
                    task_key="context_repo_inventory",
                    title="Context and Repository Inventory",
                    accountable_role="architect",
                    steps=["Inspect repo status", "Record git HEAD", "Preserve dirty files"],
                    predecessors=[]
                ),
                TaskTemplate(
                    task_key="architecture_spec_plan",
                    title="Architecture Spec and Acceptance Plan",
                    accountable_role="architect",
                    steps=["Draft deterministic spec", "Define acceptance tests"],
                    predecessors=["context_repo_inventory"]
                ),
                TaskTemplate(
                    task_key="plan_scope_gate",
                    title="Plan Scope Gate Approval",
                    accountable_role="verifier",
                    steps=["Review spec compliance", "Confirm zero scope creep"],
                    predecessors=["architecture_spec_plan"],
                    requires_approval=True
                ),
                TaskTemplate(
                    task_key="implementation",
                    title="Bounded Engineering Implementation",
                    accountable_role="engineer",
                    steps=["Implement logic", "Adhere to test-driven changes"],
                    predecessors=["plan_scope_gate"]
                ),
                TaskTemplate(
                    task_key="tests_verification",
                    title="Test Suite and Actual Path Verification",
                    accountable_role="engineer",
                    steps=["Run test suite", "Verify actual path proof"],
                    predecessors=["implementation"]
                ),
                TaskTemplate(
                    task_key="independent_review",
                    title="Independent Review and Evidence Audit",
                    accountable_role="verifier",
                    steps=["Fresh-eyes verification", "Audit artifacts"],
                    predecessors=["tests_verification"]
                ),
                TaskTemplate(
                    task_key="verified_completion",
                    title="Verified Completion and Delivery Readback",
                    accountable_role="verifier",
                    steps=["Record verified completion sentinel", "Confirm evidence on disk"],
                    predecessors=["independent_review"]
                ),
            ]
        )
        
        # infrastructure-operations@1
        infra_wf = WorkflowDefinition(
            workflow_id="infrastructure-operations",
            version="1.0.0",
            scope_description="Infrastructure, configuration, migration, and service operations",
            task_templates=[
                TaskTemplate(task_key="asset_inventory", title="Asset & State Inventory", accountable_role="architect", steps=["Inventory resources"], predecessors=[]),
                TaskTemplate(task_key="change_plan", title="Change Plan & Rollback", accountable_role="architect", steps=["Draft migration plan"], predecessors=["asset_inventory"]),
                TaskTemplate(task_key="dry_run_validation", title="Dry-run Validation", accountable_role="engineer", steps=["Execute dry-run"], predecessors=["change_plan"]),
                TaskTemplate(task_key="operations_review", title="Operations Review", accountable_role="verifier", steps=["Review blast radius"], predecessors=["dry_run_validation"]),
            ]
        )
        
        # research-nonsoftware@1
        research_wf = WorkflowDefinition(
            workflow_id="research-nonsoftware",
            version="1.0.0",
            scope_description="Literature review, synthesis, writing, and scientific analysis",
            task_templates=[
                TaskTemplate(task_key="scope_method_plan", title="Scope and Method Plan", accountable_role="researcher", steps=["Define question & sources"], predecessors=[]),
                TaskTemplate(task_key="evidence_collection", title="Evidence Collection & Analysis", accountable_role="researcher", steps=["Gather source material"], predecessors=["scope_method_plan"]),
                TaskTemplate(task_key="source_audit_review", title="Source Audit & Verification", accountable_role="verifier", steps=["Audit claims"], predecessors=["evidence_collection"]),
            ]
        )

        return cls({
            "software": software_wf,
            "infrastructure": infra_wf,
            "research": research_wf
        })

    def select(self, project_type: str, risk_class: str, declared_intent: str) -> WorkflowDefinition:
        pt = (project_type or "").strip().lower()
        if pt in self._workflows:
            return self._workflows[pt]
        raise ProtocolValidationError(f"No supported workflow found for project_type='{project_type}'")

@dataclass
class ProtocolTask:
    task_key: str
    title: str
    accountable_role: str
    steps: List[str]
    predecessors: List[str]
    status: TaskStatus = TaskStatus.PENDING
    requires_approval: bool = False
    result: Optional[Dict[str, Any]] = None

@dataclass
class ProtocolRecord:
    protocol_id: str
    protocol_version: str
    workflow_id: str
    workflow_version: str
    project_id: str
    title: str
    principal_ref: str
    workspace_id: str
    declared_intent: str
    repositories: List[str]
    acceptance_criteria: List[str]
    risk_class: str
    protocol_digest: str
    state: ProtocolState
    tasks: List[ProtocolTask]
    approved_by: Optional[str] = None
    approval_digest: Optional[str] = None

class EngineProtocol:
    def __init__(self, store, catalog: Optional[WorkflowCatalog] = None, executor = None):
        self.store = store
        self.catalog = catalog or WorkflowCatalog.default()
        self.executor = executor
        # shortcut: single-process lock, move to a DB-level compare-and-set when Engine runs multi-process or multi-worker
        self._claim_lock = threading.Lock()

    def intake_project(self, intake: ProjectIntake) -> ProtocolRecord:
        if not intake.principal_ref or not intake.workspace_id:
            raise ProtocolValidationError("principal_ref and workspace_id are required")
        if not intake.project_id or not intake.title:
            raise ProtocolValidationError("project_id and title are required")

        # Check existing by project_id
        existing = self.store.get_by_project_id(intake.project_id)
        if existing:
            # Check if matching intake
            incoming_digest = self._compute_digest(intake)
            if existing.protocol_digest == incoming_digest:
                return existing
            raise ProtocolValidationError(f"Project '{intake.project_id}' exists with differing protocol digest.")

        # Deterministic workflow selection
        workflow = self.catalog.select(intake.project_type, intake.risk_class, intake.declared_intent)
        digest = self._compute_digest(intake)

        # Build DAG
        tasks = [
            ProtocolTask(
                task_key=tmpl.task_key,
                title=tmpl.title,
                accountable_role=tmpl.accountable_role,
                steps=tmpl.steps,
                predecessors=tmpl.predecessors,
                requires_approval=tmpl.requires_approval,
                status=TaskStatus.PENDING
            )
            for tmpl in workflow.task_templates
        ]

        record = ProtocolRecord(
            protocol_id=f"proto-{uuid.uuid4().hex[:8]}",
            protocol_version="1.0.0",
            workflow_id=workflow.workflow_id,
            workflow_version=workflow.version,
            project_id=intake.project_id,
            title=intake.title,
            principal_ref=intake.principal_ref,
            workspace_id=intake.workspace_id,
            declared_intent=intake.declared_intent,
            repositories=intake.repositories,
            acceptance_criteria=intake.acceptance_criteria,
            risk_class=intake.risk_class,
            protocol_digest=digest,
            state=ProtocolState.AWAITING_APPROVAL,
            tasks=tasks
        )

        self.store.save(record)
        return record

    def approve_protocol(self, protocol_id: str, approved_digest: str, approver: str) -> ProtocolRecord:
        record = self.store.get(protocol_id)
        if not record:
            raise ProtocolValidationError(f"Protocol '{protocol_id}' not found")
        if record.protocol_digest != approved_digest:
            raise ProtocolValidationError("Digest mismatch during approval")

        record.approved_by = approver
        record.approval_digest = approved_digest
        record.state = ProtocolState.APPROVED
        self.store.save(record)
        return record

    def execute_task(self, protocol_id: str, task_key: str) -> Dict[str, Any]:
        with self._claim_lock:
            record = self.store.get(protocol_id)
            if not record:
                raise PreExecutionValidationError(f"Protocol '{protocol_id}' not found")
            if record.state != ProtocolState.APPROVED:
                raise PreExecutionValidationError(f"Protocol is awaiting human approval (state={record.state})")

            task = next((t for t in record.tasks if t.task_key == task_key), None)
            if not task:
                raise PreExecutionValidationError(f"Task '{task_key}' not found in protocol DAG")
            if task.status not in (TaskStatus.PENDING, TaskStatus.READY):
                raise PreExecutionValidationError(f"Task '{task_key}' cannot execute in status '{task.status.value}'")

            # Check dependencies
            for pred_key in task.predecessors:
                pred_task = next((t for t in record.tasks if t.task_key == pred_key), None)
                if not pred_task or pred_task.status != TaskStatus.SUCCEEDED:
                    raise PreExecutionValidationError(f"Unmet dependencies for task '{task_key}': predecessor '{pred_key}' is not succeeded")

            # Run through executor
            if not self.executor:
                raise PreExecutionValidationError("No executor configured on Engine")

            task.status = TaskStatus.RUNNING
            try:
                self.store.save(record)
            except ProtocolValidationError as exc:
                raise PreExecutionValidationError(str(exc)) from exc

        try:
            try:
                receipt = self.executor.run_task(record, task)
            except PreExecutionValidationError as exc:
                # The executor ran; the marker may only originate before this call.
                raise ProtocolValidationError(str(exc)) from exc
        except Exception:
            try:
                with self._claim_lock:
                    record = self.store.get(protocol_id)
                    task = next(t for t in record.tasks if t.task_key == task_key)
                    task.status = TaskStatus.PENDING
                    self.store.save(record)
            except Exception:
                pass
            raise
        with self._claim_lock:
            record = self.store.get(protocol_id)
            task = next(t for t in record.tasks if t.task_key == task_key)
            task.status = TaskStatus.SUCCEEDED if receipt.get("status") == "succeeded" else TaskStatus.FAILED
            task.result = receipt
            self.store.save(record)
        return receipt

    def _compute_digest(self, intake: ProjectIntake) -> str:
        data = {
            "project_id": intake.project_id,
            "title": intake.title,
            "project_type": intake.project_type,
            "principal_ref": intake.principal_ref,
            "workspace_id": intake.workspace_id,
            "declared_intent": intake.declared_intent,
            "repositories": sorted(intake.repositories),
            "acceptance_criteria": sorted(intake.acceptance_criteria),
            "risk_class": intake.risk_class
        }
        raw = json.dumps(data, sort_keys=True).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()
