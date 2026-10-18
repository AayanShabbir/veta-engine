import os
import tempfile
import pytest
import sqlite3
import threading
from veta_engine.protocol import (
    ProtocolRecord,
    ProtocolTask,
    ProtocolState,
    TaskStatus,
    ProtocolValidationError,
    EngineProtocol,
    ProjectIntake,
)
from veta_engine.storage import SQLiteProtocolStore

def _sample_record(protocol_id="proto-1", project_id="proj-1", digest="digest-123"):
    tasks = [
        ProtocolTask(
            task_key="task-a",
            title="Task A",
            accountable_role="architect",
            steps=["step1", "step2"],
            predecessors=[],
            status=TaskStatus.SUCCEEDED,
            requires_approval=False,
            result={"output": "ok"}
        ),
        ProtocolTask(
            task_key="task-b",
            title="Task B",
            accountable_role="engineer",
            steps=["step3"],
            predecessors=["task-a"],
            status=TaskStatus.PENDING,
            requires_approval=True,
            result=None
        )
    ]
    return ProtocolRecord(
        protocol_id=protocol_id,
        protocol_version="1.0.0",
        workflow_id="software-app-engineering",
        workflow_version="1.0.0",
        project_id=project_id,
        title="Sample Project",
        principal_ref="principal-1",
        workspace_id="ws-1",
        declared_intent="Build sample",
        repositories=["repo1", "repo2"],
        acceptance_criteria=["crit1"],
        risk_class="medium",
        protocol_digest=digest,
        state=ProtocolState.AWAITING_APPROVAL,
        tasks=tasks
    )

def test_sqlite_store_crud_and_dag_reconstruction():
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tf:
        db_path = tf.name

    try:
        store = SQLiteProtocolStore(db_path=db_path)
        record = _sample_record()
        store.save(record)

        # Read back by protocol_id
        fetched = store.get(record.protocol_id)
        assert fetched is not None
        assert fetched.protocol_id == record.protocol_id
        assert fetched.project_id == record.project_id
        assert fetched.repositories == ["repo1", "repo2"]
        assert fetched.acceptance_criteria == ["crit1"]
        assert fetched.state == ProtocolState.AWAITING_APPROVAL
        assert len(fetched.tasks) == 2

        # Verify task ordering and DAG predecessors reconstruction
        assert fetched.tasks[0].task_key == "task-a"
        assert fetched.tasks[0].predecessors == []
        assert fetched.tasks[0].status == TaskStatus.SUCCEEDED
        assert fetched.tasks[0].result == {"output": "ok"}

        assert fetched.tasks[1].task_key == "task-b"
        assert fetched.tasks[1].predecessors == ["task-a"]
        assert fetched.tasks[1].status == TaskStatus.PENDING
        assert fetched.tasks[1].requires_approval is True

        # Read back by project_id (idempotency key mapping)
        fetched_by_proj = store.get_by_project_id(record.project_id)
        assert fetched_by_proj is not None
        assert fetched_by_proj.protocol_id == record.protocol_id

        # Update record (e.g. approve protocol, update task status)
        fetched.state = ProtocolState.APPROVED
        fetched.approved_by = "approver-user"
        fetched.approval_digest = record.protocol_digest
        fetched.tasks[1].status = TaskStatus.RUNNING
        store.save(fetched)

        updated = store.get(record.protocol_id)
        assert updated is not None
        assert updated.state == ProtocolState.APPROVED
        assert updated.approved_by == "approver-user"
        assert updated.tasks[1].status == TaskStatus.RUNNING
    finally:
        if os.path.exists(db_path):
            os.remove(db_path)

def test_sqlite_store_persistence_across_reconnect():
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tf:
        db_path = tf.name

    try:
        # Create store instance 1, save record
        store1 = SQLiteProtocolStore(db_path=db_path)
        rec = _sample_record(protocol_id="proto-persist", project_id="proj-persist")
        store1.save(rec)

        # Open brand new store instance 2 pointing to same file
        store2 = SQLiteProtocolStore(db_path=db_path)
        fetched = store2.get("proto-persist")
        assert fetched is not None
        assert fetched.project_id == "proj-persist"
        assert len(fetched.tasks) == 2
        assert fetched.tasks[1].predecessors == ["task-a"]
        by_proj = store2.get_by_project_id("proj-persist")
        assert by_proj is not None
        assert by_proj.protocol_id == "proto-persist"
    finally:
        if os.path.exists(db_path):
            os.remove(db_path)

def test_atomic_transaction_rollback_on_failure():
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tf:
        db_path = tf.name

    try:
        store = SQLiteProtocolStore(db_path=db_path)
        rec = _sample_record(protocol_id="proto-good", project_id="proj-good")
        store.save(rec)

        # Construct an invalid record with a broken DAG link (references non-existent predecessor)
        bad_task = ProtocolTask(
            task_key="bad-task",
            title="Broken Task",
            accountable_role="engineer",
            steps=[],
            predecessors=["ghost-task-not-in-dag"], # Non-existent predecessor!
            status=TaskStatus.PENDING
        )
        bad_rec = ProtocolRecord(
            protocol_id="proto-bad",
            protocol_version="1.0.0",
            workflow_id="wf-1",
            workflow_version="1.0.0",
            project_id="proj-bad",
            title="Bad Record",
            principal_ref="p",
            workspace_id="ws",
            declared_intent="intent",
            repositories=[],
            acceptance_criteria=[],
            risk_class="low",
            protocol_digest="bad-digest",
            state=ProtocolState.AWAITING_APPROVAL,
            tasks=[bad_task]
        )

        with pytest.raises(ProtocolValidationError) as exc:
            store.save(bad_rec)
        assert "references non-existent predecessor" in str(exc.value)

        # Ensure atomic rollback: proto-bad was not created
        assert store.get("proto-bad") is None
        assert store.get_by_project_id("proj-bad") is None

        # Verify DB integrity: good record untouched
        assert store.get("proto-good") is not None
    finally:
        if os.path.exists(db_path):
            os.remove(db_path)

def test_idempotency_key_conflict_rollback():
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tf:
        db_path = tf.name

    try:
        store = SQLiteProtocolStore(db_path=db_path)
        rec1 = _sample_record(protocol_id="proto-1", project_id="proj-duplicate")
        store.save(rec1)

        # Attempt to save different protocol with the same project_id (idempotency conflict)
        rec2 = _sample_record(protocol_id="proto-2", project_id="proj-duplicate")
        with pytest.raises(ProtocolValidationError) as exc:
            store.save(rec2)
        assert "Idempotency conflict" in str(exc.value)

        # Confirm proto-2 was rolled back and never stored
        assert store.get("proto-2") is None
        # Confirm proto-1 still owns proj-duplicate
        duplicate_owner = store.get_by_project_id("proj-duplicate")
        assert duplicate_owner is not None
        assert duplicate_owner.protocol_id == "proto-1"
    finally:
        if os.path.exists(db_path):
            os.remove(db_path)

def test_sqlite_concurrent_writer_thread_safety():
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tf:
        db_path = tf.name

    try:
        store = SQLiteProtocolStore(db_path=db_path)
        errors = []

        def worker(idx):
            try:
                rec = _sample_record(protocol_id=f"proto-thread-{idx}", project_id=f"proj-thread-{idx}")
                store.save(rec)
                fetched = store.get(rec.protocol_id)
                if not fetched or fetched.project_id != rec.project_id:
                    errors.append(f"Mismatch in thread {idx}")
            except Exception as e:
                errors.append(f"Error in thread {idx}: {e}")

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert len(errors) == 0, f"Thread errors: {errors}"
        for i in range(10):
            assert store.get(f"proto-thread-{i}") is not None
    finally:
        if os.path.exists(db_path):
            os.remove(db_path)
