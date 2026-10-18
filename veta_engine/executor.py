import uuid
import time
from typing import Dict, Any, List
from veta_engine.protocol import ProtocolRecord, ProtocolTask

class MockExecutor:
    def __init__(self):
        self.executed_runs: List[Dict[str, Any]] = []

    def run_task(self, protocol_record: ProtocolRecord, task: ProtocolTask) -> Dict[str, Any]:
        receipt = {
            "run_id": f"run-{uuid.uuid4().hex[:8]}",
            "protocol_id": protocol_record.protocol_id,
            "protocol_digest": protocol_record.protocol_digest,
            "project_id": protocol_record.project_id,
            "task_key": task.task_key,
            "accountable_role": task.accountable_role,
            "status": "succeeded",
            "exit_code": 0,
            "executed_at": time.time(),
            "output": f"Executed mock run for step {task.task_key}"
        }
        self.executed_runs.append(receipt)
        return receipt
