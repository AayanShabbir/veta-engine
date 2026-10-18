from typing import Dict, Optional
from veta_engine.protocol import ProtocolRecord

class InMemoryProtocolStore:
    def __init__(self):
        self._records: Dict[str, ProtocolRecord] = {}
        self._project_index: Dict[str, str] = {}

    def save(self, record: ProtocolRecord):
        self._records[record.protocol_id] = record
        self._project_index[record.project_id] = record.protocol_id

    def get(self, protocol_id: str) -> Optional[ProtocolRecord]:
        return self._records.get(protocol_id)

    def get_by_project_id(self, project_id: str) -> Optional[ProtocolRecord]:
        proto_id = self._project_index.get(project_id)
        if proto_id:
            return self._records.get(proto_id)
        return None
