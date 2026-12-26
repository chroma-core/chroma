from typing import Dict, List, Set, cast
from chromadb.types import LogRecord, Operation, Vector


class Batch:
    """Used to model the set of changes as an atomic operation"""

    _ids_to_records: Dict[str, LogRecord]
    _deleted_ids: Set[str]
    _written_ids: Set[str]
    _added_ids: Set[str]  # Written IDs that did not exist before this batch

    def __init__(self) -> None:
        self._ids_to_records = {}
        self._deleted_ids = set()
        self._written_ids = set()
        self._added_ids = set()

    def __len__(self) -> int:
        """Get the number of changes in this batch"""
        return len(self._written_ids) + len(self._deleted_ids)

    def get_deleted_ids(self) -> List[str]:
        """Get the list of deleted embeddings in this batch"""
        return list(self._deleted_ids)

    def get_written_ids(self) -> List[str]:
        """Get the list of written embeddings in this batch"""
        return list(self._written_ids)

    def get_written_vectors(self, ids: List[str]) -> List[Vector]:
        """Get the list of vectors to write in this batch"""
        return [
            cast(Vector, self._ids_to_records[id]["record"]["embedding"]) for id in ids
        ]

    def get_record(self, id: str) -> LogRecord:
        """Get the record for a given ID"""
        return self._ids_to_records[id]

    def is_deleted(self, id: str) -> bool:
        """Check if a given ID is deleted"""
        return id in self._deleted_ids

    @property
    def add_count(self) -> int:
        return len(self._added_ids)

    @property
    def update_count(self) -> int:
        return len(self._written_ids) - len(self._added_ids)

    @property
    def delete_count(self) -> int:
        return len(self._deleted_ids)

    def apply(self, record: LogRecord, exists_already: bool = False) -> None:
        """Apply a validated operation.

        For an upsert, exists_already says whether the ID was present.
        """
        id = record["record"]["id"]
        op = record["record"]["operation"]
        if op == Operation.DELETE:
            self._written_ids.discard(id)
            self._ids_to_records.pop(id, None)
            if id in self._added_ids:
                self._added_ids.remove(id)
            else:
                self._deleted_ids.add(id)
            return

        # Only the first write classifies an ID. A re-add after a pending
        # deletion replaces a vector that is still in the underlying index.
        if id not in self._written_ids and id not in self._deleted_ids:
            if op == Operation.ADD or (op == Operation.UPSERT and not exists_already):
                self._added_ids.add(id)

        self._deleted_ids.discard(id)
        self._written_ids.add(id)
        self._ids_to_records[id] = record
