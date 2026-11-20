from typing import Any, Dict, List, Optional, Sequence
from uuid import UUID
from chromadb import CollectionMetadata, Embeddings, IDs
from chromadb.api.types import (
    CollectionMetadata,
    Documents,
    Embeddings,
    IDs,
    Metadatas,
    URIs,
    Include,
)
from chromadb.types import Tenant, Collection as CollectionModel
from chromadb.config import DEFAULT_DATABASE, DEFAULT_TENANT
from enum import Enum

class DatabaseFromBindings:
    id: UUID
    name: str
    tenant: str

# Result Types

class GetResponse:
    ids: IDs
    embeddings: Embeddings
    documents: Documents
    uris: URIs
    metadatas: Metadatas
    include: Include

class QueryResponse:
    ids: List[IDs]
    embeddings: Optional[List[Embeddings]]
    documents: Optional[List[Documents]]
    uris: Optional[List[URIs]]
    metadatas: Optional[List[Metadatas]]
    distances: Optional[List[List[float]]]
    include: Include

class ConditionalTransaction:
    def __init__(self) -> None: ...
    def is_closed(self) -> bool: ...
    def prepare_get(
        self,
        collection_id: str,
        ids: Optional[IDs],
        where: Optional[str],
        limit: Optional[int],
        offset: Optional[int],
        where_document: Optional[str],
        include: Include,
        tenant: str,
        database: str,
    ) -> Optional[int]: ...
    def record_get_response(
        self,
        collection_id: str,
        ids: Optional[IDs],
        where: Optional[str],
        limit: Optional[int],
        offset: Optional[int],
        where_document: Optional[str],
        include: Include,
        tenant: str,
        database: str,
        returned_ids: IDs,
        read_token: int,
    ) -> None: ...
    def buffer_add(
        self,
        collection_id: str,
        ids: IDs,
        embeddings: Embeddings,
        metadatas: Optional[Metadatas],
        documents: Optional[Documents],
        uris: Optional[URIs],
        tenant: str,
        database: str,
    ) -> None: ...
    def buffer_update(
        self,
        collection_id: str,
        ids: IDs,
        embeddings: Optional[Embeddings],
        metadatas: Optional[Metadatas],
        documents: Optional[Documents],
        uris: Optional[URIs],
        tenant: str,
        database: str,
    ) -> None: ...
    def buffer_upsert(
        self,
        collection_id: str,
        ids: IDs,
        embeddings: Embeddings,
        metadatas: Optional[Metadatas],
        documents: Optional[Documents],
        uris: Optional[URIs],
        tenant: str,
        database: str,
    ) -> None: ...
    def buffer_delete(
        self,
        collection_id: str,
        ids: IDs,
        tenant: str,
        database: str,
    ) -> None: ...
    def prepare_commit(self) -> Optional[ConditionalCommitPayload]: ...
    def finish_commit(
        self,
        first_inserted_record_offset: Optional[int],
    ) -> ConditionalCommitResult: ...

class ConditionalCommitPayload:
    read_token: Optional[int]
    read_ids: List[str]
    operation_names: List[str]
    record_count: int
    def to_json(self) -> Dict[str, Any]: ...

class ConditionalCommitResult:
    first_inserted_record_offset: Optional[int]
    record_count: int

class GetTenantResponse:
    name: str

# SqliteDBConfig types
class MigrationMode(Enum):
    Apply = 0
    Validate = 1

class MigrationHash(Enum):
    SHA256 = 0
    MD5 = 1

class JournalMode(Enum):
    Wal = 0
    Delete = 1

class SqliteDBConfig:
    url: str
    hash_type: MigrationHash
    migration_mode: MigrationMode
    journal_mode: JournalMode

    def __init__(
        self,
        url: str,
        hash_type: MigrationHash,
        migration_mode: MigrationMode,
        journal_mode: Optional[JournalMode] = None,
    ) -> None: ...

class Bindings:
    def __init__(
        self,
        allow_reset: bool,
        sqlite_db_config: SqliteDBConfig,
        persist_path: str,
        hnsw_cache_size: int,
        hnsw_min_save_interval_seconds: Optional[int] = None,
        spann_block_cache_mib: Optional[int] = None,
    ) -> None: ...
    def close(self) -> None: ...
    def heartbeat(self) -> int: ...
    def create_database(self, name: str, tenant: str = DEFAULT_TENANT) -> None: ...
    def get_database(
        self, name: str, tenant: str = DEFAULT_TENANT
    ) -> DatabaseFromBindings: ...
    def delete_database(self, name: str, tenant: str = DEFAULT_TENANT) -> None: ...
    def list_databases(
        self,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        tenant: str = DEFAULT_TENANT,
    ) -> Sequence[DatabaseFromBindings]: ...
    def create_tenant(self, name: str) -> None: ...
    def get_tenant(self, name: str) -> GetTenantResponse: ...
    def count_collections(
        self, tenant: str = DEFAULT_TENANT, database: str = DEFAULT_DATABASE
    ) -> int: ...
    def list_collections(
        self,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> Sequence[CollectionModel]: ...
    def create_collection(
        self,
        name: str,
        configuration_json_str: Optional[str] = None,
        schema_str: Optional[str] = None,
        metadata: Optional[CollectionMetadata] = None,
        get_or_create: bool = False,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> CollectionModel: ...
    def get_collection(
        self,
        name: str,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> CollectionModel: ...
    def fork_collection(
        self,
        collection_id: str,
        new_name: str,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> CollectionModel: ...
    def count_forks(
        self,
        collection_id: str,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> int: ...
    def get_collection_by_id(
        self,
        collection_id: str,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> CollectionModel: ...
    def update_collection(
        self,
        id: str,
        new_name: Optional[str] = None,
        new_metadata: Optional[CollectionMetadata] = None,
        new_configuration_json_str: Optional[str] = None,
    ) -> None: ...
    def delete_collection(
        self,
        name: str,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> None: ...
    def add(
        self,
        ids: IDs,
        collection_id: str,
        embeddings: Embeddings,
        metadatas: Optional[Metadatas] = None,
        documents: Optional[Documents] = None,
        uris: Optional[URIs] = None,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> bool: ...
    def update(
        self,
        collection_id: str,
        ids: IDs,
        embeddings: Optional[Embeddings] = None,
        metadatas: Optional[Metadatas] = None,
        documents: Optional[Documents] = None,
        uris: Optional[URIs] = None,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> bool: ...
    def upsert(
        self,
        collection_id: str,
        ids: IDs,
        embeddings: Embeddings,
        metadatas: Optional[Metadatas] = None,
        documents: Optional[Documents] = None,
        uris: Optional[URIs] = None,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> bool: ...
    def delete(
        self,
        collection_id: str,
        ids: Optional[IDs] = None,
        where: Optional[str] = None,
        where_document: Optional[str] = None,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> None: ...
    def search(
        self,
        collection_id: str,
        payload_json: str,
        tenant: str = ...,
        database: str = ...,
    ) -> str: ...
    def count(
        self,
        collection_id: str,
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> int: ...
    def get(
        self,
        collection_id: str,
        ids: Optional[IDs] = None,
        where: Optional[str] = None,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        where_document: Optional[str] = None,
        include: Include = ["metadatas", "documents"],  # type: ignore[list-item]
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> GetResponse: ...
    def query(
        self,
        collection_id: str,
        query_embeddings: Embeddings,
        n_results: int = 10,
        where: Optional[str] = None,
        where_document: Optional[str] = None,
        include: Include = ["metadatas", "documents", "distances"],  # type: ignore[list-item]
        tenant: str = DEFAULT_TENANT,
        database: str = DEFAULT_DATABASE,
    ) -> QueryResponse: ...
    def _wait_for_hnsw_save(self, collection_id: str) -> None: ...
    def reset(self) -> bool: ...
    def get_version(self) -> str: ...
