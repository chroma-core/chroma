import gc
import threading
from pathlib import Path
from typing import Generator
from uuid import uuid4

import pytest

from chromadb.api.collection_configuration import CreateCollectionConfiguration
from chromadb.config import DEFAULT_DATABASE, DEFAULT_TENANT, Settings, System
from chromadb.db.impl.sqlite import SqliteDB
from chromadb.errors import NotFoundError, UniqueConstraintError


@pytest.fixture
def sqlite_sysdb() -> Generator[SqliteDB, None, None]:
    system = System(
        Settings(
            is_persistent=False,
            chroma_sysdb_impl="chromadb.db.impl.sqlite.SqliteDB",
        )
    )
    sysdb = system.instance(SqliteDB)
    system.start()
    try:
        yield sysdb
    finally:
        system.stop()


@pytest.mark.parametrize("get_or_create", [False, True])
def test_create_collection_missing_tenant_raises_not_found(
    sqlite_sysdb: SqliteDB, get_or_create: bool
) -> None:
    with pytest.raises(NotFoundError, match="Tenant missing_tenant not found"):
        sqlite_sysdb.create_collection(
            id=uuid4(),
            name="test_collection",
            schema=None,
            configuration=CreateCollectionConfiguration(),
            segments=[],
            get_or_create=get_or_create,
            tenant="missing_tenant",
            database=DEFAULT_DATABASE,
        )


@pytest.mark.parametrize("get_or_create", [False, True])
def test_create_collection_missing_database_raises_not_found(
    sqlite_sysdb: SqliteDB, get_or_create: bool
) -> None:
    with pytest.raises(
        NotFoundError,
        match=f"Database missing_db not found for tenant {DEFAULT_TENANT}",
    ):
        sqlite_sysdb.create_collection(
            id=uuid4(),
            name="test_collection",
            schema=None,
            configuration=CreateCollectionConfiguration(),
            segments=[],
            get_or_create=get_or_create,
            tenant=DEFAULT_TENANT,
            database="missing_db",
        )


def test_create_collection_valid_and_duplicate_behavior_preserved(
    sqlite_sysdb: SqliteDB,
) -> None:
    col_id = uuid4()
    created_col, created = sqlite_sysdb.create_collection(
        id=col_id,
        name="test_collection",
        schema=None,
        configuration=CreateCollectionConfiguration(),
        segments=[],
        tenant=DEFAULT_TENANT,
        database=DEFAULT_DATABASE,
    )
    assert created is True
    assert created_col.id == col_id
    assert created_col.name == "test_collection"

    with pytest.raises(
        UniqueConstraintError, match="Collection test_collection already exists"
    ):
        sqlite_sysdb.create_collection(
            id=uuid4(),
            name="test_collection",
            schema=None,
            configuration=CreateCollectionConfiguration(),
            segments=[],
            tenant=DEFAULT_TENANT,
            database=DEFAULT_DATABASE,
        )

    existing_col, created_again = sqlite_sysdb.create_collection(
        id=uuid4(),
        name="test_collection",
        schema=None,
        configuration=CreateCollectionConfiguration(),
        segments=[],
        get_or_create=True,
        tenant=DEFAULT_TENANT,
        database=DEFAULT_DATABASE,
    )
    assert created_again is False
    assert existing_col.id == col_id


def test_create_collection_concurrent_persistent(tmp_path: Path) -> None:
    system = System(
        Settings(
            is_persistent=True,
            persist_directory=str(tmp_path),
            chroma_sysdb_impl="chromadb.db.impl.sqlite.SqliteDB",
        )
    )
    sysdb = system.instance(SqliteDB)
    system.start()
    try:
        worker_count = 4
        per_worker = 5
        barrier = threading.Barrier(worker_count)
        errors: list[BaseException] = []
        errors_lock = threading.Lock()

        def worker(worker_idx: int) -> None:
            barrier.wait()
            for item_idx in range(per_worker):
                try:
                    sysdb.create_collection(
                        id=uuid4(),
                        name=f"col_{worker_idx}_{item_idx}",
                        schema=None,
                        configuration=CreateCollectionConfiguration(),
                        segments=[],
                        tenant=DEFAULT_TENANT,
                        database=DEFAULT_DATABASE,
                    )
                except BaseException as exc:
                    with errors_lock:
                        errors.append(exc)

        threads = [
            threading.Thread(target=worker, args=(idx,)) for idx in range(worker_count)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert errors == []
        collections = sysdb.get_collections(
            tenant=DEFAULT_TENANT, database=DEFAULT_DATABASE
        )
        assert len(collections) == worker_count * per_worker
    finally:
        system.stop()
        gc.collect()
