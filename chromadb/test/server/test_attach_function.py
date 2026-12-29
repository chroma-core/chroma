from typing import Any, Callable, Dict, Tuple
from uuid import UUID

import orjson
import pytest
from anyio import to_thread

from chromadb.api.models.AttachedFunction import AttachedFunction
from chromadb.server.fastapi import FastAPI


class FakeRequest:
    headers: Dict[str, str] = {}

    def __init__(self, body: Dict[str, Any]) -> None:
        self._body = orjson.dumps(body)

    async def body(self) -> bytes:
        return self._body


class NoopRateLimitEnforcer:
    def rate_limit(self, func: Callable[..., Any]) -> Callable[..., Any]:
        return func


async def run_sync_immediately(
    func: Callable[..., Any], *args: Any, limiter: Any = None
) -> Any:
    del limiter
    return func(*args)


class StubAttachFunctionApi:
    def __init__(self, attached_fn: AttachedFunction, created: bool) -> None:
        self._attached_fn = attached_fn
        self._created = created

    def attach_function(self, **_kwargs: Any) -> Tuple[AttachedFunction, bool]:
        return (self._attached_fn, self._created)


def make_uninitialized_fastapi(api: Any) -> Any:
    server: Any = FastAPI.__new__(FastAPI)
    server._api = api
    server._capacity_limiter = None
    server._async_rate_limit_enforcer = NoopRateLimitEnforcer()
    server._set_request_context = lambda request: None
    server.sync_auth_request = lambda *_args, **_kwargs: None
    return server


@pytest.mark.asyncio
@pytest.mark.parametrize("created", [True, False])
async def test_attach_function_unpacks_tuple_and_returns_created_flag(
    monkeypatch: pytest.MonkeyPatch, created: bool
) -> None:
    collection_id = UUID("11111111-1111-1111-1111-111111111111")
    attached_id = UUID("22222222-2222-2222-2222-222222222222")
    api = StubAttachFunctionApi(
        AttachedFunction(
            client=None,  # type: ignore[arg-type]
            id=attached_id,
            name="my-fn",
            function_name="record_counter",
            input_collection_id=collection_id,
            output_collection="out-col",
            params={"k": "v"},
            tenant="default_tenant",
            database="default_database",
        ),
        created=created,
    )
    server = make_uninitialized_fastapi(api)
    monkeypatch.setattr(to_thread, "run_sync", run_sync_immediately)

    response = await server.attach_function(
        FakeRequest(
            {
                "name": "my-fn",
                "function_id": "record_counter",
                "output_collection": "out-col",
                "params": {"k": "v"},
            }
        ),
        tenant="default_tenant",
        database_name="default_database",
        collection_id=str(collection_id),
    )

    assert response == {
        "attached_function": {
            "id": str(attached_id),
            "name": "my-fn",
            "function_name": "record_counter",
            "output_collection": "out-col",
            "params": {"k": "v"},
        },
        "created": created,
    }
