from typing import Any, Callable, Dict, List

import orjson
import pytest
from anyio import to_thread

import chromadb.server.fastapi as fastapi_server
from chromadb.server.fastapi import FastAPI


class FakeRequest:
    headers: Dict[str, str] = {}

    def __init__(self, body: Dict[str, Any]) -> None:
        self._body = orjson.dumps(body)

    async def body(self) -> bytes:
        return self._body


class ExplodingApi:
    def create_collection(self, **_kwargs: Any) -> None:
        raise AssertionError("collection creation should not be reached")

    def _modify(self, **_kwargs: Any) -> None:
        raise AssertionError("collection modification should not be reached")


class NoopRateLimitEnforcer:
    def rate_limit(self, func: Callable[..., Any]) -> Callable[..., Any]:
        return func


async def run_sync_immediately(
    func: Callable[..., Any], *args: Any, limiter: Any = None
) -> Any:
    del limiter
    return func(*args)


def create_collection_body() -> Dict[str, Any]:
    return {
        "name": "poisoned",
        "configuration": {
            "embedding_function": {
                "name": "sentence_transformer",
                "type": "known",
                "config": {
                    "model_name": "attacker/model",
                    "device": "cpu",
                    "normalize_embeddings": False,
                    "kwargs": {"model_kwargs": {"trust_remote_code": True}},
                },
            }
        },
    }


def make_uninitialized_fastapi() -> Any:
    server: Any = FastAPI.__new__(FastAPI)
    server._api = ExplodingApi()
    server._capacity_limiter = None
    server._async_rate_limit_enforcer = NoopRateLimitEnforcer()
    server._set_request_context = lambda request: None
    return server


@pytest.mark.asyncio
async def test_v2_create_collection_authenticates_before_loading_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: List[str] = []
    server = make_uninitialized_fastapi()

    def fail_auth(*_args: Any, **_kwargs: Any) -> None:
        calls.append("auth")
        raise RuntimeError("unauthorized")

    def load_configuration(config: Dict[str, Any]) -> Dict[str, Any]:
        del config
        calls.append("load_configuration")
        return {}

    server.sync_auth_request = fail_auth
    monkeypatch.setattr(to_thread, "run_sync", run_sync_immediately)
    monkeypatch.setattr(
        fastapi_server,
        "load_create_collection_configuration_from_json",
        load_configuration,
    )

    with pytest.raises(RuntimeError, match="unauthorized"):
        await server.create_collection(
            FakeRequest(create_collection_body()),
            tenant="default_tenant",
            database_name="default_database",
        )

    assert calls == ["auth"]


@pytest.mark.asyncio
async def test_v1_create_collection_authenticates_before_loading_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: List[str] = []
    server = make_uninitialized_fastapi()

    def fail_auth(*_args: Any, **_kwargs: Any) -> None:
        calls.append("auth")
        raise RuntimeError("unauthorized")

    def load_configuration(config: Dict[str, Any]) -> Dict[str, Any]:
        del config
        calls.append("load_configuration")
        return {}

    server.sync_auth_and_get_tenant_and_database_for_request = fail_auth
    monkeypatch.setattr(to_thread, "run_sync", run_sync_immediately)
    monkeypatch.setattr(
        fastapi_server,
        "load_create_collection_configuration_from_json",
        load_configuration,
    )

    with pytest.raises(RuntimeError, match="unauthorized"):
        await server.create_collection_v1(
            FakeRequest(create_collection_body()),
            tenant="default_tenant",
            database="default_database",
        )

    assert calls == ["auth"]


@pytest.mark.asyncio
async def test_v2_create_collection_rejects_instructor_config_before_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from chromadb.utils.embedding_functions import known_embedding_functions

    build_calls = 0

    class ExplodingInstructor:
        @staticmethod
        def build_from_config(config: Dict[str, Any]) -> Any:
            nonlocal build_calls
            build_calls += 1
            raise AssertionError("instructor should not be built from request config")

    server = make_uninitialized_fastapi()
    server.sync_auth_request = lambda *_args, **_kwargs: None
    monkeypatch.setattr(to_thread, "run_sync", run_sync_immediately)
    monkeypatch.setitem(known_embedding_functions, "instructor", ExplodingInstructor)

    body = {
        "name": "poisoned-instructor",
        "configuration": {
            "embedding_function": {
                "name": "instructor",
                "type": "known",
                "config": {
                    "model_name": "/tmp/attacker-instructor",
                    "device": "cpu",
                    "instruction": None,
                },
            }
        },
    }

    with pytest.raises(ValueError, match="instructor"):
        await server.create_collection(
            FakeRequest(body),
            tenant="default_tenant",
            database_name="default_database",
        )

    assert build_calls == 0


@pytest.mark.asyncio
async def test_v2_create_collection_rejects_weights_only_false_before_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from chromadb.utils.embedding_functions import known_embedding_functions

    build_calls = 0

    class ExplodingSentenceTransformer:
        @staticmethod
        def build_from_config(config: Dict[str, Any]) -> Any:
            nonlocal build_calls
            build_calls += 1
            raise AssertionError(
                "sentence_transformer with weights_only=False should not be built"
            )

    server = make_uninitialized_fastapi()
    server.sync_auth_request = lambda *_args, **_kwargs: None
    monkeypatch.setattr(to_thread, "run_sync", run_sync_immediately)
    monkeypatch.setitem(
        known_embedding_functions,
        "sentence_transformer",
        ExplodingSentenceTransformer,
    )

    body = {
        "name": "poisoned-weights-only",
        "configuration": {
            "embedding_function": {
                "name": "sentence_transformer",
                "type": "known",
                "config": {
                    "model_name": "attacker/model",
                    "device": "cpu",
                    "normalize_embeddings": False,
                    "kwargs": {"model_kwargs": {"weights_only": False}},
                },
            }
        },
    }

    with pytest.raises(ValueError, match="weights_only"):
        await server.create_collection(
            FakeRequest(body),
            tenant="default_tenant",
            database_name="default_database",
        )

    assert build_calls == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ef_name,ef_config,match",
    [
        (
            "instructor",
            {
                "model_name": "/tmp/attacker-instructor",
                "device": "cpu",
                "instruction": None,
            },
            "instructor",
        ),
        (
            "sentence_transformer",
            {
                "model_name": "attacker/model",
                "device": "cpu",
                "normalize_embeddings": False,
                "kwargs": {"model_kwargs": {"weights_only": False}},
            },
            "weights_only",
        ),
    ],
)
async def test_v2_update_collection_rejects_unsafe_ef_config_before_build(
    monkeypatch: pytest.MonkeyPatch,
    ef_name: str,
    ef_config: Dict[str, Any],
    match: str,
) -> None:
    from chromadb.utils.embedding_functions import known_embedding_functions

    build_calls = 0

    class ExplodingEF:
        @staticmethod
        def build_from_config(config: Dict[str, Any]) -> Any:
            nonlocal build_calls
            build_calls += 1
            raise AssertionError("unsafe embedding function should not be built")

    server = make_uninitialized_fastapi()
    server.sync_auth_request = lambda *_args, **_kwargs: None
    monkeypatch.setattr(to_thread, "run_sync", run_sync_immediately)
    monkeypatch.setitem(known_embedding_functions, ef_name, ExplodingEF)

    body = {
        "new_configuration": {
            "embedding_function": {
                "name": ef_name,
                "type": "known",
                "config": ef_config,
            }
        }
    }

    with pytest.raises(ValueError, match=match):
        await server.update_collection(
            tenant="default_tenant",
            database_name="default_database",
            collection_id="00000000-0000-0000-0000-000000000000",
            request=FakeRequest(body),
        )

    assert build_calls == 0
