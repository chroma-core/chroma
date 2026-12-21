from pathlib import Path
from typing import NamedTuple
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from anyio import CapacityLimiter
from fastapi import HTTPException, Request
from fastapi.testclient import TestClient
from starlette.datastructures import Headers

from chromadb.auth import AuthzAction, AuthzResource, UserIdentity
from chromadb.auth.simple_rbac_authz import SimpleRBACAuthorizationProvider
from chromadb.config import DEFAULT_DATABASE, DEFAULT_TENANT, Settings, System
from chromadb.errors import NotFoundError
from chromadb.server.fastapi import FastAPI


class AuthHarness(NamedTuple):
    server: FastAPI
    authn: Mock
    authz: Mock
    api: Mock


@pytest.fixture
def auth_harness() -> AuthHarness:
    server = FastAPI.__new__(FastAPI)
    authn = server.authn_provider = Mock()
    authz = server.authz_provider = Mock()
    api = server._api = Mock()
    server._capacity_limiter = CapacityLimiter(1)
    server._async_rate_limit_enforcer = Mock(rate_limit=lambda handler: handler)
    authn.singleton_tenant_database_if_applicable.return_value = (None, None)
    return AuthHarness(server, authn, authz, api)


@pytest.mark.parametrize(
    "legacy,tenant,database",
    [(False, "tenant_a", "db_a"), (True, DEFAULT_TENANT, DEFAULT_DATABASE)],
    ids=["v2", "v1"],
)
def test_authorized_collection_is_resolved_in_scope(
    auth_harness: AuthHarness, legacy: bool, tenant: str, database: str
) -> None:
    server, authn, authz, api = auth_harness
    collection_id = uuid4()
    identity = UserIdentity(user_id="reader", tenant=tenant, databases=[database])
    authn.authenticate_or_raise.return_value = identity
    api.get_collection_by_id.return_value = Mock(tenant=tenant, database=database)
    if legacy:
        resolved = server.sync_auth_and_get_tenant_and_database_for_request(
            Headers(), AuthzAction.GET, None, None, str(collection_id)
        )
        assert resolved == (tenant, database)
    else:
        server.sync_auth_request(
            Headers(), AuthzAction.GET, tenant, database, str(collection_id)
        )
    authz.authorize_or_raise.assert_called_once_with(
        identity, AuthzAction.GET, AuthzResource(tenant, database, str(collection_id))
    )
    api.get_collection_by_id.assert_called_once_with(
        collection_id, tenant=tenant, database=database
    )


@pytest.mark.parametrize(
    "stored_tenant,stored_database", [("tenant_b", "db_a"), ("tenant_a", "db_b")]
)
def test_unscoped_backend_result_is_not_returned(
    auth_harness: AuthHarness, stored_tenant: str, stored_database: str
) -> None:
    server, _, _, api = auth_harness
    api.get_collection_by_id.return_value = Mock(
        tenant=stored_tenant, database=stored_database
    )
    with pytest.raises(NotFoundError):
        server._get_scoped_collection(uuid4(), "tenant_a", "db_a")


def test_authorization_denial_precedes_collection_lookup(
    auth_harness: AuthHarness,
) -> None:
    server, _, authz, api = auth_harness
    authz.authorize_or_raise.side_effect = HTTPException(status_code=403)
    with pytest.raises(HTTPException) as exc_info:
        server.sync_auth_request(
            Headers(), AuthzAction.GET, "tenant_a", "db_a", str(uuid4())
        )
    assert exc_info.value.status_code == 403
    api.get_collection_by_id.assert_not_called()


@pytest.mark.asyncio
async def test_v1_get_uses_the_resolved_singleton_scope(
    auth_harness: AuthHarness,
) -> None:
    server, authn, authz, api = auth_harness
    tenant, database = "tenant_a", "db_a"
    identity = UserIdentity(user_id="reader", tenant=tenant, databases=[database])
    collection_id = uuid4()
    authn.authenticate_or_raise.return_value = identity
    authn.singleton_tenant_database_if_applicable.return_value = (tenant, database)
    api.get_collection_by_id.return_value = Mock(tenant=tenant, database=database)
    api._get.return_value = {"embeddings": None}
    receive = AsyncMock(return_value={"type": "http.request", "body": b"{}"})
    request = Request({"type": "http", "headers": []}, receive)

    await server.get_v1(str(collection_id), request)

    authz.authorize_or_raise.assert_called_once_with(
        identity, AuthzAction.GET, AuthzResource(tenant, database, str(collection_id))
    )
    api.get_collection_by_id.assert_called_once_with(
        collection_id, tenant=tenant, database=database
    )
    assert api._get.call_args.kwargs["tenant"] == tenant
    assert api._get.call_args.kwargs["database"] == database


def test_authorized_collection_round_trips_through_v1_and_v2() -> None:
    tenant, database = "tenant_a", "db_a"
    token = uuid4().hex
    server = FastAPI(
        Settings(
            anonymized_telemetry=False,
            chroma_api_impl="chromadb.api.segment.SegmentAPI",
            chroma_overwrite_singleton_tenant_database_access_from_auth=True,
            chroma_server_authn_provider=(
                "chromadb.auth.token_authn.TokenAuthenticationServerProvider"
            ),
            chroma_server_authn_credentials=(
                f"users:\n  - id: reader\n    tenant: {tenant}\n"
                f"    databases: [{database}]\n    tokens: ['{token}']"
            ),
            chroma_server_authz_provider=(
                "chromadb.auth.simple_rbac_authz.SimpleRBACAuthorizationProvider"
            ),
            chroma_server_authz_config=(
                'roles_mapping:\n  reader:\n    actions: ["collection:add", "collection:get"]\n'
                "users:\n  - {id: reader, role: reader}"
            ),
        )
    )
    with TestClient(
        server.app(), headers={"Authorization": f"Bearer {token}"}
    ) as client:
        server._api.create_tenant(tenant)
        server._api.create_database(database, tenant)
        collection = server._api.create_collection(
            "test_docs", tenant=tenant, database=database
        )
        v2_collection = f"/api/v2/tenants/{tenant}/databases/{database}/collections"
        add_response = client.post(
            f"{v2_collection}/{collection.id}/add",
            json={"ids": ["test-id"], "embeddings": [[1.0, 0.0]]},
        )
        assert add_response.status_code == 201, add_response.text

        for base in (v2_collection, "/api/v1/collections"):
            read_response = client.post(f"{base}/{collection.id}/get", json={})
            assert read_response.status_code == 200, read_response.text
            assert read_response.json()["ids"] == ["test-id"]


def test_simple_rbac_tenant_isolation(tmp_path: Path) -> None:
    config_file = tmp_path / "authz.yaml"
    config_file.write_text(
        """
users:
  - id: alice
    role: reader
roles_mapping:
  reader:
    actions:
      - "collection:get"
"""
    )

    system = System(Settings(chroma_server_authz_config_file=str(config_file)))
    provider = SimpleRBACAuthorizationProvider(system)

    user_tenant_a = UserIdentity(user_id="alice", tenant="tenant_a")
    resource_tenant_a = AuthzResource(
        tenant="tenant_a", database="db_a", collection="col_1"
    )
    provider.authorize_or_raise(user_tenant_a, AuthzAction.GET, resource_tenant_a)

    resource_tenant_b = AuthzResource(
        tenant="tenant_b", database="db_a", collection="col_1"
    )
    with pytest.raises(HTTPException) as exc_info:
        provider.authorize_or_raise(user_tenant_a, AuthzAction.GET, resource_tenant_b)
    assert exc_info.value.status_code == 403
