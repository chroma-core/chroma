from typing import Any, List, Optional
from unittest.mock import MagicMock

import pytest
from fastapi import HTTPException

from chromadb.auth import AuthzAction, AuthzResource, UserIdentity
from chromadb.auth.simple_rbac_authz import SimpleRBACAuthorizationProvider

_CONFIG = """
roles_mapping:
  writer:
    actions: ["collection:add", "collection:get"]
users:
  - id: alice
    role: writer
"""


def _provider() -> SimpleRBACAuthorizationProvider:
    provider = SimpleRBACAuthorizationProvider.__new__(SimpleRBACAuthorizationProvider)
    provider.read_config_or_config_file = MagicMock(  # type: ignore[method-assign]
        return_value=_CONFIG.splitlines()
    )
    system = MagicMock()
    SimpleRBACAuthorizationProvider.__init__(provider, system)
    return provider


def _user(tenant: Optional[str], databases: Optional[List[str]]) -> UserIdentity:
    return UserIdentity(user_id="alice", tenant=tenant, databases=databases)


def _res(tenant: Optional[str], database: Optional[str]) -> AuthzResource:
    return AuthzResource(tenant=tenant, database=database, collection="c")


@pytest.mark.parametrize(
    "user,resource",
    [
        (_user("t1", ["db1"]), _res("t1", "db1")),
        (_user("*", ["*"]), _res("t2", "db9")),
        (_user(None, None), _res("t2", "db9")),
        (_user("t1", ["*"]), _res("t1", "any")),
        (_user("t1", ["db1"]), _res(None, None)),
    ],
)
def test_in_scope_allowed(user: UserIdentity, resource: AuthzResource) -> None:
    _provider().authorize_or_raise(user, AuthzAction.ADD, resource)


@pytest.mark.parametrize(
    "user,resource",
    [
        (_user("t1", ["db1"]), _res("t2", "db1")),  # cross-tenant
        (_user("t1", ["db1"]), _res("t1", "db2")),  # cross-database
        (_user("*", ["db1"]), _res("t2", "db2")),
    ],
)
def test_out_of_scope_denied(user: UserIdentity, resource: AuthzResource) -> None:
    with pytest.raises(HTTPException) as e:
        _provider().authorize_or_raise(user, AuthzAction.ADD, resource)
    assert e.value.status_code == 403


def test_missing_permission_still_denied() -> None:
    with pytest.raises(HTTPException):
        _provider().authorize_or_raise(
            _user("t1", ["db1"]), AuthzAction.DELETE, _res("t1", "db1")
        )


_USERS = """
users:
  - {id: admin, role: admin, tenant: "*", databases: ["*"], tokens: [admin-token]}
  - {id: alice, role: writer, tenant: ten1, databases: [db1], tokens: [alice-token]}
"""
_ROLES = """
roles_mapping:
  admin:
    actions: ["tenant:create_tenant", "db:create_database", "db:create_collection", "db:get_or_create_collection",
              "collection:add", "collection:get", "collection:count"]
  writer:
    actions: ["collection:add", "collection:get", "collection:count"]
users:
  - {id: admin, role: admin}
  - {id: alice, role: writer}
"""


def test_server_blocks_cross_tenant_collection_access(tmp_path: Any) -> None:
    """End to end: a ten1/db1 user can't reach a ten2 collection by any route."""
    from fastapi.testclient import TestClient

    from chromadb.config import Settings
    from chromadb.server.fastapi import FastAPI

    (tmp_path / "users.yaml").write_text(_USERS)
    (tmp_path / "authz.yaml").write_text(_ROLES)
    client = TestClient(
        FastAPI(
            Settings(
                is_persistent=False,
                chroma_server_authn_provider="chromadb.auth.token_authn.TokenAuthenticationServerProvider",
                chroma_server_authn_credentials_file=str(tmp_path / "users.yaml"),
                chroma_server_authz_provider="chromadb.auth.simple_rbac_authz.SimpleRBACAuthorizationProvider",
                chroma_server_authz_config_file=str(tmp_path / "authz.yaml"),
            )
        ).app()
    )
    admin = {"Authorization": "Bearer admin-token"}
    alice = {"Authorization": "Bearer alice-token"}
    ids = {}
    for tenant, db in [("ten1", "db1"), ("ten2", "db2")]:
        base = f"/api/v2/tenants/{tenant}/databases/{db}"
        assert client.post(
            "/api/v2/tenants", json={"name": tenant}, headers=admin
        ).is_success
        assert client.post(
            f"/api/v2/tenants/{tenant}/databases", json={"name": db}, headers=admin
        ).is_success
        ids[tenant] = client.post(
            f"{base}/collections", json={"name": "docs"}, headers=admin
        ).json()["id"]

    victim = ids["ten2"]
    attacks = [
        f"/api/v2/tenants/ten2/databases/db2/collections/{victim}",  # names ten2
        f"/api/v2/tenants/ten1/databases/db1/collections/{victim}",  # ten2 ID under ten1
        f"/api/v1/collections/{victim}",  # v1: no tenant in URL
    ]
    for url in attacks:
        assert client.post(
            f"{url}/add", json={"ids": ["x"], "embeddings": [[1.0]]}, headers=alice
        ).status_code in (403, 404), url
        assert client.post(f"{url}/get", json={}, headers=alice).status_code in (
            403,
            404,
        ), url

    assert (
        client.get(
            f"/api/v2/tenants/ten2/databases/db2/collections/{victim}/count",
            headers=admin,
        ).json()
        == 0
    )
    own = f"/api/v2/tenants/ten1/databases/db1/collections/{ids['ten1']}"
    assert client.post(
        f"{own}/add", json={"ids": ["x"], "embeddings": [[1.0]]}, headers=alice
    ).is_success
    assert client.get(f"{own}/count", headers=alice).json() == 1
