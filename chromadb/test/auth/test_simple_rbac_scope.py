from typing import List, Optional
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
