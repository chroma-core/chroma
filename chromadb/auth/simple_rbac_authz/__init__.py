import logging
from typing import Dict, Set
from overrides import override
import yaml
from chromadb.auth import (
    AuthzAction,
    AuthzResource,
    UserIdentity,
    ServerAuthorizationProvider,
)
from chromadb.config import System
from fastapi import HTTPException

from chromadb.telemetry.opentelemetry import (
    OpenTelemetryGranularity,
    trace_method,
)


logger = logging.getLogger(__name__)

_WILDCARD = "*"


def _resource_in_user_scope(user: UserIdentity, resource: AuthzResource) -> bool:
    """
    Check that the resource lies within the tenant and databases the
    authenticated user is bound to. A user with no tenant/databases (or the
    "*" wildcard) is unscoped. A resource that names no tenant/database is
    not constrained on that dimension.
    """
    if (
        user.tenant is not None
        and user.tenant != _WILDCARD
        and resource.tenant is not None
        and resource.tenant != user.tenant
    ):
        return False
    if (
        user.databases is not None
        and _WILDCARD not in user.databases
        and resource.database is not None
        and resource.database not in user.databases
    ):
        return False
    return True


class SimpleRBACAuthorizationProvider(ServerAuthorizationProvider):
    """
    A simple Role-Based Access Control (RBAC) authorization provider. This
    provider reads a configuration file that maps users to roles, and roles to
    actions. The provider then checks if the user has the action they are
    attempting to perform, and that the target tenant/database is within the
    tenant/databases the authentication provider bound the user to.

    For an example of an RBAC configuration file, see
    examples/basic_functionality/authz/authz.yaml.
    """

    def __init__(self, system: System) -> None:
        super().__init__(system)
        self._settings = system.settings
        self._config = yaml.safe_load("\n".join(self.read_config_or_config_file()))

        # We favor preprocessing here to avoid having to parse the config file
        # on every request. This AuthorizationProvider does not support
        # per-resource authorization so we just map the user ID to the
        # permissions they have. We're not worried about the size of this dict
        # since users are all specified in the file -- anyone with a gigantic
        # number of users can roll their own AuthorizationProvider.
        self._permissions: Dict[str, Set[str]] = {}
        for user in self._config["users"]:
            _actions = self._config["roles_mapping"][user["role"]]["actions"]
            self._permissions[user["id"]] = set(_actions)
        logger.info(
            "Authorization Provider SimpleRBACAuthorizationProvider " "initialized"
        )

    @trace_method(
        "SimpleRBACAuthorizationProvider.authorize",
        OpenTelemetryGranularity.ALL,
    )
    @override
    def authorize_or_raise(
        self, user: UserIdentity, action: AuthzAction, resource: AuthzResource
    ) -> None:
        policy_decision = (
            user.user_id in self._permissions
            and action in self._permissions[user.user_id]
            and _resource_in_user_scope(user, resource)
        )

        logger.debug(
            f"Authorization decision: Access "
            f"{'granted' if policy_decision else 'denied'} for "
            f"user [{user.user_id}] attempting to "
            f"[{action}] [{resource}]"
        )
        if not policy_decision:
            raise HTTPException(status_code=403, detail="Forbidden")
