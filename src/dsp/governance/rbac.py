from __future__ import annotations

from dsp.models import FeatureGroupSpec


class AccessDeniedError(PermissionError):
    pass


class RBACAuthorizer:
    """Enforces domain-scoped read access declared in each FeatureGroupSpec."""

    def authorize_read(self, caller_service: str, spec: FeatureGroupSpec) -> None:
        allowed = spec.access_control.allowed_readers
        if not allowed or caller_service not in allowed:
            raise AccessDeniedError(
                f"Service '{caller_service}' is not authorized to read feature group '{spec.name}' "
                f"(domain={spec.domain.value}). Allowed: {allowed}"
            )
