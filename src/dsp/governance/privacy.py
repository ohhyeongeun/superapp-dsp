from __future__ import annotations

import hashlib
import hmac
from typing import Any


class PrivacyGuard:
    """Handles deterministic PII pseudonymization and field-level masking.

    Deterministic HMAC-SHA256 allows cross-domain joins (finance + payment + commerce)
    on a single user without ever persisting raw identifiers in Online or OLAP stores.
    """

    def __init__(self, hmac_secret: str) -> None:
        self._secret = hmac_secret.encode("utf-8")

    def pseudonymize(self, raw_value: str, namespace: str = "global") -> str:
        msg = f"{namespace}:{raw_value}".encode("utf-8")
        digest = hmac.new(self._secret, msg, hashlib.sha256).hexdigest()[:24]
        return f"psd_{digest}"

    def sanitize_payload(self, payload: dict[str, Any], pii_fields: list[str]) -> dict[str, Any]:
        sanitized = dict(payload)
        for field in pii_fields:
            if field in sanitized and sanitized[field] is not None:
                val = str(sanitized[field])
                if field == "user_id":
                    sanitized[field] = self.pseudonymize(val)
                else:
                    sanitized[field] = self._mask_value(val)
        return sanitized

    @staticmethod
    def _mask_value(val: str) -> str:
        if len(val) <= 4:
            return "****"
        return f"{val[:2]}{'*' * (len(val) - 4)}{val[-2:]}"
