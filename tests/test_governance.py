import pytest
from dsp.governance.privacy import PrivacyGuard
from dsp.governance.rbac import AccessDeniedError, RBACAuthorizer
from dsp.registry.loader import FeatureRegistry
from pathlib import Path


def test_pii_pseudonymization_is_deterministic_and_masks_fields():
    guard = PrivacyGuard("test-secret-key")
    p1 = guard.pseudonymize("user_1001")
    p2 = guard.pseudonymize("user_1001")
    p3 = guard.pseudonymize("user_1002")

    assert p1 == p2
    assert p1 != p3
    assert p1.startswith("psd_")
    assert "user_1001" not in p1

    sanitized = guard.sanitize_payload(
        {"user_id": "user_1001", "counter_account_no": "100012345678", "amount": 50000},
        ["user_id", "counter_account_no"],
    )
    assert sanitized["user_id"] == p1
    assert sanitized["counter_account_no"] == "10********78"
    assert sanitized["amount"] == 50000


def test_rbac_blocks_unauthorized_caller():
    reg = FeatureRegistry.from_directory(Path("registry/features"))
    spec = reg.get("finance_transfer_velocity")
    rbac = RBACAuthorizer()

    rbac.authorize_read("fds-realtime-engine", spec)

    with pytest.raises(AccessDeniedError):
        rbac.authorize_read("untrusted-marketing-bot", spec)
