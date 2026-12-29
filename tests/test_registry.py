from pathlib import Path
import pytest
from dsp.registry.loader import FeatureRegistry, RegistryValidationError


def test_load_default_registry_specs():
    reg = FeatureRegistry.from_directory(Path("registry/features"))
    names = {s.name for s in reg.list_specs()}
    assert names == {
        "finance_transfer_velocity",
        "payment_merchant_affinity",
        "commerce_live_intent",
    }


def test_duplicate_feature_name_raises(tmp_path: Path):
    spec_a = """
name: group_alpha
domain: finance
owner: team-a
description: alpha
source_topic: t1
event_types: [e1]
aggregations:
  - feature_name: shared_feat_1h
    field: amount
    agg: sum
    window_seconds: 3600
"""
    spec_b = spec_a.replace("group_alpha", "group_beta")
    (tmp_path / "a.yaml").write_text(spec_a, encoding="utf-8")
    (tmp_path / "b.yaml").write_text(spec_b, encoding="utf-8")

    with pytest.raises(RegistryValidationError, match="Duplicate feature_name"):
        FeatureRegistry.from_directory(tmp_path)
