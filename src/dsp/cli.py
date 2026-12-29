from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from dsp.registry.loader import FeatureRegistry


def cmd_validate(args: argparse.Namespace) -> int:
    try:
        reg = FeatureRegistry.from_directory(Path(args.registry_dir))
    except Exception as exc:
        print(f"[ERROR] Registry validation failed: {exc}", file=sys.stderr)
        return 1

    print(f"[OK] Validated {len(reg.list_specs())} feature groups from {args.registry_dir}:")
    for spec in reg.list_specs():
        feats = ", ".join(a.feature_name for a in spec.aggregations)
        print(
            f"  - {spec.name} (domain={spec.domain.value}, owner={spec.owner}, "
            f"salting={spec.skew_mitigation.enabled}:{spec.skew_mitigation.salt_buckets}, "
            f"reverse_etl={spec.reverse_etl.enabled}) -> [{feats}]"
        )
    return 0


def cmd_plan(args: argparse.Namespace) -> int:
    reg = FeatureRegistry.from_directory(Path(args.registry_dir))
    plan = {
        "feature_groups": len(reg.list_specs()),
        "topics": sorted({s.source_topic for s in reg.list_specs()}),
        "online_enabled": [s.name for s in reg.list_specs() if s.storage.online.enabled],
        "olap_enabled": [s.name for s in reg.list_specs() if s.storage.olap.enabled],
        "reverse_etl_targets": {
            s.name: s.reverse_etl.destination for s in reg.list_specs() if s.reverse_etl.enabled
        },
    }
    print(json.dumps(plan, indent=2, ensure_ascii=False))
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(prog="dsp-cli", description="Self-serve DSP Feature Registry CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_val = sub.add_parser("validate", help="Validate declarative YAML feature specs")
    p_val.add_argument("--registry-dir", default="registry/features")
    p_val.set_defaults(func=cmd_validate)

    p_plan = sub.add_parser("plan", help="Compile self-serve execution plan JSON")
    p_plan.add_argument("--registry-dir", default="registry/features")
    p_plan.set_defaults(func=cmd_plan)

    args = parser.parse_args()
    raise SystemExit(args.func(args))


if __name__ == "__main__":
    main()
