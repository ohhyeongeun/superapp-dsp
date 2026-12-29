from __future__ import annotations

from pathlib import Path
import yaml
from dsp.models import FeatureGroupSpec


class RegistryValidationError(ValueError):
    pass


class FeatureRegistry:
    """Self-serve declarative YAML Feature Registry.

    Domain engineers add or edit YAML specs via Git PRs; CI validates schema,
    uniqueness, and SLO constraints before deployment.
    """

    def __init__(self, specs: dict[str, FeatureGroupSpec] | None = None) -> None:
        self._specs: dict[str, FeatureGroupSpec] = specs or {}

    @classmethod
    def from_directory(cls, directory: Path) -> "FeatureRegistry":
        if not directory.exists():
            raise RegistryValidationError(f"Registry directory does not exist: {directory}")

        specs: dict[str, FeatureGroupSpec] = {}
        seen_features: dict[str, str] = {}

        for yaml_file in sorted(directory.glob("*.yaml")):
            raw = yaml.safe_load(yaml_file.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise RegistryValidationError(f"Invalid YAML root in {yaml_file.name}")

            spec = FeatureGroupSpec.model_validate(raw)
            if spec.name in specs:
                raise RegistryValidationError(f"Duplicate feature group name: {spec.name}")

            for agg in spec.aggregations:
                if agg.feature_name in seen_features:
                    raise RegistryValidationError(
                        f"Duplicate feature_name '{agg.feature_name}' across "
                        f"'{seen_features[agg.feature_name]}' and '{spec.name}'"
                    )
                seen_features[agg.feature_name] = spec.name

            if spec.reverse_etl.enabled and not spec.reverse_etl.destination:
                raise RegistryValidationError(
                    f"Feature group '{spec.name}' enables reverse_etl without destination"
                )

            specs[spec.name] = spec

        return cls(specs)

    def get(self, name: str) -> FeatureGroupSpec:
        if name not in self._specs:
            raise KeyError(f"Unknown feature group: {name}")
        return self._specs[name]

    def list_specs(self) -> list[FeatureGroupSpec]:
        return list(self._specs.values())

    def match_specs_for_event(self, domain: str, event_type: str) -> list[FeatureGroupSpec]:
        return [
            spec
            for spec in self._specs.values()
            if spec.domain.value == domain and event_type in spec.event_types
        ]
