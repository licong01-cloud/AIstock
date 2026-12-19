"""Read-only, range-bounded comparison of frozen canonical PIT identities."""
from __future__ import annotations

from datetime import date

from backend.services.canonical_equity_pit import CanonicalPitAuthorityResolver, CanonicalPitContractError
from backend.services.canonical_pit_inference_boundary import InferencePitMode, resolve_inference_pit_identity
from backend.services.selection_center.canonical_pit_runtime import (
    CanonicalPitGenerationDriftError, SelectionPitRuntimeLease, require_compatible_canonical_pit_binding,
)

from .canonical import canonical_json_sha256


class ComparisonPitWindow:
    """Normalize a frozen rolling state only after proving its unchanged published prefix.

    All calls use the workbench's transaction-local read snapshot. The clipped
    spans are cached for that invocation, never across mutable authority states.
    """

    def __init__(self, *, rows, authority_resolver=None):
        self._rows = rows
        self._resolver = authority_resolver or CanonicalPitAuthorityResolver()
        try:
            self._current = self._resolver.resolve_live_binding()
        except CanonicalPitContractError:
            self._current = None
        self._proven = {}
        self._windows = {}

    def identity(self, saved, start: date, end: date):
        parsed = resolve_inference_pit_identity(saved, version_tag="historical")
        if parsed.mode is not InferencePitMode.ROLLING_RUNTIME or self._current is None:
            return saved
        binding = parsed.binding
        if not binding.coverage_start <= start <= end <= binding.coverage_end:
            return None
        key = canonical_json_sha256(parsed.as_dict())
        if key not in self._proven:
            try:
                require_compatible_canonical_pit_binding(
                    SelectionPitRuntimeLease.from_binding(binding), current_binding=self._current,
                    authority_resolver=self._resolver,
                )
            except CanonicalPitGenerationDriftError:
                self._proven[key] = False
            else:
                self._proven[key] = True
        if not self._proven[key]:
            # A historical revision without predecessor proof retains its exact
            # archived identity, distinct from the current semantic window.
            return saved
        window = (start, end)
        if window not in self._windows:
            spans = self._rows("""
                SELECT ts_code, greatest(eligible_start,%s) AS eligible_start,
                       least(eligible_end,%s) AS eligible_end
                FROM market.stock_universe_pit_spans
                WHERE universe_key=%s AND rule_version=%s AND eligible_start<=%s AND eligible_end>=%s
                ORDER BY ts_code,eligible_start,eligible_end
            """, (start, end, binding.universe_key, binding.rule_version, end, start))
            self._windows[window] = canonical_json_sha256(spans) if spans else None
        membership = self._windows[window]
        if membership is None:
            return None
        # Coverage and the global tail fingerprint are proof inputs, while the
        # range-limited member spans determine the comparable historical facts.
        return {"schema_version": "advisory_comparison_pit_window_v1", "start": start.isoformat(), "end": end.isoformat(),
                "authority_id": binding.authority_id, "universe_key": binding.universe_key,
                "rule_version": binding.rule_version, "rule_parameters_digest": binding.rule_parameters_digest,
                "activation_generation": binding.activation_generation, "activation_envelope_digest": binding.activation_envelope_digest,
                "expected_source_commit": binding.expected_source_commit, "membership_sha256": membership}
