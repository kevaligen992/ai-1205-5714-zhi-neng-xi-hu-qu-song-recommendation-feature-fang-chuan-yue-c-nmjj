"""End-to-end orchestration pipeline uniting the 7 laundry route feature subpackages."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from laundry_route_feats.core import (
    DEFAULT_POLICY,
    LaundryFeatureError,
    LaundrySQLiteStore,
    load_policy_config,
    stable_config_hash,
)
from laundry_route_feats.dispatch_feat_builder import (
    BatchParityReport,
    CompiledDispatchBatch,
    DispatchFeatBuilderService,
    DispatchFeatureInput,
)
from laundry_route_feats.laundry_feat_receipt import (
    CacheInvalidationRecord,
    LaundryFeatReceiptService,
)
from laundry_route_feats.pickup_leak_guard import (
    HistoricalPickupOrder,
    PickupLeakGuardService,
)
from laundry_route_feats.plant_schema_catalog import (
    GenerationAdvanceResult,
    OperatorGenerationSpec,
    PlantSchemaCatalogService,
)
from laundry_route_feats.turnaround_drift_watch import TurnaroundDriftWatchService
from laundry_route_feats.washer_load_encoder import (
    PlantTelemetryRecord,
    WasherLoadEncoderService,
)
from laundry_route_feats.zone_history_fallback import (
    ZoneHistoricalProfile,
    ZoneHistoryFallbackService,
)


def default_sample_dir() -> Path:
    """Return the repository sample_data directory."""
    return Path(__file__).resolve().parents[2] / "sample_data"


def load_sample_bundle(sample_dir: str | Path | None = None) -> dict[str, Any]:
    """Load the three sample JSON datasets from sample_data/."""
    root = Path(sample_dir) if sample_dir is not None else default_sample_dir()
    telemetry_path = root / "wash_plant_telemetry.json"
    orders_path = root / "pickup_order_stream.json"
    profiles_path = root / "zone_historical_profiles.json"
    for p in (telemetry_path, orders_path, profiles_path):
        if not p.is_file():
            raise LaundryFeatureError(
                "SAMPLE_DATA_MISSING",
                f"Required sample dataset not found: {p}",
                status_code=404,
            )
    return {
        "telemetry": json.loads(telemetry_path.read_text(encoding="utf-8")),
        "orders": json.loads(orders_path.read_text(encoding="utf-8")),
        "profiles": json.loads(profiles_path.read_text(encoding="utf-8")),
    }


def _parse_profiles(profiles_payload: dict[str, Any]) -> dict[str, ZoneHistoricalProfile]:
    raw_zones = profiles_payload.get("zone_profiles", {})
    return {
        zone_id: ZoneHistoricalProfile.from_dict(zone_id, cfg)
        for zone_id, cfg in raw_zones.items()
    }


class LaundryFeaturePipeline:
    """Coordinates schema catalog, encoders, anti-leakage guard, drift monitor, fallback, builder, and receipts."""

    def __init__(
        self,
        *,
        db_path: str | Path | None = None,
        state_dir: str | Path | None = None,
        policy: dict[str, Any] | None = None,
        sample_dir: str | Path | None = None,
    ) -> None:
        self.policy = policy or load_policy_config()
        self.store = LaundrySQLiteStore(db_path=db_path)
        self.sample_dir = Path(sample_dir) if sample_dir is not None else default_sample_dir()

        self.catalog = PlantSchemaCatalogService(self.store, policy=self.policy)
        self.encoder = WasherLoadEncoderService(self.store, policy=self.policy)
        self.leak_guard = PickupLeakGuardService(policy=self.policy)
        self.drift_watch = TurnaroundDriftWatchService(self.store, policy=self.policy)
        self.builder = DispatchFeatBuilderService(self.store, policy=self.policy)
        self.receipts = LaundryFeatReceiptService(self.store, state_dir=state_dir)

        self.catalog.ensure_seeded()
        self._ensure_seed_switch_receipt()

    def _ensure_seed_switch_receipt(self) -> None:
        """Post the seed generation's switch receipt once so dispatch can gate on it."""
        default_cfg = self.policy.get("default_generation", {})
        seed_id = str(default_cfg.get("generation_id"))
        seed_version = int(default_cfg.get("version", 1))
        seeded = self.catalog.find_generation(seed_id)
        if seeded is None or seeded.version != seed_version:
            return
        if self.receipts.has_switch_receipt(seeded.generation_id, seeded.version):
            return
        self.receipts.record_receipt(
            generation=seeded,
            obs_ts=seeded.updated_at,
            batch_size=0,
            invalidation_records=(),
            leak_rejected_count=0,
            fallback_count=0,
            batch_parity_max_diff=0.0,
            psi_status="GENERATION_SEEDED",
            created_at=seeded.updated_at,
            receipt_id=LaundryFeatReceiptService.switch_receipt_id(seeded.generation_id, seeded.version),
            details={"event": "generation_seed"},
        )

    def _propagate_switch_invalidation(self) -> tuple[CacheInvalidationRecord, ...]:
        """Invalidate downstream cache entries not bound to any still-active generation."""
        active_gens = [g for g in self.catalog.list_generations() if g.status == "active"]
        inv_encoder = self.encoder.invalidate_cache_except(active_gens)
        inv_drift = self.drift_watch.invalidate_cache_except(active_gens)
        inv_builder = self.builder.invalidate_cache_except(active_gens)
        return (
            CacheInvalidationRecord("washer_load_encoder", inv_encoder, self.encoder.count_valid_cache()),
            CacheInvalidationRecord("turnaround_drift_watch", inv_drift, self.drift_watch.count_valid_cache()),
            CacheInvalidationRecord("dispatch_feat_builder", inv_builder, self.builder.count_valid_cache()),
        )

    def _record_switch_receipt(
        self,
        generation: OperatorGenerationSpec,
        *,
        committed_at: int,
        invalidation_records: tuple[CacheInvalidationRecord, ...],
        extra_details: dict[str, Any],
    ) -> Any:
        """Post the deterministic switch receipt that authorizes dispatch on this version."""
        details = {"event": "generation_advance"}
        details.update(extra_details)
        return self.receipts.record_receipt(
            generation=generation,
            obs_ts=committed_at,
            batch_size=0,
            invalidation_records=invalidation_records,
            leak_rejected_count=0,
            fallback_count=0,
            batch_parity_max_diff=0.0,
            psi_status="GENERATION_PROPAGATED",
            created_at=committed_at,
            receipt_id=LaundryFeatReceiptService.switch_receipt_id(generation.generation_id, generation.version),
            details=details,
        )

    @staticmethod
    def _assert_same_switch_payload(
        existing: OperatorGenerationSpec,
        *,
        effective_from: int,
        effective_to: int,
        params: dict[str, Any],
        upstream_digest: str,
    ) -> None:
        """Allow idempotent retries of the same switch; reject conflicting reuse of the id."""
        if (
            existing.effective_from != effective_from
            or existing.effective_to != effective_to
            or existing.config_hash != stable_config_hash(params)
            or existing.upstream_digest != upstream_digest
        ):
            raise LaundryFeatureError(
                "DUPLICATE_GENERATION_ID",
                f"Generation '{existing.generation_id}' already exists with a different switch payload.",
                status_code=409,
                details={"generation_id": existing.generation_id},
            )

    def _replay_switch(self, existing: OperatorGenerationSpec, *, committed_at: int) -> dict[str, Any]:
        """Return the original switch outcome without advancing the catalog version again."""
        receipt = self.receipts.get_switch_receipt(existing.generation_id, existing.version)
        receipt_recreated = False
        if receipt is None:
            # The earlier switch was interrupted before its receipt was posted: redo the
            # (idempotent) propagation and post the same deterministic receipt now.
            inv_records = self._propagate_switch_invalidation()
            previous = self.catalog.find_generation_by_version(existing.version - 1)
            receipt = self._record_switch_receipt(
                existing,
                committed_at=committed_at,
                invalidation_records=inv_records,
                extra_details={
                    "previous_generation_id": previous.generation_id if previous else None,
                    "previous_version": previous.version if previous else None,
                    "recovered_after_interruption": True,
                },
            )
            receipt_recreated = True

        advance_res = GenerationAdvanceResult(
            previous_generation_id=receipt.details.get("previous_generation_id"),
            previous_version=receipt.details.get("previous_version"),
            active_generation=existing,
            cache_invalidation_required=True,
            handoff_truncated=bool(receipt.details.get("handoff_truncated", False)),
            previous_effective_to=receipt.details.get("previous_effective_to"),
        )
        return {
            "advance": advance_res.to_dict(),
            "switch_status": "replayed",
            "receipt_recreated": receipt_recreated,
            "invalidation_records": [r.to_dict() for r in receipt.invalidation_records],
            "receipt": receipt.to_dict(),
        }

    def advance_generation_and_propagate(
        self,
        *,
        generation_id: str,
        expected_version: int,
        effective_from: int,
        effective_to: int,
        params: dict[str, Any],
        upstream_digest: str | None = None,
        committed_at: int = 1733400100,
    ) -> dict[str, Any]:
        """Advance operator generation and propagate cache invalidations across M2, M4, M6, and M7.

        The switch entry is idempotent: retrying an already-committed switch with the
        identical payload replays the stored outcome (and re-posts the missing switch
        receipt after an interruption) without advancing the catalog version again.
        """
        digest = upstream_digest or PlantSchemaCatalogService.default_upstream_digest(
            generation_id, params, committed_at
        )

        existing = self.catalog.find_generation(generation_id)
        if existing is not None:
            self._assert_same_switch_payload(
                existing,
                effective_from=effective_from,
                effective_to=effective_to,
                params=params,
                upstream_digest=digest,
            )
            return self._replay_switch(existing, committed_at=committed_at)

        try:
            advance_res: GenerationAdvanceResult = self.catalog.advance_generation(
                generation_id=generation_id,
                expected_version=expected_version,
                effective_from=effective_from,
                effective_to=effective_to,
                params=params,
                upstream_digest=digest,
                committed_at=committed_at,
            )
        except LaundryFeatureError as exc:
            if exc.code == "DUPLICATE_GENERATION_ID":
                # A concurrent switch committed the same id first; replay it when identical.
                raced = self.catalog.find_generation(generation_id)
                if raced is not None:
                    self._assert_same_switch_payload(
                        raced,
                        effective_from=effective_from,
                        effective_to=effective_to,
                        params=params,
                        upstream_digest=digest,
                    )
                    return self._replay_switch(raced, committed_at=committed_at)
            raise

        active_gen: OperatorGenerationSpec = advance_res.active_generation
        inv_records = self._propagate_switch_invalidation()
        receipt = self._record_switch_receipt(
            active_gen,
            committed_at=committed_at,
            invalidation_records=inv_records,
            extra_details={
                "previous_generation_id": advance_res.previous_generation_id,
                "previous_version": advance_res.previous_version,
                "handoff_truncated": advance_res.handoff_truncated,
                "previous_effective_to": advance_res.previous_effective_to,
            },
        )
        return {
            "advance": advance_res.to_dict(),
            "switch_status": "committed",
            "invalidation_records": [r.to_dict() for r in inv_records],
            "receipt": receipt.to_dict(),
        }

    def _resolve_deliverable_scope(
        self,
        requests: list[dict[str, Any]],
        *,
        effective_ts: int,
    ) -> tuple[list[tuple[dict[str, Any], int, OperatorGenerationSpec]], list[dict[str, Any]]]:
        """Partition dispatch requests into deliverable plans and system-deferred ones.

        Each request is bound to the operator generation effective at its own dispatch
        timestamp; a generation whose switch receipt has not been posted yet cannot
        score dispatches, so its requests are deferred instead of blocking the batch.
        """
        deliverable: list[tuple[dict[str, Any], int, OperatorGenerationSpec]] = []
        deferred: list[dict[str, Any]] = []
        posted_cache: dict[tuple[str, int], bool] = {}
        for req in requests:
            request_id = str(req.get("request_id"))
            req_ts = int(req.get("obs_ts", effective_ts))
            try:
                req_gen = self.catalog.resolve_at(req_ts)
            except LaundryFeatureError as exc:
                deferred.append(
                    {
                        "request_id": request_id,
                        "obs_ts": req_ts,
                        "reason_code": exc.code,
                        "generation_id": None,
                        "version": None,
                    }
                )
                continue
            gate_key = (req_gen.generation_id, req_gen.version)
            if gate_key not in posted_cache:
                posted_cache[gate_key] = self.receipts.has_switch_receipt(*gate_key)
            if not posted_cache[gate_key]:
                deferred.append(
                    {
                        "request_id": request_id,
                        "obs_ts": req_ts,
                        "reason_code": "SWITCH_RECEIPT_PENDING",
                        "generation_id": req_gen.generation_id,
                        "version": req_gen.version,
                    }
                )
                continue
            deliverable.append((req, req_ts, req_gen))
        return deliverable, deferred

    def _compile_plans(
        self,
        plans: list[tuple[int, OperatorGenerationSpec, DispatchFeatureInput]],
        *,
        batch_generation: OperatorGenerationSpec,
        use_cache: bool,
    ) -> tuple[CompiledDispatchBatch, list[CompiledDispatchBatch], BatchParityReport, list[dict[str, Any]]]:
        """Compile deliverable requests grouped by their effective operator generation."""
        groups: dict[str, list[tuple[int, DispatchFeatureInput]]] = {}
        gens: dict[str, OperatorGenerationSpec] = {}
        for position, gen, feature_input in plans:
            groups.setdefault(gen.generation_id, []).append((position, feature_input))
            gens[gen.generation_id] = gen

        items_by_position: dict[int, Any] = {}
        per_gen_batches: list[CompiledDispatchBatch] = []
        generation_usage: list[dict[str, Any]] = []
        parity_max = 0.0
        parity_passed = True
        padded_width = self.builder.max_slots
        for gen_id, entries in groups.items():
            gen = gens[gen_id]
            inputs = [fi for _, fi in entries]
            batch = self.builder.compile_batch(inputs, gen, use_cache=use_cache)
            parity = self.builder.verify_batch_invariance(inputs, gen)
            per_gen_batches.append(batch)
            parity_max = max(parity_max, parity.max_abs_diff)
            parity_passed = parity_passed and parity.invariant_passed
            padded_width = max(padded_width, parity.padded_slot_length)
            generation_usage.append(
                {
                    "generation_id": gen.generation_id,
                    "version": gen.version,
                    "config_hash": gen.config_hash,
                    "request_ids": [fi.request_id for fi in inputs],
                }
            )
            for (position, _), compiled in zip(entries, batch.items):
                items_by_position[position] = compiled

        ordered_items = tuple(items_by_position[p] for p in sorted(items_by_position))
        merged = CompiledDispatchBatch(
            generation_id=batch_generation.generation_id,
            config_hash=batch_generation.config_hash,
            upstream_digest=batch_generation.upstream_digest,
            batch_size=len(ordered_items),
            padded_slot_length=padded_width,
            items=ordered_items,
            diagnostics={
                "fallback_count": sum(1 for item in ordered_items if item.fallback_triggered),
                "mean_dispatch_score": (
                    sum(item.dispatch_score for item in ordered_items) / len(ordered_items)
                    if ordered_items
                    else 0.0
                ),
                "generation_count": len(per_gen_batches),
            },
        )
        parity_report = BatchParityReport(
            batch_size=len(ordered_items),
            padded_slot_length=padded_width,
            max_abs_diff=parity_max,
            tolerance=self.builder.parity_atol,
            invariant_passed=parity_passed,
        )
        return merged, per_gen_batches, parity_report, generation_usage

    def run_dispatch_batch(
        self,
        *,
        telemetry_payload: dict[str, Any] | None = None,
        orders_payload: dict[str, Any] | None = None,
        profiles_payload: dict[str, Any] | None = None,
        obs_ts: int | None = None,
        use_cache: bool = True,
    ) -> dict[str, Any]:
        """Execute the full 7-module dispatch feature compilation pipeline."""
        if telemetry_payload is None or orders_payload is None or profiles_payload is None:
            bundle = load_sample_bundle(self.sample_dir)
            telemetry_payload = telemetry_payload or bundle["telemetry"]
            orders_payload = orders_payload or bundle["orders"]
            profiles_payload = profiles_payload or bundle["profiles"]

        effective_ts = int(
            obs_ts
            if obs_ts is not None
            else orders_payload.get("obs_ts", telemetry_payload.get("obs_ts", 1733400000))
        )

        requests = list(orders_payload.get("dispatch_requests", []))
        deliverable, deferred = self._resolve_deliverable_scope(requests, effective_ts=effective_ts)

        try:
            batch_generation = self.catalog.resolve_at(effective_ts)
        except LaundryFeatureError:
            if not deliverable:
                raise
            batch_generation = deliverable[0][2]

        plant_records = [
            PlantTelemetryRecord.from_dict(item)
            for item in telemetry_payload.get("plants", [])
        ]
        needed_gens: dict[str, OperatorGenerationSpec] = {batch_generation.generation_id: batch_generation}
        for _, _, req_gen in deliverable:
            needed_gens[req_gen.generation_id] = req_gen
        encodings_by_gen = {
            gen_id: self.encoder.encode_batch(plant_records, gen, use_cache=use_cache)
            for gen_id, gen in needed_gens.items()
        }
        encoded_plants = encodings_by_gen[batch_generation.generation_id]

        raw_orders = [
            HistoricalPickupOrder.from_dict(item)
            for item in orders_payload.get("historical_orders", [])
        ]
        lookback_sec = int(orders_payload.get("lookback_sec", self.policy.get("lookback_sec", 86400)))
        oof_samples, leak_audit = self.leak_guard.audit_and_encode_oof(
            raw_orders,
            effective_ts,
            lookback_sec=lookback_sec,
        )
        causal_orders, _ = self.leak_guard.filter_causal_window(
            raw_orders,
            effective_ts,
            lookback_sec=lookback_sec,
        )

        # Build drift evaluation slices from strictly causal orders + empty/degenerate slice checks.
        zone_slice_inputs: dict[str, tuple[list[int], list[float]]] = {}
        oof_by_id = {s.order_id: s for s in oof_samples}
        for order in causal_orders:
            labels, scores = zone_slice_inputs.setdefault(order.zone_id, ([], []))
            labels.append(order.on_time)
            scores.append(oof_by_id[order.order_id].oof_on_time_rate)
        zone_slice_inputs.setdefault("CBD_EMPTY_ZONE", ([], []))

        observed_loads = [enc.weighted_plant_load for enc in encoded_plants.values()]
        drift_report = self.drift_watch.build_drift_report(
            expected_probs=profiles_payload.get("baseline_load_histogram", []),
            observed_values=observed_loads,
            bin_edges=profiles_payload.get("load_bin_edges", [0.0, 0.5, 1.0, 2.0]),
            generation=batch_generation,
            slice_inputs=zone_slice_inputs,
            obs_ts=effective_ts,
        )

        profiles = _parse_profiles(profiles_payload)
        fallback_service = ZoneHistoryFallbackService(profiles=profiles, policy=self.policy)
        cal_pairs = profiles_payload.get("calibration_validation_pairs", [])
        calibration_summary = fallback_service.verify_calibration_gain(
            [float(p["raw_logit"]) for p in cal_pairs],
            [int(p["label"]) for p in cal_pairs],
        )

        plans: list[tuple[int, OperatorGenerationSpec, DispatchFeatureInput]] = []
        fallback_decisions = []
        for position, (req, req_ts, req_gen) in enumerate(deliverable):
            plant_id = str(req["plant_id"])
            zone_id = str(req["zone_id"])
            slot_bucket = str(req["slot_bucket"])
            garment_tier = str(req["garment_tier"])
            distance_km = float(req.get("distance_km", 4.0))

            prior, _ = self.leak_guard.query_serving_prior(
                raw_orders,
                req_ts,
                zone_id=zone_id,
                slot_bucket=slot_bucket,
                garment_tier=garment_tier,
                lookback_sec=lookback_sec,
            )

            gen_encodings = encodings_by_gen[req_gen.generation_id]
            enc = gen_encodings.get(plant_id)
            raw_rec = next((r for r in plant_records if r.plant_id == plant_id), None)
            decision = fallback_service.resolve_feature_fallback(
                request_id=str(req["request_id"]),
                zone_id=zone_id,
                obs_ts=req_ts,
                telemetry_ts=enc.telemetry_ts if enc else None,
                dry_clean_ratio=enc.dry_clean_ratio if enc else None,
                pressing_ratio=enc.pressing_ratio if enc else None,
                slot_capacity_ratio=enc.slot_capacity_ratio if enc else None,
                slot_count=len(enc.slot_vector) if enc else 0,
                distance_km=distance_km,
                raw_logit=raw_rec.raw_logit if raw_rec else 0.0,
                causal_on_time_prior=prior.prior_on_time_rate,
            )
            fallback_decisions.append(decision)
            plans.append(
                (
                    position,
                    req_gen,
                    DispatchFeatureInput(
                        request_id=str(req["request_id"]),
                        plant_id=plant_id,
                        zone_id=zone_id,
                        slot_bucket=slot_bucket,
                        garment_tier=garment_tier,
                        obs_ts=req_ts,
                        slot_vector=enc.slot_vector if enc else (),
                        dry_clean_ratio=decision.resolved_dry_clean_ratio,
                        pressing_ratio=decision.resolved_pressing_ratio,
                        slot_capacity_ratio=decision.resolved_slot_capacity_ratio,
                        on_time_prior=decision.resolved_on_time_prior,
                        calibrated_confidence=decision.calibrated_confidence,
                        load_z_score=enc.load_z_score if enc else 0.0,
                        fallback_triggered=decision.fallback_triggered,
                        fallback_reason=decision.reason_code,
                    ),
                )
            )

        compiled_batch, per_gen_batches, parity_report, generation_usage = self._compile_plans(
            plans,
            batch_generation=batch_generation,
            use_cache=use_cache,
        )

        inv_records = (
            CacheInvalidationRecord("washer_load_encoder", 0, self.encoder.count_valid_cache()),
            CacheInvalidationRecord("turnaround_drift_watch", 0, self.drift_watch.count_valid_cache()),
            CacheInvalidationRecord("dispatch_feat_builder", 0, self.builder.count_valid_cache()),
        )
        fallback_count = sum(1 for d in fallback_decisions if d.fallback_triggered)
        deliverable_scope = {
            "requested": len(requests),
            "delivered": compiled_batch.batch_size,
            "deferred": len(deferred),
        }
        receipt = self.receipts.record_receipt(
            generation=batch_generation,
            obs_ts=effective_ts,
            batch_size=compiled_batch.batch_size,
            invalidation_records=inv_records,
            leak_rejected_count=leak_audit.total_rejected,
            fallback_count=fallback_count,
            batch_parity_max_diff=parity_report.max_abs_diff,
            psi_status=drift_report.psi_report.status_code,
            created_at=effective_ts,
            details={
                "event": "dispatch_batch_compile",
                "ece_improved": calibration_summary.ece_improved,
                "generation_usage": generation_usage,
                "deferred_requests": deferred,
                "deliverable_scope": deliverable_scope,
            },
        )

        return {
            "generation": batch_generation.to_dict(),
            "encoded_plants": {k: v.to_dict() for k, v in encoded_plants.items()},
            "leak_audit": leak_audit.to_dict(),
            "oof_sample_count": len(oof_samples),
            "drift_report": drift_report.to_dict(),
            "calibration_summary": calibration_summary.to_dict(),
            "fallback_decisions": [d.to_dict() for d in fallback_decisions],
            "compiled_batch": compiled_batch.to_dict(),
            "compiled_batches": [b.to_dict() for b in per_gen_batches],
            "batch_parity": parity_report.to_dict(),
            "deferred_requests": deferred,
            "deliverable_scope": deliverable_scope,
            "receipt": receipt.to_dict(),
        }

    def compile_dispatch_items(
        self,
        items: list[DispatchFeatureInput],
        *,
        obs_ts: int,
        use_cache: bool = True,
    ) -> dict[str, Any]:
        """Compile caller-supplied dispatch items under each item's effective generation."""
        deferred: list[dict[str, Any]] = []
        plans: list[tuple[int, OperatorGenerationSpec, DispatchFeatureInput]] = []
        posted_cache: dict[tuple[str, int], bool] = {}
        for position, item in enumerate(items):
            try:
                item_gen = self.catalog.resolve_at(item.obs_ts)
            except LaundryFeatureError as exc:
                deferred.append(
                    {
                        "request_id": item.request_id,
                        "obs_ts": item.obs_ts,
                        "reason_code": exc.code,
                        "generation_id": None,
                        "version": None,
                    }
                )
                continue
            gate_key = (item_gen.generation_id, item_gen.version)
            if gate_key not in posted_cache:
                posted_cache[gate_key] = self.receipts.has_switch_receipt(*gate_key)
            if not posted_cache[gate_key]:
                deferred.append(
                    {
                        "request_id": item.request_id,
                        "obs_ts": item.obs_ts,
                        "reason_code": "SWITCH_RECEIPT_PENDING",
                        "generation_id": item_gen.generation_id,
                        "version": item_gen.version,
                    }
                )
                continue
            plans.append((position, item_gen, item))

        try:
            batch_generation = self.catalog.resolve_at(obs_ts)
        except LaundryFeatureError:
            if not plans:
                raise
            batch_generation = plans[0][1]

        compiled_batch, per_gen_batches, parity_report, generation_usage = self._compile_plans(
            plans,
            batch_generation=batch_generation,
            use_cache=use_cache,
        )
        deliverable_scope = {
            "requested": len(items),
            "delivered": compiled_batch.batch_size,
            "deferred": len(deferred),
        }
        receipt = self.receipts.record_receipt(
            generation=batch_generation,
            obs_ts=obs_ts,
            batch_size=compiled_batch.batch_size,
            invalidation_records=(
                CacheInvalidationRecord("washer_load_encoder", 0, self.encoder.count_valid_cache()),
                CacheInvalidationRecord("turnaround_drift_watch", 0, self.drift_watch.count_valid_cache()),
                CacheInvalidationRecord("dispatch_feat_builder", 0, self.builder.count_valid_cache()),
            ),
            leak_rejected_count=0,
            fallback_count=sum(1 for item in compiled_batch.items if item.fallback_triggered),
            batch_parity_max_diff=parity_report.max_abs_diff,
            psi_status="NOT_EVALUATED",
            created_at=obs_ts,
            details={
                "event": "dispatch_items_compile",
                "generation_usage": generation_usage,
                "deferred_requests": deferred,
                "deliverable_scope": deliverable_scope,
            },
        )
        return {
            "compiled_batch": compiled_batch.to_dict(),
            "compiled_batches": [b.to_dict() for b in per_gen_batches],
            "batch_parity": parity_report.to_dict(),
            "deferred_requests": deferred,
            "deliverable_scope": deliverable_scope,
            "receipt": receipt.to_dict(),
        }

    def run_degraded_scenario(self) -> dict[str, Any]:
        """Run demo dispatch plus generation advance propagation to verify all trap safeguards."""
        baseline = self.run_dispatch_batch(use_cache=True)
        active = self.catalog.get_active_generation()
        next_gen_id = f"{active.generation_id}_v{active.version + 1}"
        propagation = self.advance_generation_and_propagate(
            generation_id=next_gen_id,
            expected_version=active.version,
            effective_from=active.effective_from,
            effective_to=active.effective_to,
            params={
                "feature_bins": int(active.params.get("feature_bins", 10)) + 2,
                "dry_clean_weight": 0.65,
                "pressing_weight": 0.35,
            },
            committed_at=1733400200,
        )
        recompiled = self.run_dispatch_batch(use_cache=True)
        return {
            "baseline_summary": {
                "generation_id": baseline["generation"]["generation_id"],
                "leak_rejected_count": baseline["leak_audit"]["total_rejected"],
                "fallback_count": sum(1 for d in baseline["fallback_decisions"] if d["fallback_triggered"]),
                "batch_parity_max_diff": baseline["batch_parity"]["max_abs_diff"],
                "psi_status": baseline["drift_report"]["psi_report"]["status_code"],
                "degenerate_slices": [
                    s["slice_name"]
                    for s in baseline["drift_report"]["slice_metrics"]
                    if s["status_code"] != "OK"
                ],
            },
            "propagation": propagation,
            "recompiled_generation_id": recompiled["generation"]["generation_id"],
            "recompiled_cache_hits": sum(1 for item in recompiled["compiled_batch"]["items"] if item["cache_hit"]),
        }
