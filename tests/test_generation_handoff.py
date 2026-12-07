"""Regression tests for the generation-switch handoff at the version-switch entry point.

Covers:
- handoff truncation keeps old-rule orders dispatchable while the new version readies;
- same-batch orders crossing the effective moment each score under their dispatch-time version;
- dispatch is gated on the posted switch receipt (concurrent switch vs. compile);
- interrupted switches replay idempotently: same receipt, version not advanced again.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from laundry_route_feats.core import LaundryFeatureError
from laundry_route_feats.dispatch_feat_builder import DispatchFeatureInput
from laundry_route_feats.laundry_feat_receipt import LaundryFeatReceiptService
from laundry_route_feats.pipeline import LaundryFeaturePipeline, load_sample_bundle
from laundry_route_feats.server import create_app

SEED_FROM = 1700000000
SEED_TO = 1800000000
SWITCH_TS = 1733400500  # new generation effective moment, inside the seed window
COMMIT_TS = 1733400400
V2_PARAMS = {"feature_bins": 12, "dry_clean_weight": 0.65, "pressing_weight": 0.35}


class TestGenerationHandoff(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmpdir.name)
        self.sample_dir = Path(__file__).resolve().parents[1] / "sample_data"
        self.pipe = LaundryFeaturePipeline(
            db_path=self.root / "handoff.sqlite3",
            state_dir=self.root / "state",
            sample_dir=self.sample_dir,
        )
        bundle = load_sample_bundle(self.sample_dir)
        self.base_orders = bundle["orders"]
        self.base_requests = self.base_orders["dispatch_requests"]

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def _orders_payload(self, request_ts: list[int]) -> dict:
        reqs = []
        for idx, ts in enumerate(request_ts):
            base = dict(self.base_requests[idx % len(self.base_requests)])
            base["request_id"] = f"REQ-HANDOFF-{idx:02d}"
            base["obs_ts"] = ts
            reqs.append(base)
        payload = dict(self.base_orders)
        payload["dispatch_requests"] = reqs
        return payload

    def _advance_v2(self, **overrides):
        args = dict(
            generation_id="gen_202612_v2",
            expected_version=1,
            effective_from=SWITCH_TS,
            effective_to=SEED_TO,
            params=dict(V2_PARAMS),
            committed_at=COMMIT_TS,
        )
        args.update(overrides)
        return self.pipe.advance_generation_and_propagate(**args)

    def _commit_v2_directly_bypassing_receipt(self) -> None:
        """Simulate a concurrent/interrupted switch: catalog commit without posted receipt."""
        self.pipe.catalog.advance_generation(
            generation_id="gen_202612_v2",
            expected_version=1,
            effective_from=SWITCH_TS,
            effective_to=SEED_TO,
            params=dict(V2_PARAMS),
            committed_at=COMMIT_TS,
        )

    @staticmethod
    def _items_by_request(out: dict) -> dict[str, dict]:
        return {item["request_id"]: item for item in out["compiled_batch"]["items"]}

    def test_handoff_truncates_previous_window_and_keeps_old_rule_cache(self) -> None:
        """//switch entry truncates the old window at the effective moment instead of retiring it."""
        self.pipe.run_dispatch_batch(use_cache=True)
        self.assertGreater(self.pipe.encoder.count_valid_cache(), 0)
        self.assertGreater(self.pipe.builder.count_valid_cache(), 0)

        res = self._advance_v2()
        self.assertEqual(res["switch_status"], "committed")
        self.assertTrue(res["advance"]["handoff_truncated"])
        self.assertEqual(res["advance"]["previous_effective_to"], SWITCH_TS)

        seed = self.pipe.catalog.find_generation("gen_202612_v1")
        self.assertEqual(seed.status, "active")
        self.assertEqual(seed.effective_to, SWITCH_TS)
        self.assertEqual(
            self.pipe.catalog.resolve_at(SWITCH_TS - 1).generation_id,
            "gen_202612_v1",
        )
        self.assertEqual(
            self.pipe.catalog.resolve_at(SWITCH_TS).generation_id,
            "gen_202612_v2",
        )

        # Old-rule cache entries stay valid: nothing was stale after the handoff.
        inv_map = {r["module_name"]: r for r in res["invalidation_records"]}
        self.assertEqual(inv_map["washer_load_encoder"]["invalidated_count"], 0)
        self.assertEqual(inv_map["dispatch_feat_builder"]["invalidated_count"], 0)
        self.assertGreater(self.pipe.encoder.count_valid_cache(), 0)
        self.assertGreater(self.pipe.builder.count_valid_cache(), 0)

    def test_cross_effective_moment_batch_scores_each_order_with_dispatch_time_version(self) -> None:
        """//same-batch orders on both sides of the effective moment use their own version."""
        self._advance_v2()
        out = self.pipe.run_dispatch_batch(
            orders_payload=self._orders_payload([1733400000, 1733400600, 1733400499, 1733400500])
        )

        self.assertEqual(out["deliverable_scope"], {"requested": 4, "delivered": 4, "deferred": 0})
        items = self._items_by_request(out)
        self.assertEqual(items["REQ-HANDOFF-00"]["generation_id"], "gen_202612_v1")
        self.assertEqual(items["REQ-HANDOFF-02"]["generation_id"], "gen_202612_v1")
        self.assertEqual(items["REQ-HANDOFF-01"]["generation_id"], "gen_202612_v2")
        self.assertEqual(items["REQ-HANDOFF-03"]["generation_id"], "gen_202612_v2")

        gens = {b["generation_id"] for b in out["compiled_batches"]}
        self.assertEqual(gens, {"gen_202612_v1", "gen_202612_v2"})
        self.assertTrue(out["batch_parity"]["invariant_passed"])

    def test_dispatch_receipt_traces_every_score_to_its_version(self) -> None:
        """//the batch receipt maps each scored request to the generation version used."""
        self._advance_v2()
        out = self.pipe.run_dispatch_batch(
            orders_payload=self._orders_payload([1733400000, 1733400600])
        )
        receipt = self.pipe.receipts.get_receipt(out["receipt"]["receipt_id"])
        usage = receipt.details["generation_usage"]
        self.assertEqual(len(usage), 2)
        by_request = {}
        for entry in usage:
            for rid in entry["request_ids"]:
                by_request[rid] = (entry["generation_id"], entry["version"])
        self.assertEqual(by_request["REQ-HANDOFF-00"], ("gen_202612_v1", 1))
        self.assertEqual(by_request["REQ-HANDOFF-01"], ("gen_202612_v2", 2))
        self.assertEqual(receipt.details["deliverable_scope"]["delivered"], 2)

        items = self._items_by_request(out)
        for rid, (gen_id, _) in by_request.items():
            self.assertEqual(items[rid]["generation_id"], gen_id)
            self.assertGreaterEqual(items[rid]["dispatch_score"], 0.0)

    def test_unposted_switch_receipt_defers_new_version_requests(self) -> None:
        """//concurrent switch without a posted receipt cannot score dispatches."""
        self._commit_v2_directly_bypassing_receipt()
        self.assertIsNone(self.pipe.receipts.get_switch_receipt("gen_202612_v2", 2))

        out = self.pipe.run_dispatch_batch(
            orders_payload=self._orders_payload([1733400000, 1733400600, 1733400499, 1733400500])
        )
        self.assertEqual(out["deliverable_scope"], {"requested": 4, "delivered": 2, "deferred": 2})

        items = self._items_by_request(out)
        self.assertEqual(set(items), {"REQ-HANDOFF-00", "REQ-HANDOFF-02"})
        self.assertEqual(items["REQ-HANDOFF-00"]["generation_id"], "gen_202612_v1")

        deferred = {d["request_id"]: d for d in out["deferred_requests"]}
        self.assertEqual(set(deferred), {"REQ-HANDOFF-01", "REQ-HANDOFF-03"})
        for entry in deferred.values():
            self.assertEqual(entry["reason_code"], "SWITCH_RECEIPT_PENDING")
            self.assertEqual(entry["generation_id"], "gen_202612_v2")
            self.assertEqual(entry["version"], 2)

        # The deferral is also auditable through the batch receipt.
        receipt = self.pipe.receipts.get_receipt(out["receipt"]["receipt_id"])
        self.assertEqual(len(receipt.details["deferred_requests"]), 2)

    def test_interrupted_switch_recovery_replays_without_advancing_version(self) -> None:
        """//retry after interruption posts the same switch receipt; version stays put."""
        self._commit_v2_directly_bypassing_receipt()
        self.assertEqual(self.pipe.catalog.get_active_generation().version, 2)

        res = self._advance_v2()
        self.assertEqual(res["switch_status"], "replayed")
        self.assertTrue(res["receipt_recreated"])
        self.assertEqual(
            res["receipt"]["receipt_id"],
            LaundryFeatReceiptService.switch_receipt_id("gen_202612_v2", 2),
        )
        self.assertTrue(res["receipt"]["details"]["recovered_after_interruption"])

        # Version was not advanced again by the retry.
        self.assertEqual(self.pipe.catalog.get_active_generation().version, 2)
        self.assertEqual(len(self.pipe.catalog.list_generations()), 2)

        # Once the receipt is posted, previously deferred orders dispatch under v2.
        out = self.pipe.run_dispatch_batch(orders_payload=self._orders_payload([1733400600]))
        self.assertEqual(out["deliverable_scope"], {"requested": 1, "delivered": 1, "deferred": 0})
        items = self._items_by_request(out)
        self.assertEqual(items["REQ-HANDOFF-00"]["generation_id"], "gen_202612_v2")

    def test_switch_retry_is_idempotent_and_returns_same_receipt(self) -> None:
        """//retrying a committed switch returns the original receipt, no version bump."""
        first = self._advance_v2()
        self.assertEqual(first["switch_status"], "committed")
        receipt_id = first["receipt"]["receipt_id"]
        self.assertEqual(receipt_id, LaundryFeatReceiptService.switch_receipt_id("gen_202612_v2", 2))

        second = self._advance_v2()
        self.assertEqual(second["switch_status"], "replayed")
        self.assertFalse(second["receipt_recreated"])
        self.assertEqual(second["receipt"]["receipt_id"], receipt_id)
        self.assertEqual(self.pipe.catalog.get_active_generation().version, 2)
        self.assertEqual(len(self.pipe.catalog.list_generations()), 2)

        # Same generation id with a different payload is a conflict, not a replay.
        with self.assertRaises(LaundryFeatureError) as ctx:
            self._advance_v2(params={"feature_bins": 99, "dry_clean_weight": 0.5, "pressing_weight": 0.5})
        self.assertEqual(ctx.exception.code, "DUPLICATE_GENERATION_ID")
        self.assertEqual(ctx.exception.status_code, 409)

    def test_compile_dispatch_items_uses_per_item_version_and_records_receipt(self) -> None:
        """//caller-supplied items compile per dispatch-time version with an audit receipt."""
        self._advance_v2()

        def _item(request_id: str, obs_ts: int) -> DispatchFeatureInput:
            return DispatchFeatureInput(
                request_id=request_id,
                plant_id="PLANT_SH_PUDONG",
                zone_id="CBD_LUJIAZUI",
                slot_bucket="morning",
                garment_tier="suit",
                obs_ts=obs_ts,
                slot_vector=(0.4, 0.6),
                dry_clean_ratio=0.5,
                pressing_ratio=0.4,
                slot_capacity_ratio=0.7,
                on_time_prior=0.9,
                calibrated_confidence=0.8,
                load_z_score=0.1,
                fallback_triggered=False,
                fallback_reason="LIVE_TELEMETRY_OK",
            )

        out = self.pipe.compile_dispatch_items(
            [_item("REQ-ITEM-OLD", 1733400000), _item("REQ-ITEM-NEW", 1733400600)],
            obs_ts=1733400000,
        )
        self.assertEqual(out["deliverable_scope"], {"requested": 2, "delivered": 2, "deferred": 0})
        items = self._items_by_request(out)
        self.assertEqual(items["REQ-ITEM-OLD"]["generation_id"], "gen_202612_v1")
        self.assertEqual(items["REQ-ITEM-NEW"]["generation_id"], "gen_202612_v2")

        receipt = self.pipe.receipts.get_receipt(out["receipt"]["receipt_id"])
        usage_gens = {tuple(sorted(u["request_ids"])): u["generation_id"] for u in receipt.details["generation_usage"]}
        self.assertEqual(usage_gens[("REQ-ITEM-OLD",)], "gen_202612_v1")
        self.assertEqual(usage_gens[("REQ-ITEM-NEW",)], "gen_202612_v2")
        # A compile receipt must not masquerade as a switch receipt.
        seed_switch = self.pipe.receipts.get_switch_receipt("gen_202612_v1", 1)
        self.assertEqual(seed_switch.details["event"], "generation_seed")

    def test_http_compile_items_defers_unposted_generation(self) -> None:
        """//HTTP items route routes through the same receipt gate."""
        self._commit_v2_directly_bypassing_receipt()
        app = create_app(db_path=self.root / "handoff.sqlite3", state_dir=self.root / "state", sample_dir=self.sample_dir)
        status, out = app.dispatch(
            "POST",
            "/api/v1/laundry/dispatch/compile",
            {
                "obs_ts": 1733400000,
                "items": [
                    {
                        "request_id": "REQ-HTTP-OLD",
                        "plant_id": "PLANT_SH_PUDONG",
                        "zone_id": "CBD_LUJIAZUI",
                        "obs_ts": 1733400000,
                        "slot_vector": [0.4, 0.6],
                        "dry_clean_ratio": 0.5,
                        "pressing_ratio": 0.4,
                        "slot_capacity_ratio": 0.7,
                        "on_time_prior": 0.9,
                    },
                    {
                        "request_id": "REQ-HTTP-NEW",
                        "plant_id": "PLANT_SH_PUDONG",
                        "zone_id": "CBD_LUJIAZUI",
                        "obs_ts": 1733400600,
                        "slot_vector": [0.4, 0.6],
                        "dry_clean_ratio": 0.5,
                        "pressing_ratio": 0.4,
                        "slot_capacity_ratio": 0.7,
                        "on_time_prior": 0.9,
                    },
                ],
            },
        )
        self.assertEqual(status, 200)
        self.assertEqual(out["deliverable_scope"], {"requested": 2, "delivered": 1, "deferred": 1})
        self.assertEqual(out["deferred_requests"][0]["reason_code"], "SWITCH_RECEIPT_PENDING")
        self.assertEqual(out["deferred_requests"][0]["request_id"], "REQ-HTTP-NEW")


if __name__ == "__main__":
    unittest.main()
