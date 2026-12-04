"""Tests for the supply-station meter replacement switch and order reconciliation.

Covers the feature contract from the task brief:

* both device generations are ingested; ranking uses only the active catalog;
* catalog and reading rules switch atomically; any failed publication keeps the
  old recommendation;
* pending orders are recomputed at their original query time with received
  readings; a changed preferred slot or obtainable quantity cancels the order;
* switching back never restores a canceled order;
* unchanged orders confirm normally; switch and confirm race with
  first-committer-wins semantics;
* the original ranking and its basis stay readable.
"""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import unittest

from service.application import Application
from service.domain import revisions, workflow
from service.errors import ServiceError
from service.scenario import load_steps, play


POLICY_V1 = {
    "contract": 1, "max_age": 60, "fallback_pct": 50, "uptime_grace": 0,
    "soon_minutes": 3, "window_minutes": 10, "walk_weight": 2,
}
POLICY_V2 = dict(POLICY_V1, contract=2)


def slot(sid, *, station=1, product=1, fallback=1000, walk=0, serving=100,
         begin=0, end=10000, title=None):
    return {
        "id": sid, "title": title or sid, "begin": begin, "end": end,
        "facets": {"product": product, "fallback_ml": fallback, "station": station,
                   "walk_seconds": walk, "serving_ml": serving},
    }


def reading(event, subject, value, contract, *, time=140, station=1, kind="capacity"):
    return {"event": event, "subject": subject, "kind": kind, "time": time, "value": value,
            "details": {"key": "main", "station": station, "contract": contract}}


class MeterSwitchContract(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.app = self.make_app("switch.sqlite3")

    def make_app(self, name):
        path = Path(self.directory.name) / name
        return Application(path, workflow.configure, workflow.ACTIONS, workflow.REPLAY_ACTIONS)

    def dispatch(self, action, data, request_id=None):
        result, _ = self.app.dispatch(action, data, request_id)
        return result

    def setup_v1(self, candidates, policy=None):
        self.dispatch("stage-catalog", {"key": "main", "candidates": candidates, "aliases": {}})
        self.dispatch("stage-policy", {"key": "main", "policy": policy or POLICY_V1})
        self.dispatch("publish-catalog", {"key": "main", "revision": 1, "generation": 0,
                                         "reason": "v1 catalog"})
        self.dispatch("publish-policy", {"key": "main", "revision": 1, "generation": 0,
                                         "reason": "v1 rules"})

    def stage_v2(self, candidates, policy=None):
        catalog = self.dispatch("stage-catalog",
                                {"key": "main", "candidates": candidates, "aliases": {}})
        pol = self.dispatch("stage-policy", {"key": "main", "policy": policy or POLICY_V2})
        return catalog["revision"], pol["revision"]

    def switch(self, *, cat_rev=2, pol_rev=2, cat_gen=1, pol_gen=1, time=200,
               action="switch-meter", reason="meter replacement", **extra):
        return self.dispatch(action, {
            "key": "main", "time": time, "reason": reason,
            "catalog": {"revision": cat_rev, "generation": cat_gen},
            "policy": {"revision": pol_rev, "generation": pol_gen}, **extra})

    def rank(self, decision, *, time=150, quantity=400, product=1, **extra):
        return self.dispatch("rank-refill-slots", {
            "key": "main", "decision": decision, "time": time,
            "product": product, "quantity_ml": quantity, **extra})

    def active_generations(self):
        with self.app.storage.connection() as db:
            return (revisions.active_generation(db, "catalog", "main"),
                    revisions.active_generation(db, "policy", "main"))

    def observation_count(self, subject):
        with self.app.storage.connection() as db:
            return db.execute("SELECT count(*) FROM observation WHERE subject=?",
                              (subject,)).fetchone()[0]

    # -- unchanged order ---------------------------------------------------- #

    def test_unchanged_top_and_quantity_confirm_normally_after_switch(self):
        self.setup_v1([slot("north", serving=100, fallback=1000)])
        self.dispatch("record-signal", reading("old-n", "north", 80, 1, time=140))
        original = self.rank("keep", quantity=400)
        self.assertEqual(original["recommendations"][0]["id"], "north")
        self.assertEqual(original["recommendations"][0]["serving_ml"], 400)

        self.stage_v2([slot("north", serving=200, fallback=1000)])
        self.dispatch("record-signal", reading("new-n", "north", 1000, 2, time=145))
        report = self.switch()

        self.assertEqual(report["catalog_generation"], 2)
        self.assertEqual(report["policy_generation"], 2)
        self.assertEqual(report["reconciliation"]["unchanged"], ["keep"])
        self.assertEqual(report["reconciliation"]["canceled"], [])

        order = self.dispatch("inspect-order", {"decision": "keep"})
        self.assertEqual(order["state"], "pending")
        self.assertEqual(order["verdict"], "unchanged")
        self.assertEqual(order["top_slot"], "north")
        self.assertEqual(order["top_serving_ml"], 400)
        self.assertEqual(order["check"], {"catalog_generation": 2, "policy_generation": 2})

        confirmed = self.dispatch("confirm-order", {"decision": "keep", "time": 201,
                                                    "note": "resident confirmed"})
        self.assertTrue(confirmed["confirmed"])
        self.assertEqual(confirmed["state"], "confirmed")
        again = self.dispatch("confirm-order", {"decision": "keep", "time": 202})
        self.assertFalse(again["confirmed"])

        receipt = self.dispatch("inspect-decision", {"decision": "keep"})
        self.assertEqual(receipt["disposition"]["state"], "reserved")
        self.assertEqual(receipt["order"]["state"], "confirmed")
        totals = self.dispatch("outcome-totals", {"key": "main"})
        self.assertEqual(totals["counts"], {"reserved": 1})

    # -- quantity change cancels -------------------------------------------- #

    def test_legacy_close_decision_confirms_unchanged_order(self):
        self.setup_v1([slot("north", serving=100, fallback=1000)])
        self.dispatch("record-signal", reading("old-n", "north", 80, 1, time=140))
        self.rank("legacy-keep", quantity=400)
        self.stage_v2([slot("north", serving=200, fallback=1000)])
        self.dispatch("record-signal", reading("new-n", "north", 1000, 2, time=145))
        self.switch()
        closed = self.dispatch("close-decision",
                               {"decision": "legacy-keep", "time": 201,
                                "state": "reserved", "note": "legacy verb"})
        self.assertTrue(closed["closed"])
        order = self.dispatch("inspect-order", {"decision": "legacy-keep"})
        self.assertEqual(order["state"], "confirmed")
        receipt = self.dispatch("inspect-decision", {"decision": "legacy-keep"})
        self.assertEqual(receipt["disposition"]["state"], "reserved")

    def test_legacy_close_decision_blocked_for_switch_canceled_order(self):
        self.setup_v1([slot("north", serving=100, fallback=1000)])
        self.dispatch("record-signal", reading("old-n", "north", 80, 1, time=140))
        self.rank("legacy-cancel", quantity=500, minimum_ml=100)
        self.stage_v2([slot("north", serving=200, fallback=1000)])
        self.dispatch("record-signal", reading("new-n", "north", 1000, 2, time=145))
        self.switch()
        with self.assertRaises(ServiceError) as caught:
            self.dispatch("close-decision",
                          {"decision": "legacy-cancel", "time": 201, "state": "reserved"})
        self.assertEqual((caught.exception.status, caught.exception.code),
                         (409, "order_canceled"))

    # -- quantity change cancels -------------------------------------------- #

    def test_changed_obtainable_quantity_cancels_and_blocks_confirmation(self):
        self.setup_v1([slot("north", serving=100, fallback=1000)])
        self.dispatch("record-signal", reading("old-n", "north", 80, 1, time=140))
        # Explicit low minimum keeps the slot a candidate after the step change;
        # only its obtainable quantity moves (500 -> 400).
        original = self.rank("qty-order", quantity=500, minimum_ml=100)
        self.assertEqual(original["recommendations"][0]["serving_ml"], 500)

        self.stage_v2([slot("north", serving=200, fallback=1000)])
        self.dispatch("record-signal", reading("new-n", "north", 1000, 2, time=145))
        report = self.switch()

        canceled = report["canceled"]
        self.assertEqual(len(canceled), 1)
        item = canceled[0]
        self.assertEqual(item["decision"], "qty-order")
        self.assertEqual(item["reason"], "available_changed")
        self.assertTrue(item["available_changed"])
        self.assertEqual(item["old_top"]["id"], "north")
        self.assertEqual(item["old_top"]["serving_ml"], 500)
        self.assertEqual(item["new_top"]["id"], "north")
        self.assertEqual(item["new_top"]["serving_ml"], 400)

        with self.assertRaises(ServiceError) as caught:
            self.dispatch("confirm-order", {"decision": "qty-order", "time": 201})
        self.assertEqual((caught.exception.status, caught.exception.code), (409, "order_canceled"))

        order = self.dispatch("inspect-order", {"decision": "qty-order"})
        self.assertEqual(order["state"], "canceled")
        self.assertEqual(order["reason"], "available_changed")
        # The original preferred tier and its quantity are preserved verbatim.
        self.assertEqual(order["top"]["serving_ml"], 500)
        totals = self.dispatch("outcome-totals", {"key": "main"})
        self.assertEqual(totals["counts"].get("canceled"), 1)

    # -- preferred slot change cancels -------------------------------------- #

    def test_changed_preferred_slot_cancels_even_when_quantity_matches(self):
        self.setup_v1([slot("old-meter", station=1, serving=100)])
        self.dispatch("record-signal", reading("old-m", "old-meter", 80, 1, time=140))
        original = self.rank("id-order", quantity=500)
        self.assertEqual(original["recommendations"][0]["id"], "old-meter")

        self.stage_v2([slot("new-meter", station=1, serving=100)])
        self.dispatch("record-signal", reading("new-m", "new-meter", 5000, 2, time=145))
        # An overlap reading from the old generation is still collected.
        self.dispatch("record-signal", reading("old-overlap", "old-meter", 10, 1, time=160))
        report = self.switch()

        item = report["canceled"][0]
        self.assertEqual(item["reason"], "top_changed")
        self.assertEqual(item["old_top"]["id"], "old-meter")
        self.assertEqual(item["new_top"]["id"], "new-meter")

        # After the switch the old device keeps reporting and is still stored,
        # but ranking only walks the catalog currently in use.
        late = self.dispatch("record-signal",
                             reading("old-late", "old-meter", 20, 1, time=170))
        self.assertTrue(late["inserted"])
        self.assertEqual(self.observation_count("old-meter"), 3)

        after = self.rank("after-switch", time=200, quantity=500)
        self.assertEqual([row["id"] for row in after["recommendations"]], ["new-meter"])
        diagnostics = self.dispatch("signal-diagnostics",
                                    {"kind": "capacity", "subject": "old-meter",
                                     "start": 0, "end": 1000})
        self.assertEqual(diagnostics["aggregate"]["count"], 3)

    # -- atomic failure ------------------------------------------------------ #

    def test_failed_switch_keeps_old_recommendation(self):
        self.setup_v1([slot("north", serving=100, fallback=1000)])
        self.dispatch("record-signal", reading("old-n", "north", 80, 1, time=140))
        before = self.rank("fail-order", quantity=500, minimum_ml=100)
        self.stage_v2([slot("north", serving=200, fallback=1000)])
        self.dispatch("record-signal", reading("new-n", "north", 1000, 2, time=145))

        # Policy carries a stale expected generation: the coordinated publish
        # must fail and the catalog promotion must roll back with it.
        with self.assertRaises(ServiceError) as caught:
            self.switch(pol_gen=0)
        self.assertEqual((caught.exception.status, caught.exception.code),
                         (409, "release_changed"))
        self.assertEqual(self.active_generations(), (1, 1))

        after_failure = self.rank("after-failure", quantity=500, minimum_ml=100)
        self.assertEqual(after_failure["recommendations"], before["recommendations"])
        self.assertEqual([source["generation"] for source in after_failure["sources"]], [1, 1])
        actions = [event["action"] for event in self.app.recent_actions(100)]
        self.assertNotIn("switch-meter", actions)

        # The same staged revisions can be switched once the generation is right;
        # both pending orders (the original and the post-failure probe) reconcile.
        report = self.switch()
        self.assertEqual(report["canceled_count"], 2)
        self.assertEqual({item["decision"] for item in report["canceled"]},
                         {"fail-order", "after-failure"})
        self.assertTrue(all(item["reason"] == "available_changed"
                            for item in report["canceled"]))

    def test_failed_catalog_publication_also_rolls_back(self):
        self.setup_v1([slot("north")])
        self.stage_v2([slot("north", serving=200)])
        with self.assertRaises(ServiceError) as caught:
            self.switch(cat_gen=0)
        self.assertEqual(caught.exception.code, "release_changed")
        self.assertEqual(self.active_generations(), (1, 1))

    # -- switch back never restores ----------------------------------------- #

    def test_switching_back_does_not_restore_canceled_order(self):
        self.setup_v1([slot("north", serving=100, fallback=1000)])
        self.dispatch("record-signal", reading("old-n", "north", 80, 1, time=140))
        self.rank("back-order", quantity=500)
        self.stage_v2([slot("north", serving=200, fallback=1000)])
        self.dispatch("record-signal", reading("new-n", "north", 1000, 2, time=145))
        first = self.switch(time=200)
        self.assertEqual(first["canceled"][0]["decision"], "back-order")

        # Roll both sides back to the original revisions.  The expected current
        # generation is now 2 for each namespace; promote advances to generation 3.
        back = self.dispatch("switch-meter", {
            "key": "main", "time": 300, "reason": "rollback to old meters",
            "catalog": {"revision": 1, "generation": 2},
            "policy": {"revision": 1, "generation": 2}})
        self.assertEqual((back["catalog"]["generation"], back["catalog"]["revision"]), (3, 1))
        self.assertEqual((back["policy"]["generation"], back["policy"]["revision"]), (3, 1))
        self.assertEqual(back["reconciliation"]["checked"], 0)
        self.assertIn({"decision": "back-order", "order": "back-order", "state": "canceled"},
                      back["settled"])

        order = self.dispatch("inspect-order", {"decision": "back-order"})
        self.assertEqual(order["state"], "canceled")
        kinds = [event["kind"] for event in order["events"]]
        self.assertIn("canceled", kinds)
        self.assertNotIn("confirmed", kinds)

        # The old ranking is live again for new queries, but the canceled order
        # itself is not revived.
        restored = self.rank("restored-query", time=150, quantity=500)
        self.assertEqual(restored["recommendations"][0]["id"], "north")
        self.assertEqual(restored["recommendations"][0]["serving_ml"], 500)

    # -- intake boundaries --------------------------------------------------- #

    def test_staged_only_device_reading_is_collected_then_ranked_after_switch(self):
        self.setup_v1([slot("north", station=1)])
        self.stage_v2([slot("north", station=1), slot("new-device", station=7)])
        self.dispatch("record-signal",
                      reading("staged-new", "new-device", 100, 2, time=100, station=7))

        with self.assertRaises(ServiceError) as ghost:
            self.dispatch("record-signal", reading("ghost-ev", "ghost", 1, 2, station=9))
        self.assertEqual(ghost.exception.code, "station_missing")
        with self.assertRaises(ServiceError) as wrong_station:
            self.dispatch("record-signal", reading("bad-station", "north", 10, 1,
                                                  time=100, station=9))
        self.assertEqual(wrong_station.exception.code, "station_reassigned")
        with self.assertRaises(ServiceError) as bad_unit:
            self.dispatch("record-signal", reading("bad-unit", "north", 12, 3, time=118))
        self.assertEqual(bad_unit.exception.status, 422)

        self.switch()
        ranked = self.rank("rank-staged", time=150, quantity=100, minimum_ml=100)
        self.assertEqual([row["id"] for row in ranked["recommendations"]],
                         ["new-device", "north"])

    def test_superseded_device_reading_stored_but_never_ranked(self):
        self.setup_v1([slot("old-device", station=1)])
        self.dispatch("record-signal", reading("old-d", "old-device", 80, 1, time=140))
        self.stage_v2([slot("new-device", station=1)])
        self.switch()
        self.dispatch("record-signal", reading("old-after", "old-device", 20, 1, time=170))

        ranked = self.rank("rank-new", time=200, quantity=100, minimum_ml=100)
        self.assertEqual([row["id"] for row in ranked["recommendations"]], ["new-device"])
        self.assertEqual(self.observation_count("old-device"), 2)

    # -- point-in-time recompute -------------------------------------------- #

    def test_recompute_uses_original_query_time_not_later_readings(self):
        # Unchanged world: under the new step-200 catalog, qty 400 still floors
        # to 400 with the time-145 reading.  A drastic reading with an event
        # time AFTER the original 150 query is already stored before the switch
        # but must not influence the point-in-time recomputation.
        self.setup_v1([slot("north", serving=100, fallback=1000)])
        self.dispatch("record-signal", reading("old-n", "north", 80, 1, time=140))
        self.rank("pit-order", quantity=400)
        self.stage_v2([slot("north", serving=200, fallback=1000)])
        self.dispatch("record-signal", reading("new-n", "north", 1000, 2, time=145))
        self.dispatch("record-signal", reading("future-n", "north", 1, 2, time=180))
        report = self.switch(time=200)
        self.assertEqual(report["unchanged"], ["pit-order"])
        summary = report["orders"][0]
        self.assertEqual(summary["new_top"]["serving_ml"], 400)
        self.assertEqual(summary["new_top"]["event"], "new-n")
        order = self.dispatch("inspect-order", {"decision": "pit-order"})
        self.assertEqual(order["state"], "pending")
        self.dispatch("confirm-order", {"decision": "pit-order", "time": 201})
        self.assertEqual(self.dispatch("inspect-order", {"decision": "pit-order"})["state"],
                         "confirmed")

    # -- readback ------------------------------------------------------------ #

    def test_original_rank_and_basis_always_readable(self):
        self.setup_v1([slot("north", serving=100, fallback=1000)])
        self.dispatch("record-signal", reading("old-n", "north", 80, 1, time=140))
        original = self.rank("readback", quantity=500)
        self.stage_v2([slot("north", serving=200, fallback=1000)])
        self.dispatch("record-signal", reading("new-n", "north", 1000, 2, time=145))
        self.switch()

        receipt = self.dispatch("inspect-decision", {"decision": "readback"})
        self.assertEqual(receipt["body"]["recommendations"], original["recommendations"])
        self.assertEqual(receipt["body"]["recommendations"][0]["source"], "native")
        self.assertEqual(receipt["body"]["recommendations"][0]["event"], "old-n")
        self.assertEqual([source["generation"] for source in receipt["sources"]], [1, 1])
        self.assertEqual(receipt["order"]["state"], "canceled")

        view = self.dispatch("inspect-order", {"decision": "readback"})
        self.assertEqual(view["top"]["id"], "north")
        self.assertEqual(view["top"]["capacity_ml"], 8000)
        self.assertTrue(any(event["kind"] == "canceled" for event in view["events"]))
        listed = self.dispatch("list-orders", {"key": "main"})
        self.assertEqual([item["decision"] for item in listed["orders"]], ["readback"])

    # -- concurrency --------------------------------------------------------- #

    def test_confirm_before_switch_is_the_valid_winner(self):
        self.setup_v1([slot("north", serving=100, fallback=1000)])
        self.dispatch("record-signal", reading("old-n", "north", 80, 1, time=140))
        self.rank("early-confirm", quantity=500)
        self.stage_v2([slot("north", serving=200, fallback=1000)])
        self.dispatch("record-signal", reading("new-n", "north", 1000, 2, time=145))

        confirmed = self.dispatch("confirm-order",
                                 {"decision": "early-confirm", "time": 160})
        self.assertTrue(confirmed["confirmed"])
        report = self.switch(time=200)
        self.assertEqual(report["checked"], 0)
        self.assertIn({"decision": "early-confirm", "order": "early-confirm",
                       "state": "confirmed"}, report["settled"])
        order = self.dispatch("inspect-order", {"decision": "early-confirm"})
        self.assertEqual(order["state"], "confirmed")
        receipt = self.dispatch("inspect-decision", {"decision": "early-confirm"})
        self.assertEqual(receipt["disposition"]["state"], "reserved")

    def test_concurrent_switch_and_confirm_first_committer_wins(self):
        for iteration in range(12):
            app = self.make_app(f"race-{iteration}.sqlite3")
            self._build_qty_change_world(app)
            barrier = threading.Barrier(2)
            box = {}

            def do_switch():
                barrier.wait()
                try:
                    box["switch"] = ("ok", app.dispatch("switch-meter", self._switch_payload())[0])
                except ServiceError as exc:  # pragma: no cover - switch should win lock
                    box["switch"] = ("err", exc.status, exc.code)

            def do_confirm():
                barrier.wait()
                try:
                    box["confirm"] = ("ok",
                                      app.dispatch("confirm-order",
                                                   {"decision": "race-order", "time": 201})[0])
                except ServiceError as exc:
                    box["confirm"] = ("err", exc.status, exc.code)

            with ThreadPoolExecutor(max_workers=2) as pool:
                future_switch = pool.submit(do_switch)
                future_confirm = pool.submit(do_confirm)
                future_switch.result()
                future_confirm.result()

            self.assertEqual(box["switch"][0], "ok", f"iteration {iteration}: {box}")
            order = app.dispatch("inspect-order", {"decision": "race-order"})[0]
            if box["confirm"][0] == "ok":
                self.assertEqual(order["state"], "confirmed", f"iter {iteration}: {box}")
                self.assertTrue(box["confirm"][1]["confirmed"])
            else:
                self.assertEqual(box["confirm"][1:], (409, "order_canceled"),
                                 f"iter {iteration}: {box}")
                self.assertEqual(order["state"], "canceled")
                self.assertEqual(box["switch"][1]["canceled_count"], 1)

    def test_concurrent_confirms_have_exactly_one_winner(self):
        app = self.make_app("confirm-race.sqlite3")
        self._build_plain_world(app, decision="many-confirms")
        barrier = threading.Barrier(8)
        results = []
        errors = []

        def confirm():
            barrier.wait()
            try:
                results.append(app.dispatch("confirm-order",
                                            {"decision": "many-confirms", "time": 201})[0])
            except ServiceError as exc:
                errors.append(exc.code)

        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(confirm) for _ in range(8)]
            for future in futures:
                future.result()
        self.assertEqual(errors, [])
        winners = [result for result in results if result.get("confirmed")]
        self.assertEqual(len(winners), 1)
        order = app.dispatch("inspect-order", {"decision": "many-confirms"})[0]
        self.assertEqual(order["state"], "confirmed")

    # -- alias / transport shape --------------------------------------------- #

    def test_switch_alias_accepts_flat_fields(self):
        self.setup_v1([slot("north")])
        self.stage_v2([slot("north", serving=200)])
        result = self.dispatch("switch-catalog-policy", {
            "key": "main", "time": 200, "reason": "flat fields",
            "catalog_revision": 2, "catalog_generation": 1,
            "policy_revision": 2, "policy_generation": 1})
        self.assertTrue(result["switched"])
        self.assertEqual(self.active_generations(), (2, 2))
        with self.assertRaises(ServiceError):
            self.dispatch("order-confirm", {"decision": "does-not-exist"})

    # -- documented fixture ------------------------------------------------- #

    def test_documented_meter_switch_fixture_replays(self):
        fixture = Path(__file__).resolve().parent.parent / "fixtures" / "meter-switch.json"
        steps = load_steps(fixture)
        result = play(self.app, steps)
        self.assertEqual(result["passed"], len(steps))

    # -- world builders used by races --------------------------------------- #

    def _switch_payload(self):
        return {"key": "main", "time": 200, "reason": "race switch",
                "catalog": {"revision": 2, "generation": 1},
                "policy": {"revision": 2, "generation": 1}}

    def _build_qty_change_world(self, app, decision="race-order"):
        def dispatch(action, data):
            return app.dispatch(action, data)[0]

        dispatch("stage-catalog", {"key": "main", "candidates": [slot("north", serving=100)],
                                    "aliases": {}})
        dispatch("stage-policy", {"key": "main", "policy": POLICY_V1})
        dispatch("publish-catalog", {"key": "main", "revision": 1, "generation": 0,
                                     "reason": "v1"})
        dispatch("publish-policy", {"key": "main", "revision": 1, "generation": 0,
                                     "reason": "v1"})
        dispatch("record-signal", reading("old-n", "north", 80, 1, time=140))
        dispatch("rank-refill-slots", {"key": "main", "decision": decision, "time": 150,
                                       "product": 1, "quantity_ml": 500, "minimum_ml": 100})
        dispatch("stage-catalog", {"key": "main", "candidates": [slot("north", serving=200)],
                                    "aliases": {}})
        dispatch("stage-policy", {"key": "main", "policy": POLICY_V2})
        dispatch("record-signal", reading("new-n", "north", 1000, 2, time=145))

    def _build_plain_world(self, app, decision):
        def dispatch(action, data):
            return app.dispatch(action, data)[0]

        dispatch("stage-catalog", {"key": "main", "candidates": [slot("north")], "aliases": {}})
        dispatch("stage-policy", {"key": "main", "policy": POLICY_V1})
        dispatch("publish-catalog", {"key": "main", "revision": 1, "generation": 0,
                                     "reason": "v1"})
        dispatch("publish-policy", {"key": "main", "revision": 1, "generation": 0,
                                     "reason": "v1"})
        dispatch("rank-refill-slots", {"key": "main", "decision": decision, "time": 150,
                                       "product": 1, "quantity_ml": 400})


if __name__ == "__main__":
    unittest.main()
