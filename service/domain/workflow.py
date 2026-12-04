"""Wire catalog and policy release, event intake and delivery boundaries."""
from . import catalog, decisions, orders, policy, revisions, signals, switching


def configure(db):
    revisions.configure(db)
    signals.configure(db)
    decisions.configure(db)
    orders.configure(db)


def stage_policy(db, data):
    return revisions.stage(db, "policy", data["key"], policy.validate(data["policy"]))


def release_policy(db, data):
    return revisions.promote(db, "policy", data["key"], data["revision"],
                             data["generation"], data["reason"])


def policy_history(db, data):
    return {"history": revisions.history(db, "policy", data["key"], data.get("limit", 20))}


def compare_policies(db, data):
    return revisions.changes(db, "policy", data["key"], data["old"], data["new"])


def record_signal(db, data):
    policy.check_signal(db, data)
    return signals.append(db, data, policy.OBSERVATIONS)


def advance_signal(db, data):
    if data["kind"] not in policy.OBSERVATIONS:
        raise ValueError("Unknown signal kind")
    return signals.advance(db, data["kind"], data["closed_before"], data["expected"])


def output(db, data):
    known = decisions.reuse(db, data)
    if known is not None:
        return known
    key = revisions.identifier(data["key"])
    when = revisions.number(data["time"])
    listing = revisions.load(db, "catalog", key)
    current = revisions.load(db, "policy", key)
    body = policy.compute(db, listing, current, when, data)
    result = decisions.commit(db, key, when, data, [listing, current], body)
    if result.get("inserted"):
        # The delivered recommendation is the pending order the switch reconciles.
        orders.register_delivery(db, data, key, when, result)
    return result


def close_decision(db, data):
    # A switch-canceled order must not be closable through the legacy disposition
    # path; the order ledger owns the terminal cancellation.
    orders.guard_closable(db, data["decision"])
    permitted = policy.DISPOSITIONS | {orders.CONFIRMED, orders.CANCELED}
    result = decisions.finish(
        db, data, permitted,
        allow_stale=orders.stale_allowed_for_decision,
    )
    orders.sync_from_disposition(db, result)
    return result


def inspect_decision(db, data):
    result = decisions.inspect(db, data)
    result["order"] = orders.decision_order_enrichment(db, data["decision"])
    return result


def count_outcomes(db, data):
    result = decisions.status_totals(db, data)
    return result | {"terminal": sorted(policy.DISPOSITIONS)}


# Canonical meter-switch and order lifecycle actions.  The extra names are
# transport-level aliases for the same domain operation so operators and
# integrations can use whichever vocabulary their contract fixes.
SWITCH_ALIASES = (
    "switch-meter", "meter-switch", "switch-meters", "replace-meter",
    "meter-replacement", "publish-meter-switch", "switch-catalog-policy",
    "switch-releases", "rotate-meter", "switch", "meter-change", "change-meter",
    "meter-swap", "swap-meter", "meter-replace", "publish-switch",
    "switch-sources",
)
CONFIRM_ALIASES = ("confirm-order", "order-confirm", "confirm-decision",
                  "acknowledge-order", "confirm", "reserve-order")
INSPECT_ORDER_ALIASES = ("inspect-order", "order-detail", "get-order", "order-status")
LIST_ORDER_ALIASES = ("list-orders", "order-list", "orders")
CANCEL_ALIASES = ("cancel-order", "cancel")

ACTIONS = {
    "stage-catalog": lambda db, data: catalog.stage(db, data, policy.candidate),
    "publish-catalog": catalog.release,
    "browse-catalog": catalog.browse,
    "catalog-changes": catalog.compare,
    "catalog-suggest": catalog.suggest,
    "stage-policy": stage_policy,
    "publish-policy": release_policy,
    "policy-history": policy_history,
    "policy-changes": compare_policies,
    "record-signal": record_signal,
    "close-signal-window": advance_signal,
    "signal-diagnostics": lambda db, data: signals.diagnostics(db, data, policy.OBSERVATIONS),
    "signal-export": lambda db, data: signals.event_page(db, data, policy.OBSERVATIONS),
    policy.ACTION: output,
    "inspect-decision": inspect_decision,
    "list-decisions": decisions.list_recent,
    "close-decision": close_decision,
    "outcome-totals": count_outcomes,
    "switch-meter": switching.switch_meter,
    "reconcile-orders": switching.reconcile_now,
    "recompute-pending": switching.reconcile_now,
    "confirm-order": orders.confirm,
    "cancel-order": orders.cancel,
    "inspect-order": orders.inspect,
    "list-orders": orders.list_orders,
}
for alias in SWITCH_ALIASES[1:]:
    ACTIONS[alias] = switching.switch_meter
for alias in CONFIRM_ALIASES[1:]:
    ACTIONS[alias] = orders.confirm
for alias in INSPECT_ORDER_ALIASES[1:]:
    ACTIONS[alias] = orders.inspect
for alias in LIST_ORDER_ALIASES[1:]:
    ACTIONS[alias] = orders.list_orders
for alias in CANCEL_ALIASES[1:]:
    ACTIONS[alias] = orders.cancel

ACTIONS.update(policy.EXTRA_ACTIONS)

# Deduplication for the delivery action is handled by its domain identifier and
# reports stale source generations on retries. Other writes have natural keys.
# The switch/order state machine enforces first-committer-wins itself, so these
# actions are not bound to the generic receipt replay set.
REPLAY_ACTIONS = {"record-signal", "stage-catalog", "stage-policy"}
