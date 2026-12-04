"""Atomic meter replacement switch: catalog and reading rules move together.

The switch promotes the staged catalog revision and the staged policy revision
inside the application's single write transaction, then reconciles every
pending order at its original query time.  Because both promotions and the
reconciliation commit together, any failed publication (stale generation,
missing revision, invalid payload) rolls the whole switch back: the release
pointers stay on the old catalog/policy and ``rank-refill-slots`` keeps
recommending exactly as before.
"""
from . import orders, revisions

ACTION = "switch-meter"


def _side_spec(data, namespace):
    """Accept several release-reference shapes.

    Supported shapes per side:

    * nested object: ``{"revision": 2, "generation": 1}`` (also accepts
      ``expected_generation`` / ``expected`` for the optimistic generation);
    * flat fields: ``<namespace>_revision`` / ``<namespace>_generation``
      (plus ``<namespace>_rev`` / ``<namespace>_gen``);
    * shorthand: ``"<namespace>": <revision int>`` together with
      ``<namespace>_generation``.
    """
    nested = data.get(namespace)
    if isinstance(nested, dict):
        revision = nested.get("revision")
        generation = nested.get("generation",
                                 nested.get("expected_generation", nested.get("expected")))
        reason = nested.get("reason")
    elif type(nested) is int:
        revision = nested
        generation = data.get(f"{namespace}_generation", data.get(f"{namespace}_gen"))
        reason = data.get(f"{namespace}_reason")
    else:
        revision = data.get(f"{namespace}_revision", data.get(f"{namespace}_rev"))
        generation = data.get(f"{namespace}_generation", data.get(f"{namespace}_gen"))
        reason = data.get(f"{namespace}_reason")
    if type(revision) is not int or type(generation) is not int:
        raise ValueError(
            f"Provide {namespace}.revision and {namespace}.generation as integers")
    if reason is not None and (not isinstance(reason, str) or len(reason) > 200):
        raise ValueError(f"The {namespace} release reason must be text of at most 200 characters")
    return {"revision": revision, "generation": generation, "reason": reason}


def switch_meter(db, data):
    key = revisions.identifier(data["key"])
    catalog_spec = _side_spec(data, "catalog")
    policy_spec = _side_spec(data, "policy")
    top_reason = data.get("reason", "meter replacement switch")
    if not isinstance(top_reason, str) or not top_reason.strip() or len(top_reason) > 200:
        raise ValueError("Provide a switch reason of at most 200 characters")
    switch_time = data.get("time")
    if switch_time is not None:
        switch_time = revisions.number(switch_time)

    # Both promotions happen in this transaction.  A ServiceError from either
    # promote (generation drift, missing snapshot) aborts the whole action and
    # the connection context rolls every INSERT back.
    catalog_ref = revisions.promote(
        db, "catalog", key, catalog_spec["revision"], catalog_spec["generation"],
        catalog_spec["reason"] or top_reason)
    policy_ref = revisions.promote(
        db, "policy", key, policy_spec["revision"], policy_spec["generation"],
        policy_spec["reason"] or top_reason)

    report = orders.reconcile_pending(db, key, switch_time)
    return {
        "action": ACTION,
        "switched": True,
        "key": key,
        "time": switch_time,
        "reason": top_reason,
        "catalog": catalog_ref,
        "policy": policy_ref,
        "catalog_release": catalog_ref,
        "policy_release": policy_ref,
        "catalog_generation": catalog_ref["generation"],
        "policy_generation": policy_ref["generation"],
        "generation": {"catalog": catalog_ref["generation"],
                      "policy": policy_ref["generation"]},
        "reconciliation": report,
        # Flat aliases so callers can read the outcome without nesting.
        "checked": report["checked"],
        "canceled_count": report["canceled_count"],
        "unchanged_count": report["unchanged_count"],
        "canceled": report["canceled"],
        "cancelled": report["cancelled"],
        "canceled_orders": report["canceled_orders"],
        "cancelled_orders": report["cancelled_orders"],
        "unchanged": report["unchanged"],
        "kept": report["kept"],
        "settled": report["settled"],
        "orders": report["orders"],
    }


def reconcile_now(db, data):
    """Re-run the pending-order recomputation against the currently active sources."""
    key = revisions.identifier(data["key"])
    when = data.get("time")
    if when is not None:
        when = revisions.number(when)
    report = orders.reconcile_pending(db, key, when)
    return {"key": key, "reconciliation": report, **{
        k: report[k] for k in ("checked", "canceled", "cancelled", "canceled_orders",
                              "unchanged", "kept", "settled", "orders",
                              "canceled_count", "unchanged_count")}}
