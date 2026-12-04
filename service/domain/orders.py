"""Pending refill orders and meter-switch reconciliation.

A rank delivery (``rank-refill-slots``) is an immutable recommendation receipt
and also registers one pending order identified by its client-supplied
``decision`` id.  When the catalog and reading rules switch together, every
pending order is recomputed at its *original query time* using the readings
already committed.  Only the preferred slot (``recommendations[0].id``) and its
obtainable quantity (``recommendations[0].serving_ml``) decide the outcome:

* either moved -> the order is canceled, permanently (a later switch back does
  not revive it);
* both unchanged -> the order stays pending and can be confirmed normally even
  though the referenced releases moved.

Switch and confirmation run inside the application's single write transaction
(``BEGIN IMMEDIATE``), so they are serialized and the first committer wins.
The original recommendation body is never rewritten; ranking and its basis stay
readable through the decision receipt and the order view.
"""
from ..codec import decode, encode
from ..errors import ServiceError
from . import decisions, policy, revisions

PENDING = "pending"
CONFIRMED = "confirmed"
CANCELED = "canceled"
PASSED = "passed"
STATES = {PENDING, CONFIRMED, CANCELED, PASSED}

UNCHANGED_VERDICT = "unchanged"

REASON_TOP_CHANGED = "top_changed"
REASON_AVAILABLE_CHANGED = "available_changed"
REASON_TOP_LOST = "top_lost"
REASON_OPERATOR = "operator_canceled"

MAX_NOTE = 240


def decision_id(data):
    """The order/decision identifier under any common request field name."""
    value = data.get("decision", data.get("order", data.get("order_id", data.get("decision_id"))))
    return revisions.identifier(value)


def configure(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS refill_order (
            decision TEXT PRIMARY KEY,
            key TEXT NOT NULL,
            created INTEGER NOT NULL,
            request TEXT NOT NULL,
            top TEXT NOT NULL DEFAULT '',
            top_slot TEXT,
            top_serving INTEGER,
            state TEXT NOT NULL DEFAULT 'pending',
            state_time INTEGER,
            note TEXT NOT NULL DEFAULT '',
            reason TEXT NOT NULL DEFAULT '',
            verdict TEXT NOT NULL DEFAULT '',
            recompute TEXT NOT NULL DEFAULT '',
            check_catalog_gen INTEGER,
            check_policy_gen INTEGER,
            updated_at INTEGER NOT NULL DEFAULT 0
        )
    """)
    db.execute("""
        CREATE INDEX IF NOT EXISTS refill_order_key_state
        ON refill_order(key, state, created, decision)
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS order_event (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            decision TEXT NOT NULL,
            seq INTEGER NOT NULL,
            kind TEXT NOT NULL,
            at INTEGER NOT NULL,
            detail TEXT NOT NULL DEFAULT '{}',
            UNIQUE(decision, seq)
        )
    """)


# --------------------------------------------------------------------------- #
# Ledger helpers
# --------------------------------------------------------------------------- #

def _event(db, decision, kind, at, detail=None):
    seq = db.execute("SELECT coalesce(max(seq), 0) + 1 FROM order_event WHERE decision=?",
                     (decision,)).fetchone()[0]
    db.execute("INSERT INTO order_event(decision, seq, kind, at, detail) VALUES (?,?,?,?,?)",
               (decision, seq, kind, number_or_zero(at), encode(detail or {})))
    return seq


def number_or_zero(value):
    return value if type(value) is int else 0


def get(db, decision):
    row = db.execute("SELECT * FROM refill_order WHERE decision=?",
                     (revisions.identifier(decision),)).fetchone()
    return dict(row) if row is not None else None


def events(db, decision):
    rows = db.execute(
        "SELECT seq, kind, at, detail FROM order_event WHERE decision=? ORDER BY seq",
        (revisions.identifier(decision),),
    ).fetchall()
    return [{"seq": r["seq"], "kind": r["kind"], "time": r["at"],
             "detail": decode(r["detail"].encode())} for r in rows]


def top_of(body):
    recommendations = body.get("recommendations") if isinstance(body, dict) else None
    return recommendations[0] if recommendations else None


def compare_tops(old, new):
    """Return (changed, reason) for the two preferred-tier snapshots."""
    old_id = old["id"] if isinstance(old, dict) else None
    new_id = new["id"] if isinstance(new, dict) else None
    old_qty = old["serving_ml"] if isinstance(old, dict) else None
    new_qty = new["serving_ml"] if isinstance(new, dict) else None
    if old_id != new_id:
        return True, REASON_TOP_LOST if new is None else REASON_TOP_CHANGED
    if old_qty != new_qty:
        return True, REASON_AVAILABLE_CHANGED
    return False, ""


def public_view(db, row, *, include_receipt=True):
    top = decode(row["top"].encode()) if row["top"] else None
    view = {
        "decision": row["decision"],
        "order": row["decision"],
        "key": row["key"],
        "created": row["created"],
        "state": row["state"],
        "status": row["state"],
        "state_time": row["state_time"],
        "time": row["state_time"],
        "note": row["note"],
        "reason": row["reason"],
        "verdict": row["verdict"] or None,
        "top": top,
        "top_slot": row["top_slot"],
        "top_serving_ml": row["top_serving"],
        "check": ({"catalog_generation": row["check_catalog_gen"],
                   "policy_generation": row["check_policy_gen"]}
                  if row["verdict"] == "unchanged" else None),
        "events": events(db, row["decision"]),
    }
    if include_receipt:
        # The immutable delivered recommendation: original ranking and basis.
        view["recommendation"] = decisions.read(db, row["decision"])
    return view


def register_delivery(db, request, key, when, body):
    """Register the order behind a freshly delivered recommendation."""
    decision = revisions.identifier(request["decision"])
    key = revisions.identifier(key)
    if get(db, decision) is not None:
        return get(db, decision)
    top = top_of(body)
    db.execute(
        """INSERT INTO refill_order(
               decision, key, created, request, top, top_slot, top_serving,
               state, updated_at)
           VALUES (?,?,?,?,?,?,?,?,?)""",
        (decision, key, revisions.number(when), encode(request),
         encode(top) if top is not None else "",
         top["id"] if top else None,
         top["serving_ml"] if top else None,
         PENDING, revisions.number(when)),
    )
    _event(db, decision, "registered", when,
           {"top_slot": top["id"] if top else None,
            "top_serving_ml": top["serving_ml"] if top else None,
            "count": body.get("count", len(body.get("recommendations", [])))})
    return get(db, decision)


# --------------------------------------------------------------------------- #
# Confirm / cancel
# --------------------------------------------------------------------------- #

def _require_order(db, decision):
    row = get(db, decision)
    if row is None:
        raise ServiceError(404, "order_missing",
                           "No pending refill order is bound to this decision")
    return row


def guard_closable(db, decision):
    """Used by the legacy close-decision action so cancellation wins clearly."""
    row = get(db, decision)
    if row is not None and row["state"] == CANCELED:
        raise ServiceError(409, "order_canceled",
                           f"Order {decision} was canceled: {row['reason'] or 'meter switch'}")
    return row


def stale_allowed_for_decision(db, record):
    """A switch-reconciled unchanged order may be confirmed after releases move.

    The verdict is only trusted while the active release generations are still
    the ones the reconciliation checked.
    """
    row = get(db, record["decision"])
    if row is None or row["state"] != PENDING or row["verdict"] != "unchanged":
        return False
    return (revisions.active_generation(db, "catalog", row["key"]) == row["check_catalog_gen"]
            and revisions.active_generation(db, "policy", row["key"]) == row["check_policy_gen"])


def _mirror_disposition(db, decision, when, state, note):
    existing = db.execute("SELECT state FROM disposition WHERE decision=?", (decision,)).fetchone()
    if existing is None:
        db.execute("INSERT INTO disposition(decision, decided, state, note) VALUES (?,?,?,?)",
                   (decision, when, state, note))
    elif existing["state"] != state:
        # The order ledger is the lifecycle authority for switch orders; keep
        # the legacy read model coherent without overwriting a terminal row.
        db.execute("UPDATE disposition SET state=?, note=? WHERE decision=?",
                   (state, note, decision))


def confirm(db, data):
    decision = decision_id(data)
    row = _require_order(db, decision)
    when = revisions.number(data.get("time", row["created"]), row["created"])
    note = data.get("note", "")
    if not isinstance(note, str) or len(note) > MAX_NOTE:
        raise ValueError(f"Provide a note no longer than {MAX_NOTE} characters")

    if row["state"] == CANCELED:
        raise ServiceError(409, "order_canceled",
                           f"Order {decision} was canceled by meter-switch reconciliation"
                           + (f": {row['reason']}" if row["reason"] else ""))
    if row["state"] == CONFIRMED:
        view = public_view(db, row)
        view.update({"confirmed": False, "replayed_state": True})
        return view
    if row["state"] in {PASSED}:
        raise ServiceError(409, "order_closed", f"Order {decision} was already passed")

    cursor = db.execute(
        "UPDATE refill_order SET state=?, state_time=?, note=?, updated_at=? "
        "WHERE decision=? AND state=?",
        (CONFIRMED, when, note, when, decision, PENDING),
    )
    if cursor.rowcount != 1:  # pragma: no cover - serialized by BEGIN IMMEDIATE
        row = _require_order(db, decision)
        if row["state"] == CANCELED:
            raise ServiceError(409, "order_canceled", "Order was canceled before confirmation")
        return confirm(db, data)
    _mirror_disposition(db, decision, when, "reserved", note)
    _event(db, decision, CONFIRMED, when, {"note": note})
    row = get(db, decision)
    view = public_view(db, row)
    view.update({"confirmed": True})
    return view


def cancel(db, data, reason=REASON_OPERATOR, kind=CANCELED):
    decision = decision_id(data)
    row = _require_order(db, decision)
    when = revisions.number(data.get("time", row["created"]))
    note = data.get("note", "")
    if not isinstance(note, str) or len(note) > MAX_NOTE:
        raise ValueError(f"Provide a note no longer than {MAX_NOTE} characters")
    reason_text = str(data.get("reason") or reason or REASON_OPERATOR)[:200]

    if row["state"] == CANCELED:
        view = public_view(db, row)
        view.update({"canceled": False})
        return view
    if row["state"] in {CONFIRMED, PASSED}:
        raise ServiceError(409, "order_closed",
                           f"Order {decision} is already {row['state']} and cannot be canceled")

    cursor = db.execute(
        "UPDATE refill_order SET state=?, state_time=?, note=?, reason=?, verdict=?, "
        "updated_at=? WHERE decision=? AND state=?",
        (CANCELED, when, note, reason_text, CANCELED, when, decision, PENDING),
    )
    if cursor.rowcount != 1:  # pragma: no cover
        row = _require_order(db, decision)
        if row["state"] == CANCELED:
            return cancel(db, data, reason, kind)
        raise ServiceError(409, "order_closed", f"Order {decision} changed state concurrently")
    _mirror_disposition(db, decision, when, CANCELED, note or reason_text)
    _event(db, decision, CANCELED, when, {"reason": reason_text})
    row = get(db, decision)
    view = public_view(db, row)
    view.update({"canceled": True})
    return view


def inspect(db, data):
    decision = decision_id(data)
    row = _require_order(db, decision)
    return public_view(db, row)


def list_orders(db, data):
    key = revisions.identifier(data["key"])
    since = revisions.number(data.get("since", 0))
    limit = revisions.number(data.get("limit", 20), 1, 100)
    state = data.get("state")
    sql = ("SELECT decision, key, created, state, state_time, reason, verdict, "
           "top_slot, top_serving FROM refill_order WHERE key=? AND created>=?")
    params = [key, since]
    if state is not None:
        if state not in STATES:
            raise ValueError("Unknown order state")
        sql += " AND state=?"
        params.append(state)
    sql += " ORDER BY created DESC, decision DESC LIMIT ?"
    params.append(limit)
    rows = [dict(r) for r in db.execute(sql, params)]
    for row in rows:
        row["top_serving_ml"] = row.pop("top_serving")
    totals = {r["state"]: r["total"] for r in db.execute(
        "SELECT state, count(*) AS total FROM refill_order WHERE key=? GROUP BY state", (key,))}
    return {"key": key, "orders": rows, "counts": totals, "total": sum(totals.values())}


def sync_from_disposition(db, result):
    """Reflect a legacy ``close-decision`` disposition into the order ledger."""
    disposition = result.get("disposition") or {}
    decision = result.get("decision")
    if not decision or not disposition:
        return None
    row = get(db, decision)
    if row is None or row["state"] != PENDING:
        return row
    state = disposition.get("state")
    when = disposition.get("time") or row["created"]
    note = disposition.get("note", "")
    if state == "reserved":
        new_state = CONFIRMED
    elif state == "passed":
        new_state = PASSED
    else:
        new_state = state if state in STATES else PENDING
    if new_state == PENDING:
        return row
    db.execute("UPDATE refill_order SET state=?, state_time=?, note=?, updated_at=? "
               "WHERE decision=? AND state=?",
               (new_state, when, note, when, decision, PENDING))
    _event(db, decision, new_state, when, {"via": "close-decision", "note": note})
    return get(db, decision)


# --------------------------------------------------------------------------- #
# Switch reconciliation
# --------------------------------------------------------------------------- #

def reconcile_pending(db, key, switch_time=None):
    """Recompute every pending order at its original query time under active sources.

    Must run inside the same write transaction as the catalog/policy promotion so
    the switch is atomic.  Returns a structured report used by the switch action.
    """
    key = revisions.identifier(key)
    listing = revisions.load(db, "catalog", key)
    rules = revisions.load(db, "policy", key)
    at = switch_time if type(switch_time) is int else None

    rows = db.execute(
        "SELECT * FROM refill_order WHERE key=? AND state=? ORDER BY created, decision",
        (key, PENDING),
    ).fetchall()

    canceled = []
    unchanged = []
    order_summaries = []
    for raw in rows:
        row = dict(raw)
        request = decode(row["request"].encode())
        # The original query time is the order's created timestamp; readings with
        # later event times stay excluded by the point-in-time window.
        body = policy.compute(db, listing, rules, row["created"], request)
        new_top = top_of(body)
        old_top = decode(row["top"].encode()) if row["top"] else None
        changed, reason = compare_tops(old_top, new_top)
        recompute = {
            "as_of": row["created"], "contract": body.get("contract"),
            "top": new_top, "suppressed": body.get("suppressed"),
            "catalog_generation": listing.generation,
            "policy_generation": rules.generation,
        }
        summary = {
            "decision": row["decision"], "order": row["decision"],
            "created": row["created"],
            "old_top": old_top, "new_top": new_top,
            "before": old_top, "after": new_top,
            "top_changed": bool(old_top is not None and new_top is not None
                                and old_top["id"] != new_top["id"])
            or (old_top is None) != (new_top is None),
            "available_changed": bool(old_top is not None and new_top is not None
                                     and old_top["id"] == new_top["id"]
                                     and old_top["serving_ml"] != new_top["serving_ml"]),
            "reason": reason if changed else "unchanged",
            "canceled": changed,
        }
        order_summaries.append(summary)
        event_at = at if at is not None else row["created"]
        if changed:
            db.execute(
                """UPDATE refill_order SET state=?, state_time=?, reason=?, verdict=?,
                       recompute=?, check_catalog_gen=?, check_policy_gen=?, updated_at=?
                   WHERE decision=? AND state=?""",
                (CANCELED, event_at, reason, CANCELED, encode(recompute),
                 listing.generation, rules.generation, event_at,
                 row["decision"], PENDING),
            )
            _mirror_disposition(db, row["decision"], event_at, CANCELED, reason)
            _event(db, row["decision"], CANCELED, event_at,
                  {"reason": reason, "old_top": old_top, "new_top": new_top})
            canceled.append(summary)
        else:
            db.execute(
                """UPDATE refill_order SET verdict=?, recompute=?,
                       check_catalog_gen=?, check_policy_gen=?, updated_at=?
                   WHERE decision=? AND state=?""",
                (UNCHANGED_VERDICT, encode(recompute), listing.generation,
                 rules.generation, event_at, row["decision"], PENDING),
            )
            _event(db, row["decision"], "rechecked", event_at,
                   {"top_slot": (new_top or {}).get("id"),
                    "top_serving_ml": (new_top or {}).get("serving_ml")})
            unchanged.append(row["decision"])

    settled = [{"decision": r["decision"], "order": r["decision"], "state": r["state"]}
               for r in db.execute(
                   "SELECT decision, state FROM refill_order WHERE key=? AND state<>? "
                   "ORDER BY decision", (key, PENDING))]
    return {
        "checked": len(rows),
        "canceled": canceled,
        "cancelled": canceled,
        "canceled_orders": [item["decision"] for item in canceled],
        "cancelled_orders": [item["decision"] for item in canceled],
        "unchanged": unchanged,
        "kept": unchanged,
        "pending": unchanged,
        "settled": settled,
        "orders": order_summaries,
        "canceled_count": len(canceled),
        "unchanged_count": len(unchanged),
        "catalog_generation": listing.generation,
        "policy_generation": rules.generation,
    }


def decision_order_enrichment(db, decision):
    """Add the order lifecycle to an inspect-decision response when present."""
    row = get(db, decision)
    if row is None:
        return None
    return public_view(db, row, include_receipt=False)
