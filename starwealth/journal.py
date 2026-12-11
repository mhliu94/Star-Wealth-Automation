import hashlib
import json
from pathlib import Path
import sqlite3
import time
import uuid
from .crypto import compact
from .errors import DuplicateIntent


def same_action(stored_payload, command):
    """Compare a redelivery to the original action, including legacy journal rows."""
    if command.get("type") == "CANCEL_OPEN_ORDERS":
        return False  # The original full digest must match for a legacy bulk request.
    def action_payload(value):
        return json.dumps({k: v for k, v in value.items() if k not in
                           ("parent_id", "trading_mode", "session_id", "client_order_id")},
                          sort_keys=True, separators=(",", ":"), allow_nan=False)
    return action_payload(json.loads(stored_payload)) == action_payload(command)


class Journal:
    def __init__(self, path):
        path = Path(path)
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.db = sqlite3.connect(path, timeout=10)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("""CREATE TABLE IF NOT EXISTS intents (
            intent TEXT PRIMARY KEY, digest TEXT NOT NULL, operation TEXT NOT NULL,
            request_id TEXT NOT NULL, state TEXT NOT NULL, updated REAL NOT NULL,
            result TEXT, broker_code INTEGER)""")
        self.db.execute("""CREATE TABLE IF NOT EXISTS attempts (
            intent TEXT NOT NULL, request_id TEXT PRIMARY KEY, params TEXT NOT NULL,
            created REAL NOT NULL, auth_rejection INTEGER)""")
        self.db.execute("""CREATE TABLE IF NOT EXISTS command_metadata (
            intent TEXT PRIMARY KEY, command_id TEXT NOT NULL, client_order_id TEXT)""")
        self.db.commit()

    def close(self):
        self.db.close()

    def has_unresolved_write(self, execution_db, lane, current_intent=None):
        from .fok import FokExecutor
        rows = self.db.execute("""SELECT intent,operation,state FROM intents
            WHERE state IN ('unknown','pending') AND operation IN ('create','cancel')""")
        for intent, operation, state in rows:
            if intent == current_intent and state == "pending" and self.db.execute(
                    "SELECT 1 FROM attempts WHERE intent=? AND auth_rejection IS NOT NULL LIMIT 1", (intent,)).fetchone():
                continue
            if operation == "create":
                known = execution_db.execute("SELECT state,order_id FROM fok_intents WHERE intent_id=?", (intent,)).fetchone()
                if known and known[0] == "confirmed" and known[1]:
                    continue
            else:
                attempt = self.db.execute("SELECT params FROM attempts WHERE intent=? ORDER BY created DESC LIMIT 1", (intent,)).fetchone()
                ticket = str(json.loads(attempt[0]).get("orderId", "")) if attempt else ""
                owner = lane.owner(ticket) if ticket else None
                if owner and owner[1] == "done":
                    continue
                known = execution_db.execute("SELECT intent_id,state FROM fok_intents WHERE order_id=?", (ticket,)).fetchone()
                if known and FokExecutor.cancel_intent_id(known[0]) == intent:
                    if known[1] == "confirmed" or (state == "pending" and lane.owns(known[0])):
                        continue
            return True
        return False

    def associate(self, intent, command_id, client_order_id=None):
        """Save command attribution before submission, including across a crash."""
        with self.db:
            row = self.db.execute("SELECT command_id,client_order_id FROM command_metadata WHERE intent=?", (intent,)).fetchone()
            if row and row != (command_id, client_order_id):
                raise DuplicateIntent("Intent attribution changed")
            self.db.execute("INSERT OR IGNORE INTO command_metadata VALUES (?,?,?)", (intent, command_id, client_order_id))

    def acknowledged_order(self, intent):
        ticket = self.acknowledged_ticket(intent)
        return ticket[0] if ticket else None

    def acknowledged_ticket(self, intent):
        import json
        row = self.db.execute("SELECT result,updated FROM intents WHERE intent=? AND operation='create' AND state='acknowledged'", (intent,)).fetchone()
        result = json.loads(row[0]) if row and row[0] else {}
        value = result.get("orderId") if isinstance(result, dict) else None
        return (str(value), row[1]) if value is not None else None

    def order_correlations(self):
        import json
        result = {}
        for payload, command_id, client_order_id in self.db.execute("""SELECT i.result,m.command_id,m.client_order_id
                FROM intents i JOIN command_metadata m ON i.intent=m.intent
                WHERE i.operation='create' AND i.state='acknowledged' AND i.result IS NOT NULL"""):
            identifier = json.loads(payload).get("orderId")
            if identifier is not None:
                result[str(identifier)] = {"command_id": command_id}
                if client_order_id is not None:
                    result[str(identifier)]["client_order_id"] = client_order_id
        return result

    def get(self, intent):
        row = self.db.execute("SELECT intent,operation,request_id,state,updated,result,broker_code FROM intents WHERE intent=?", (intent,)).fetchone()
        if not row:
            return None
        result = dict(zip(("intent", "operation", "request_id", "state", "updated", "result", "broker_code"), row))
        result["attempts"] = [dict(zip(("request_id", "params", "created", "auth_rejection"), attempt)) for attempt in
            self.db.execute("SELECT request_id,params,created,auth_rejection FROM attempts WHERE intent=? ORDER BY created", (intent,))]
        return result

    def assert_new(self, intent):
        if not isinstance(intent, str) or not 1 <= len(intent) <= 128:
            raise ValueError("A stable intent id (1-128 characters) is required")
        prior = self.get(intent)
        if prior:
            raise DuplicateIntent(f"Intent already recorded as {prior['state']}; inspect journal and broker orders")

    def reserve(self, intent, operation, params):
        self.assert_new(intent)
        rid = uuid.uuid4().hex
        digest = hashlib.sha256(compact(params)).hexdigest()
        try:
            with self.db:
                self.db.execute("INSERT INTO intents VALUES(?,?,?,?,?,?,?,?)",
                    (intent, digest, operation, rid, "pending", time.time(), None, None))
                self.db.execute("INSERT INTO attempts VALUES(?,?,?,?,NULL)", (intent, rid, compact(params).decode(), time.time()))
        except sqlite3.IntegrityError as exc:
            raise DuplicateIntent("Intent was claimed by another process") from exc
        return rid

    def retry_authenticated(self, intent, params, code):
        """Only used after an explicit authentication rejection, never a timeout."""
        from .errors import USER_SESSION_ERRORS, TRADE_SESSION_ERRORS
        if code not in USER_SESSION_ERRORS | TRADE_SESSION_ERRORS:
            raise ValueError("Retry requires an explicit authentication rejection")
        prior = self.get(intent)
        if not prior or prior["operation"] != "cancel":
            raise DuplicateIntent("Order placements cannot be retried")
        if prior["state"] != "pending" or len(prior["attempts"]) != 1:
            raise DuplicateIntent("Authentication retry already used")
        rid = uuid.uuid4().hex
        with self.db:
            self.db.execute("UPDATE attempts SET auth_rejection=? WHERE request_id=?", (code, prior["request_id"]))
            self.db.execute("INSERT INTO attempts VALUES(?,?,?,?,NULL)", (intent, rid, compact(params).decode(), time.time()))
            self.db.execute("UPDATE intents SET digest=?,request_id=?,updated=? WHERE intent=?",
                (hashlib.sha256(compact(params)).hexdigest(), rid, time.time(), intent))
        return rid

    def finish(self, intent, state, result=None, broker_code=None):
        with self.db:
            self.db.execute("UPDATE intents SET state=?,updated=?,result=?,broker_code=? WHERE intent=?",
                (state, time.time(), compact(result).decode() if result is not None else None, broker_code, intent))
