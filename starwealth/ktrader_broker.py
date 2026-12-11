"""Translate KTrader commands into the existing Star Wealth order safeguards.

Dollar-sized market orders are rounded down to whole shares using a validated
live book. A market order's notional check is an estimate, not an execution-price
guarantee. Routing, scheduling and the account enable switch belong to the runner.
"""
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor, wait
from contextvars import ContextVar
from decimal import Decimal, ROUND_FLOOR
import hashlib
import json
import time
from datetime import datetime

from .orders import Order, number, symbol
from .errors import OutcomeUnknown, StarWealthError
from .order_data import exact_order_row, normalize_order


SUPPORTED_ORDERS = frozenset({"MARKET_ORDER", "DELAYED_MARKET_ORDER", "LIMIT_ORDER"})
LIMIT_ORDERS = frozenset({"LIMIT_ORDER", "LIMIT_ORDER_FOK", "LIMIT_ORDER_IOC"})
SUBMISSIONS = SUPPORTED_ORDERS | LIMIT_ORDERS


def client_order_reference(command):
    reference = command.get("client_order_id")
    if isinstance(reference, str) and 0 < len(reference) <= 256 and reference == reference.strip():
        return reference
    return None


def intent_id(command):
    """Persistently identify a command across Kafka redelivery and process restarts."""
    values = [command.get("account_id"), command.get("command_id")]
    if any(not isinstance(value, str) or not value.strip() for value in values):
        raise ValueError("account_id and command_id must be nonempty strings")
    encoded = json.dumps(values, ensure_ascii=True, separators=(",", ":")).encode("ascii")
    return "ktrader:" + hashlib.sha256(encoded).hexdigest()


def decimal_value(value, label):
    # KTrader's JSON producer emits numeric values, including integral floats.
    # Convert the decimal text to avoid importing binary floating-point error.
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise ValueError(f"{label} must be a positive number")
    return number(str(value), label)


def decimal_text(value):
    return format(value, "f")


class BrokerAdapter:
    def __init__(self, client, journal, *, live=False, max_notional=None, execution_path=None, sleep=time.sleep, stop_requested=lambda: False, fok_submission_delay_seconds=0, ioc_cancel_after_seconds=1):
        self.client = client
        self.journal = journal
        self.live = live
        self.max_notional = (decimal_value(max_notional, "max_notional")
                             if max_notional is not None else None)
        self.sleep = sleep
        self.stop_requested = stop_requested
        self._risk_reads = None
        self._budget_job = ContextVar("star_budget_check",default=None)
        self.fok = None
        if execution_path is not None:
            from .fok import FokExecutor
            self.fok = FokExecutor(execution_path, submit=self._fok_submit, detail=self.order_view,
                cancel=self._cancel, resolve_submit=self._resolve_submit,
                resolve_cancel=lambda cid: self.journal.get(cid) is not None, sleep=sleep,
                acknowledged_ticket=self.journal.acknowledged_ticket,
                submission_delay_seconds=fok_submission_delay_seconds, cancel_after_seconds=ioc_cancel_after_seconds)

    def close(self):
        if getattr(self,"ticket_lane",None) is not None:
            self.ticket_lane.close()
            self.ticket_lane=None
        if self._risk_reads is not None:
            self._risk_reads.shutdown(wait=True)
            self._risk_reads = None
        if self.fok is not None:
            self.fok.close()
        if callable(getattr(type(self.client),"close_market_reads",None)):
            self.client.close_market_reads()

    def recover(self):
        if not self.live or self.fok is None:
            return []
        lane = getattr(self,"ticket_lane",None)
        if lane is None:
            return self.fok.recover_pending()
        results = []
        for pending in self.fok.pending():
            key = pending["intent_id"]
            if lane.owns(key):
                continue
            try:
                outcome = self.fok.execute(pending["command"],key)
            except OutcomeUnknown:
                results.append({"state":"unknown","order_id":pending["order_id"]})
            else:
                results.append(outcome)
                current = self.fok._row(key)
                if current["state"] == "confirmed":
                    lane.finish(key,terminal=True,filled=current["filled"])
        return results

    def start_ticket_lane(self, account_id):
        from .ticket_lane import TicketLane
        from .transport import Transport
        if not self.live or self.fok is None:
            return
        transport = getattr(self.client, "transport", None)
        if isinstance(transport, Transport):
            transport.start_preconnect()
        self.ticket_lane = TicketLane(self.fok.path.with_suffix(".tickets.sqlite3"),account_id,self._settle_ticket,blocked_error=OutcomeUnknown)
        self._restore_open_creates(account_id)
        for record in self.ticket_lane.pending():
            self.ticket_lane.submit(record["command"])

    def _restore_open_creates(self, account_id):
        import sqlite3
        from contextlib import closing, nullcontext
        reports = self.fok.path.with_name("ktrader-reports.sqlite3")
        reader = closing(sqlite3.connect(reports.resolve().as_uri()+"?mode=ro", uri=True)) if reports.is_file() else nullcontext(None)
        rows = self.journal.db.execute("""SELECT i.intent,i.result,a.params FROM intents i JOIN attempts a ON a.request_id=i.request_id
            WHERE i.operation='create' AND i.state='acknowledged' AND i.result IS NOT NULL""")
        with reader as db:
            for key, result, params in rows:
                ticket = json.loads(result).get("orderId")
                order = json.loads(params)
                if not ticket or order.get("marketCode") != "US":
                    continue
                if order.get("subAccountId") != self.client.state["account"]["subAcctId"]:
                    continue
                owner = self.ticket_lane.owner(str(ticket))
                if owner and owner[1] == "done":
                    continue
                fok = self.fok._row(key)
                if fok and fok["state"] == "confirmed" and fok["order_id"] == str(ticket):
                    if owner:
                        self.ticket_lane.finish(key, terminal=True, filled=fok["filled"])
                    continue
                last = db.execute("SELECT payload FROM report_orders WHERE account=? AND order_id=?",
                                  (account_id,str(ticket))).fetchone() if db else None
                if owner is None:
                    self.ticket_lane.register(key, str(ticket), order["stockCode"], {1:"BUY",2:"SELL"}[order["direction"]],
                                              order["quantity"], order.get("price"), resting_fill=0)
                if last:
                    self.ticket_lane.observe([json.loads(last[0])])

    def _settle_ticket(self, key):
        from contextlib import closing, ExitStack
        from .journal import Journal
        from .fok import FokExecutor
        def never_submit(*args):
            raise OutcomeUnknown("A ticket follow-up cannot submit an order")
        authorization = None
        def cancel(oid, cid):
            kwargs = {"authorization": authorization.result()} if authorization is not None else {}
            return self.client.cancel(oid, journal=journal, intent_id=cid, live=True, **kwargs)
        with ExitStack() as resources, closing(Journal(self.journal.path)) as journal, closing(FokExecutor(self.fok.path,
                submit=never_submit, detail=self.order_view,
                cancel=cancel,
                resolve_cancel=lambda cid:journal.get(cid) is not None, acknowledged_ticket=journal.acknowledged_ticket,
                cancel_uncertain=self.ticket_lane.block_ticket,clock=self.fok.clock,sleep=self.fok.sleep,
                cancel_after_seconds=self.fok.cancel_after_seconds)) as executor:
            row = executor._row(key)
            if not row or not row["order_id"]:
                raise OutcomeUnknown("Missing exact StarWealth follow-up ticket")
            if (not row["cancel_started"] and row["state"] == "submitted"
                    and callable(getattr(type(self.client), "prepare_cancel", None))):
                reads = resources.enter_context(ThreadPoolExecutor(max_workers=1, thread_name_prefix="star-cancel-auth"))
                authorization = reads.submit(self.client.prepare_cancel, row["order_id"], executor.cancel_intent_id(key))
            executor.execute(json.loads(row["command"]),key)
            row = executor._row(key)
            if row["state"] != "confirmed":
                raise OutcomeUnknown("Exact ticket remains unconfirmed")
            self.ticket_lane.finish(key,terminal=True,filled=row["filled"])

    def _handoff(self, key, ticket, expected):
        self.ticket_lane.register(key,ticket,expected["symbol"],expected["side"],
                                  expected["quantity"],expected["limit_price"])
        self.ticket_lane.submit(key)
        return {"state":"acknowledged","order_id":ticket,"completion_pending":True}

    def _with_budget(self, command, action):
        lane = getattr(self,"ticket_lane",None)
        if lane is None:
            return action()
        price,stock,side = command.get("limit_price"),command.get("symbol"),command.get("side")
        lane.await_capacity(exclusive=price is None)
        holds = lane.reservations(side, stock if side=="SELL" else None)
        if not holds:
            return action()
        if price is None and (side == "BUY" or command.get("qty_shares") is None):
            raise ValueError("An overlapping market order requires a verified spending or share limit")
        def verify():
            quantity=decimal_value(command["qty_shares"],"quantity")
            if side == "BUY":
                value=self.client.bid_ask(stock)
                if value.get("currency")!="USD" or quantity*decimal_value(price,"limit price")+sum(q*p for q,p in holds.values()) > decimal_value(value["singleCashPurchasingPower"],"cash"):
                    raise ValueError("Buy exceeds verified USD cash after outstanding reservations")
            elif side == "SELL":
                from .account_data import normalize_holdings
                fresh=normalize_holdings(self.client.holdings(),sub_account_id=self.client.state["account"]["subAcctId"])
                positions=[p for p in fresh if p["symbol"]==stock]
                if len(positions)!=1 or quantity+sum(q for q,_ in holds.values())>decimal_value(positions[0]["available_qty"],"available quantity"):
                    raise ValueError("Sell exceeds verified shares after outstanding reservations")
        if not callable(getattr(type(self.client),"ticket_market",None)):
            verify()
            return action()
        if self._risk_reads is None:
            self._risk_reads=ThreadPoolExecutor(max_workers=1,thread_name_prefix="star-budget-read")
        future=self._risk_reads.submit(verify)
        token=self._budget_job.set(future)
        try:
            return action()
        finally:
            self._budget_job.reset(token)
            wait((future,))

    def _admit(self, current_intent=None):
        if self.stop_requested():
            raise ValueError("Shutdown requested before order submission")
        self.ticket_lane.check_writable()
        if self.journal.has_unresolved_write(self.fok.db, self.ticket_lane, current_intent):
            raise ValueError("Account has an unresolved ticket; reconciliation required")

    def _resolve_submit(self, identity):
        prior = self.journal.get(identity)
        if prior is None or prior["state"] == "rejected":
            return False  # The API journal reserves before any financial write.
        return self.journal.acknowledged_order(identity)

    def _fok_submit(self, command, identity):
        from .fok import SubmissionRejected
        regular = {**command, "type": "LIMIT_ORDER", "time_in_force": "DAY", "cancel_unfilled": False}
        try:
            result = self._execute_order(regular)
        except (ValueError, StarWealthError) as exc:
            prior = self.journal.get(identity)
            if prior is None or prior["state"] == "rejected":
                raise SubmissionRejected("FOK preparation or broker submission was rejected") from exc
            raise
        return result["order_id"]

    def order_view(self, order_id):
        try:
            row = exact_order_row(self.client, order_id)
            return normalize_order(row, sub_account_id=self.client.state["account"]["subAcctId"])
        except ValueError as exc:
            raise OutcomeUnknown("Exact order detail could not confirm the requested ticket") from exc

    def _cancel(self, order_id, identity):
        lane = getattr(self,"ticket_lane",None)
        owner = lane.owner(str(order_id)) if lane is not None else None
        if owner and self.fok and self.fok._row(owner[0]) is not None:
            lane.wait_ticket(owner[0])
            row = self.fok._row(owner[0])
            if row["state"] != "confirmed":
                raise OutcomeUnknown("Exact IOC cancellation is already owned; reconcile the original ticket")
            return {"orderId":str(order_id)}
        return self.client.cancel(str(order_id), journal=self.journal, intent_id=identity, live=self.live)

    def execute(self, command):
        if not isinstance(command, dict):
            raise ValueError("Command must be a JSON object")
        if command.get("type") == "CANCEL_ORDER":
            return self.cancel_one(command)
        if command.get("type") == "CANCEL_OPEN_ORDERS":
            return self.cancel_open_orders(command)
        is_timed_cancel = command.get("type") in {"LIMIT_ORDER_IOC", "LIMIT_ORDER_FOK"} or (
            command.get("type") == "LIMIT_ORDER" and
            (command.get("time_in_force") in ("IOC", "FOK") or command.get("cancel_unfilled") is True))
        if "ioc_cancel_after_ms" in command and not is_timed_cancel:
            raise ValueError("A cancellation delay requires an IOC order")
        lane = getattr(self,"ticket_lane",None)
        def unsafe_pending():
            return self.fok and any(not lane or not lane.owns(row["intent_id"]) for row in self.fok.pending())
        if self.live and unsafe_pending():
            self.recover()
            if unsafe_pending():
                if lane:
                    raise ValueError("Account has an unresolved ticket; reconciliation required")
                raise OutcomeUnknown("An earlier FOK remains unresolved; new submissions are paused")
        if self.live and lane:
            self._admit()
        if is_timed_cancel:
            kind, tif = command.get("type"), command.get("time_in_force")
            if (tif not in (None, "DAY", "FOK", "IOC") or
                    (kind == "LIMIT_ORDER_FOK" and tif == "IOC") or
                    (kind == "LIMIT_ORDER_IOC" and tif in ("DAY", "FOK"))):
                raise ValueError("Synthetic FOK conflicts with the requested time_in_force")
            if command.get("cancel_unfilled") is not None and type(command["cancel_unfilled"]) is not bool:
                raise ValueError("cancel_unfilled must be a JSON boolean")
            # Validate every constraint other than the explicitly requested
            # synthetic FOK flags before reserving financial intent.
            self._validate_execution_options({**command, "time_in_force": "DAY", "cancel_unfilled": False})
            from .fok import expected_order
            fok_command = {**command, "type": "LIMIT_ORDER_FOK"}
            # Preserve the journal fingerprint across old and new wire spellings.
            if fok_command.get("time_in_force") == "IOC":
                fok_command["time_in_force"] = "FOK"
            expected_order(fok_command)
            if not self.live:
                result = self._execute_order({**command, "type": "LIMIT_ORDER", "time_in_force": "DAY", "cancel_unfilled": False})
                return {**result, "synthetic_fok": True}
            if self.fok is None:
                raise ValueError("Synthetic FOK requires persistent execution state")
            return self._with_budget(command, lambda:self.fok.execute(fok_command,intent_id(command),handoff=self._handoff if lane else None))
        result = self._with_budget(command,lambda:self._execute_order(command))
        if lane and self.live and result.get("order_id"):
            key = intent_id(command)
            lane.register(key, result["order_id"], result["symbol"], result["side"], result["quantity"], command.get("limit_price"))
            lane.finish(key,terminal=False,filled=0)
        return result

    def _execute_order(self, command):
        if not isinstance(command, dict):
            raise ValueError("Command must be a JSON object")
        kind = command.get("type")
        if not isinstance(kind, str) or kind not in SUPPORTED_ORDERS:
            raise ValueError("Unsupported Star Wealth command; supported orders are "
                             "MARKET_ORDER, DELAYED_MARKET_ORDER and LIMIT_ORDER")
        self._validate_execution_options(command)
        identity = intent_id(command)
        stock = command.get("symbol")
        if not isinstance(stock, str):
            raise ValueError("symbol must be a US equity symbol")
        stock = symbol(stock.strip().upper())
        side = command.get("side")
        if not isinstance(side, str) or side not in {"BUY", "SELL"}:
            raise ValueError("side must be BUY or SELL")

        has_quantity = command.get("qty_shares") is not None
        has_notional = command.get("notional_usd") is not None
        if has_quantity == has_notional:
            raise ValueError("Specify exactly one of qty_shares or notional_usd")
        quantity = decimal_value(command["qty_shares"], "qty_shares") if has_quantity else None
        if quantity is not None and quantity != quantity.to_integral_value():
            raise ValueError("Star Wealth supports whole shares only")
        if quantity is not None:
            quantity = quantity.to_integral_value()
        amount = decimal_value(command["notional_usd"], "notional_usd") if has_notional else None
        price = None
        if kind == "LIMIT_ORDER":
            if not has_quantity:
                raise ValueError("LIMIT_ORDER requires qty_shares")
            price = decimal_value(command.get("limit_price"), "limit_price")
            estimate = quantity * price
            if self.max_notional is not None and estimate > self.max_notional:
                raise ValueError("Order exceeds configured max_notional")
        elif command.get("limit_price") is not None:
            raise ValueError("Market orders must not contain limit_price")
        if amount is not None and self.max_notional is not None and amount > self.max_notional:
            raise ValueError("notional_usd exceeds configured max_notional")

        # Avoid quote/authentication traffic for an already submitted live intent.
        if self.live:
            self.journal.assert_new(identity)
        check = self.client.ticket_market() if callable(getattr(type(self.client),"ticket_market",None)) else None
        status = (check.market if check is not None else self.client.market_status()).get("status")
        sessions = {"OPEN": "regular", "PRE_OPEN": "extended", "AFTER_OPEN": "extended", "NIGHT": "overnight"}
        if status not in sessions:
            raise ValueError("Broker session is closed or unsupported")
        if kind != "LIMIT_ORDER" and status != "OPEN":
            raise ValueError("Native market orders require the regular session; send LIMIT_ORDER outside it")
        order = Order(stock, side.lower(), decimal_text(quantity or Decimal(1)),
                      kind="limit" if kind == "LIMIT_ORDER" else "market",
                      session=sessions[status], price=decimal_text(price) if price is not None else None)
        order.validate()

        if amount is not None:
            # prepare enforces realtime entitlement, tradability and a fresh,
            # two-sided book before any quantity is derived from the quote.
            one_share = self.client.prepare(order)
            per_share = number(one_share["estimated_notional"], "per-share estimate")
            quantity = (amount / per_share).to_integral_value(rounding=ROUND_FLOOR)
            if quantity < 1:
                raise ValueError("notional_usd is insufficient for one whole share")
            order = replace(order, quantity=decimal_text(quantity))
            cap = amount
        elif price is not None:
            cap = quantity * price
        elif self.max_notional is not None:
            cap = self.max_notional
        else:
            prepared = self.client.prepare(order)
            cap = number(prepared["estimated_notional"], "estimated_notional")
        if self.max_notional is not None:
            cap = min(cap, self.max_notional)

        if self.live:
            self.journal.associate(identity, command["command_id"], client_order_reference(command))
        if self.stop_requested():
            raise ValueError("Shutdown requested before order submission")
        options = {}
        if check is not None:
            options["market_check"] = check
            lane = getattr(self, "ticket_lane", None)
            if lane is not None:
                options["admit"] = lambda: self._admit(identity)
                pending = self._budget_job.get()
                if pending is not None:
                    options["verify_budget"] = pending.result
        if command.get("deadline") is not None:
            options["deadline"] = datetime.fromisoformat(command["deadline"].replace("Z", "+00:00")).timestamp()
        result = self.client.submit(order, journal=self.journal, intent_id=identity,
                                    live=self.live, max_notional=decimal_text(cap), **options)
        outcome = {
            "state": "acknowledged" if self.live else "dry_run",
            "intent_id": identity, "symbol": stock, "side": side,
            "quantity": order.quantity, "kind": order.kind, "session": order.session,
            "max_notional": decimal_text(cap),
        }
        if not self.live:
            outcome["estimated_notional"] = result["estimated_notional"]
        else:
            outcome["order_id"] = str(result["orderId"])
        # Never return broker response bodies, account identifiers or session data.
        # An acknowledged write is deliberately not described as a filled order.
        return outcome

    def cancel_one(self, command):
        intent_id(command)  # validate the command envelope before any broker access
        order_id = command.get("order_id")
        if (not isinstance(order_id, str) or not order_id or order_id != order_id.strip()
                or len(order_id) > 256 or any(ord(c) < 32 for c in order_id)):
            raise ValueError("CANCEL_ORDER requires an exact broker order_id")
        view = self.order_view(order_id)  # verifies the selected subaccount
        if command.get("symbol") and view["symbol"] != command["symbol"]:
            raise ValueError("Cancellation symbol does not match the broker order")
        terminal = {"FILLED", "CANCELED", "REJECTED", "EXPIRED"}
        if view["status"] in terminal:
            return {"state": "acknowledged", "order_id": order_id, "terminal": True}
        if not view["cancelable"]:
            raise OutcomeUnknown("Order is not currently cancellable; inspect broker reports")
        if not self.live:
            return {"state": "dry_run", "order_id": order_id}
        identity = "cancel-order:" + hashlib.sha256((command["account_id"] + "\0" + order_id).encode()).hexdigest()
        if self.journal.get(identity) is None:
            try:
                self._cancel(order_id, identity)
            except Exception:
                pass  # reconcile by reads; the write journal prevents a second send
        for delay in (0, 1, 1, 2):
            if delay:
                self.sleep(delay)
            view = self.order_view(order_id)
            if view["status"] in terminal:
                return {"state": "acknowledged", "order_id": order_id, "terminal": True}
        raise OutcomeUnknown("Cancellation remains unconfirmed; inspect broker reports")

    def cancel_open_orders(self, command):
        # Legacy scoped sweep requests must never expand into an account-wide cancel.
        if any(command.get(k) is not None for k in
               ("order_id", "order_reference", "client_order_id", "parent_id", "trading_mode", "deadline")):
            raise ValueError("Scoped cancellation requires CANCEL_ORDER with the exact broker order_id")
        self._validate_execution_options(command)
        identity = intent_id(command)
        target = command.get("symbol")
        if target is not None:
            if not isinstance(target, str):
                raise ValueError("Cancellation symbol must be a string")
            target = symbol(target.strip().upper()) if target.strip() else None
        # Complete discovery before the first cancellation, including older GTC
        # orders. Pagination errors abort without silently cancelling a subset.
        rows = self.client.order_history(from_date="2000-01-01", statuses=[10, 20, 21, 40, 60])
        candidates = []
        for row in rows:
            if str(row.get("marketCode", "")).upper() != "US":
                continue
            if target and row.get("stockCode") != target:
                continue
            view = normalize_order(row, sub_account_id=self.client.state["account"]["subAcctId"])
            if view["cancelable"]:
                candidates.append(view["order_id"])
        if not self.live:
            return {"state": "dry_run", "candidates": len(candidates)}
        confirmed, unknown = 0, 0
        for order_id in candidates:
            try:
                view = self.order_view(order_id)
                if view["status"] in {"FILLED", "CANCELED", "REJECTED", "EXPIRED"}:
                    confirmed += 1
                    continue
                if not view["cancelable"]:
                    unknown += 1
                    continue
                cancellation_id = "bulk-cancel:" + hashlib.sha256((identity + "\0" + order_id).encode()).hexdigest()
                if self.journal.get(cancellation_id) is None:
                    try:
                        self._cancel(order_id, cancellation_id)
                    except Exception:
                        # The durable write journal decides whether a send was
                        # attempted. Confirm by reads, never by a second cancel.
                        pass
                terminal = False
                for delay in (0, 1, 1, 2):
                    if delay:
                        self.sleep(delay)
                    view = self.order_view(order_id)
                    if view["status"] in {"FILLED", "CANCELED", "REJECTED", "EXPIRED"}:
                        terminal = True
                        break
                confirmed += int(terminal)
                unknown += int(not terminal)
            except Exception:
                unknown += 1
        if unknown:
            raise OutcomeUnknown(f"Bulk cancellation: {confirmed} terminal, {unknown} unresolved; inspect broker reports")
        return {"state": "acknowledged", "candidates": len(candidates), "terminal": confirmed}

    @staticmethod
    def _validate_execution_options(command):
        if command.get("cancel_unfilled") is not None and command["cancel_unfilled"] is not False:
            raise ValueError("cancel_unfilled is unsupported")
        tif = command.get("time_in_force")
        if tif is not None and tif != "DAY":
            raise ValueError("Only DAY time_in_force is supported by the Kafka adapter")
        if command.get("deadline") is not None:
            if not isinstance(command["deadline"], str):
                raise ValueError("Order deadline must be a timestamp with a timezone")
            deadline = datetime.fromisoformat(command["deadline"].replace("Z", "+00:00"))
            if deadline.utcoffset() is None or deadline.timestamp() <= time.time():
                raise ValueError("Order deadline expired or has no timezone")
