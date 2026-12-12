from datetime import date, datetime, timedelta
import time
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from contextlib import contextmanager
from copy import deepcopy
from zoneinfo import ZoneInfo
from .auth import Auth
from .errors import AuthenticationRequired, BrokerError, USER_SESSION_ERRORS, TRADE_SESSION_ERRORS, OutcomeUnknown, ProtocolError
from .orders import Order, StaleQuoteError, build_order, symbol
from .quotes import freshness_report
from .storage import load_private, save_private
from .transport import Transport


@dataclass(frozen=True, repr=False)
class _TicketMarket:
    owner: object
    session: str
    observed: float
    market: dict


@dataclass(repr=False)
class _CancelAuthorization:
    owner: object
    ticket: str
    intent: str
    binding: tuple
    checked_at: float
    used: bool = False


class Client:
    def __init__(self, state, credentials=None, transport=None, persist=lambda: None):
        self.session_lock = threading.RLock()
        self.state = state
        self.transport = transport or Transport(state["device"])
        self.auth = Auth(state, credentials or {}, self.transport, persist)
        self._market_reads = None
        self._user_view = None
        self._view_lock = threading.Lock()
        self._trade_queue = threading.Condition()
        self._trade_owner = None
        self._waiting_cancels = 0

    def _read_user(self):
        # Market, holdings and status reads use the broker-validated user
        # session only. A trade-key renewal need not block these independent
        # reads. Revocation still follows the normal single read retry path.
        self.auth._check_gate()
        with self._view_lock:
            saved = self._user_view
            if (saved and saved.get("session")==self.state["user"].get("session")
                    and saved.get("uin")==self.state["user"].get("uin")
                    and saved.get("rndkey")==self.state["user"].get("rndkey")
                    and not self.state.get("metadata_pending") and self.auth._fresh(saved,"session")):
                return deepcopy(saved)
        with self.session_lock:
            self.auth.ensure_user()
            user = deepcopy(self.state["user"])
            with self._view_lock:
                self._user_view = user
            return deepcopy(user)

    @contextmanager
    def _trade_phase(self, *, cancel=False):
        # Renewal and writes share a rotating broker key. Allow due exact
        # cancellations between a subsequent order's preparation and send.
        thread = threading.get_ident()
        with self._trade_queue:
            nested = self._trade_owner == thread
            if not nested:
                self._waiting_cancels += int(cancel)
                try:
                    self._trade_queue.wait_for(lambda:self._trade_owner is None and (cancel or not self._waiting_cancels))
                    self._trade_owner = thread
                finally:
                    self._waiting_cancels -= int(cancel)
        try:
            with self.session_lock:
                yield
        finally:
            if not nested:
                with self._trade_queue:
                    self._trade_owner = None
                    self._trade_queue.notify_all()

    def _trade_binding(self):
        user, trade = self.state["user"], self.state.get("trade", {})
        return (self.state["account"]["subAcctId"], user.get("uin"), user.get("session"), user.get("rndkey"),
                trade.get("session2"), trade.get("rndkey"))

    def _validate_trade(self):
        self.auth.validate_trade()

    @classmethod
    def load(cls, profile, credentials=None):
        state = load_private(profile)
        secrets = load_private(credentials) if credentials else {}
        return cls(state, secrets, persist=lambda: save_private(profile, state))

    def account_params(self):
        a = self.state["account"]
        return {"uin": self.state["user"]["uin"], "clientId": a["cltId"],
                "accountId": a["acctId"], "subAccountId": a["subAcctId"]}

    def read(self, operation, params):
        if operation not in {"orders", "holdings", "assets", "asset_summary", "bid_ask", "detail", "user_info", "market_status", "quote"}:
            raise ValueError("Not a read operation")
        user = self._read_user()
        for attempt in range(2):
            try:
                return self.transport.call(operation, params, user=user)
            except BrokerError as exc:
                if exc.code not in USER_SESSION_ERRORS or attempt:
                    raise
                with self.session_lock:
                    if self.state["user"].get("session") == user.get("session"):
                        self.auth.login()
                    user = dict(self.state["user"])

    def orders(self, date=None, start=0, count=100):
        date = date or datetime.now(ZoneInfo("America/New_York")).date().isoformat()
        return self.read("orders", {**self.account_params(), "market": ["us"], "fromDate": date,
                     "toDate": date, "start": start, "count": count, "sortBy": "createTime", "sort": "desc"})

    def asset_summary(self):
        """Native currency cash breakdown, unlike TotalAssets' converted totals."""
        return self.read("asset_summary", self.account_params())

    def holdings(self, *, page_size=100, max_pages=1000):
        """Return every US holding, or fail if pagination cannot be verified."""
        return self._read_pages("holdings", {**self.account_params(), "market": ["us"]},
                                page_size=page_size, max_pages=max_pages)

    def order_history(self, *, lookback_days=90, from_date=None, to_date=None,
                      statuses=None, stock_code=None, page_size=100, max_pages=1000):
        """Read a complete, bounded date range; the default includes today and 89 prior days."""
        if type(lookback_days) is not int or lookback_days < 1:
            raise ValueError("lookback_days must be a positive integer")
        try:
            end = date.fromisoformat(to_date) if to_date is not None else datetime.now(ZoneInfo("America/New_York")).date()
            start = date.fromisoformat(from_date) if from_date is not None else end - timedelta(days=lookback_days - 1)
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("Order history requires valid ISO calendar dates") from exc
        if start > end:
            raise ValueError("from_date must not follow to_date")
        params = {**self.account_params(), "market": ["us"], "fromDate": start.isoformat(),
                  "toDate": end.isoformat(), "sortBy": "createTime", "sort": "asc"}
        if stock_code is not None:
            params["stockCode"] = symbol(stock_code)
        if statuses is not None:
            allowed = {10, 20, 21, 40, 50, 60, 70, 80, 90, 100}
            if (not isinstance(statuses, (list, tuple)) or not statuses
                    or any(type(value) is not int or value not in allowed for value in statuses)):
                raise ValueError("statuses must contain supported integer order states")
            params["statusArr"] = list(statuses)
        return self._read_pages("orders", params, page_size=page_size, max_pages=max_pages)

    def _read_pages(self, operation, params, *, page_size, max_pages):
        if type(page_size) is not int or not 1 <= page_size <= 100:
            raise ValueError("page_size must be between 1 and 100")
        if type(max_pages) is not int or max_pages < 1:
            raise ValueError("max_pages must be a positive integer")
        records, seen = [], set()
        expected_total = None
        for _ in range(max_pages):
            offset = len(records)
            page = self.read(operation, {**params, "start": offset, "count": page_size})
            if not isinstance(page, dict):
                raise ProtocolError("Account pagination response must be an object")
            start, count, total = (page.get(key) for key in ("start", "count", "total"))
            if any(type(value) is not int or value < 0 for value in (start, count, total)):
                raise ProtocolError("Account pagination metadata is missing or invalid")
            if start != offset or count > page_size:
                raise ProtocolError("Account pagination metadata is inconsistent")
            if expected_total is not None and total != expected_total:
                raise ProtocolError("Account records changed during pagination; refresh the snapshot")
            expected_total = total
            if "list" not in page:
                raise ProtocolError("Account page has no record list")
            batch = page["list"]
            if batch is None and total == 0:
                batch = []
            # Native endpoints echo the requested capacity in count; the public
            # OpenAPI wrapper documents count as the number actually returned.
            # Both shapes are verified. Advance and bound using actual records.
            if (not isinstance(batch, list) or count not in (page_size, len(batch))
                    or len(batch) > count or start + len(batch) > total):
                raise ProtocolError("Account page count does not match its records")
            for row in batch:
                if not isinstance(row, dict):
                    raise ProtocolError("Account page contains a malformed record")
                fields = ("orderId",) if operation == "orders" else ("marketCode", "stockCode")
                identity = tuple(row.get(key) for key in fields)
                if any(not isinstance(value, str) or not value.strip() for value in identity):
                    raise ProtocolError("Account page record identity is missing")
                if identity in seen:
                    raise ProtocolError("Account pagination repeated a record; refresh the snapshot")
                seen.add(identity)
            records.extend(batch)
            if len(records) == total:
                return records
            if not batch:
                raise ProtocolError("Account pagination stopped before returning every record")
        raise ProtocolError("Account pagination exceeded max_pages; no partial snapshot returned")

    def bid_ask(self, symbol, order_type=3, session=2, direction=1):
        params = {**self.account_params(), "marketCode": "US", "stockCode": symbol,
                  "orderType": order_type, "direction": direction}
        if session is not None:
            params["timeInForce"] = session
        return self.read("bid_ask", params)

    def quote(self, stock):
        return self.read("quote", {"code": "us" + symbol(stock), "obCount": 1})

    def market_status(self):
        return self.read("market_status", {})

    def quote_check(self, stock):
        stock = symbol(stock)
        market = self.market_status()
        return freshness_report(stock, market, self.quote(stock))

    def ticket_market(self):
        session = self._read_user().get("session")
        market = self.market_status()
        return _TicketMarket(self,session,time.monotonic(),market)

    def close_market_reads(self):
        if self._market_reads is not None:
            self._market_reads.shutdown(wait=True)
            self._market_reads = None
        if isinstance(self.transport, Transport):
            self.transport.close_preconnect()

    def prepare(self, order: Order, *, max_notional=None):
        return self._read_plan(order,max_notional)[0]

    def _read_plan(self, order: Order, max_notional):
        order.validate()
        for attempt in range(3):
            market = self.market_status()
            quote = self.quote(order.symbol)
            try:
                return build_order(order, market, quote, self.account_params(), max_notional=max_notional), market, quote
            except StaleQuoteError:
                if attempt == 2:
                    raise
                # Only refresh read-only snapshots. The five-second age limit stays in force.
                time.sleep(0.4)

    def order_detail(self, order_id):
        return self.read("detail", {**self.account_params(), "orderId": str(order_id),
            "orderSubAccountId": self.state["account"]["subAcctId"], "showFee": True})

    def submit(self, order, *, journal, intent_id, live=False, max_notional=None, deadline=None, market_check=None, admit=None, verify_budget=None):
        if not live:
            return {"dry_run": True, **self.prepare(order, max_notional=max_notional)}
        if max_notional is None:
            raise ValueError("Set max_notional for live submission")
        order.validate()
        journal.assert_new(intent_id)
        plan, market, quote, binding = self._prepare_live(order, max_notional, market_check)
        if verify_budget is not None:
            verify_budget()
        with self._trade_phase():
            if (self._trade_binding() != binding
                    or not self.auth._fresh(self.state.get("user"),"session")
                    or not self.auth._fresh(self.state.get("trade"),"session2")):
                plan,market,quote,binding = self._prepare_live(order,max_notional)
            # Validate the signed ticket's notional, session and quote again at send.
            # A slow cancel on the same session can consume the quote's freshness.
            try:
                plan = build_order(order,market,quote,self.account_params(),max_notional=max_notional)
            except StaleQuoteError:
                plan,market,quote = self._read_plan(order,max_notional)
            return self._write("create", plan["params"], journal, intent_id, admit=admit, deadline=deadline)

    def _prepare_live(self, order, max_notional, market_check=None):
        self.prepare_connections()
        for _ in range(2):
            pending = None
            if isinstance(market_check,_TicketMarket) and market_check.owner is self:
                user = self._read_user()
                if user.get("session") == market_check.session and 0<=time.monotonic()-market_check.observed<=2:
                    if self._market_reads is None:
                        self._market_reads=ThreadPoolExecutor(max_workers=1,thread_name_prefix="star-market-read")
                    pending=self._market_reads.submit(self.transport.call,"quote",
                        {"code":"us"+order.symbol,"obCount":1},user=user)
            with self._trade_phase():
                self._validate_trade()
                binding = self._trade_binding()
            prepared = None
            if pending is not None:
                try:
                    quote=pending.result()
                except BrokerError as exc:
                    if exc.code not in USER_SESSION_ERRORS:
                        raise
                else:
                    if (self.state["user"].get("session")==market_check.session and
                            0<=time.monotonic()-market_check.observed<=2 and
                            quote.get("quote",{}).get("mktStatus")==market_check.market.get("status")):
                        try:
                            plan=build_order(order,market_check.market,quote,self.account_params(),max_notional=max_notional)
                            prepared=plan,market_check.market,quote
                        except StaleQuoteError:
                            pass
            if prepared is None:
                prepared=self._read_plan(order,max_notional)
            with self.session_lock:
                if (binding == self._trade_binding() and self.auth._fresh(self.state.get("user"),"session")
                        and self.auth._fresh(self.state.get("trade"),"session2")):
                    return (*prepared, binding)
            market_check=None
        # Two consecutive cancellations can rotate the trade key between
        # validation and a read. Give waiting cancels priority, then take one
        # consistent read under the existing write lock. No create has run.
        with self._trade_phase():
            self._validate_trade()
            binding = self._trade_binding()
            prepared = self._read_plan(order, max_notional)
            if (binding == self._trade_binding() and self.auth._fresh(self.state.get("user"), "session")
                    and self.auth._fresh(self.state.get("trade"), "session2")):
                return (*prepared, binding)
        raise AuthenticationRequired("Session changed repeatedly while preparing; no order sent")

    def prepare_connections(self):
        if isinstance(self.transport, Transport):
            self.transport.prepare_connections()

    def prepare_cancel(self, order_id, intent_id):
        self.prepare_connections()
        with self._trade_phase(cancel=True):
            self._validate_trade()
            return _CancelAuthorization(self, order_id, intent_id, self._trade_binding(), time.monotonic())

    def cancel(self, order_id, *, journal, intent_id, live=False, authorization=None):
        if not isinstance(order_id, str) or not order_id.strip():
            raise ValueError("order_id required")
        params = {**self.account_params(), "orderId": order_id}
        if not live:
            return {"dry_run": True, "operation": "cancel", "params": params}
        journal.assert_new(intent_id)
        with self._trade_phase(cancel=True):
            self.auth._check_gate()
            if (isinstance(authorization, _CancelAuthorization) and authorization.owner is self
                    and not authorization.used and authorization.ticket == order_id and authorization.intent == intent_id
                    and self._trade_binding() == authorization.binding and 0 <= time.monotonic() - authorization.checked_at <= 2
                    and self.auth._fresh(self.state.get("user"), "session") and self.auth._fresh(self.state.get("trade"), "session2")):
                authorization.used = True
            else:
                self._validate_trade()
            return self._write("cancel", params, journal, intent_id)

    def _write(self, operation, params, journal, intent_id, deadline=None, admit=None):
        if admit is not None:
            admit()
        rid = journal.reserve(intent_id, operation, params)
        for attempt in range(2):
            if deadline is not None and time.time() >= deadline:
                journal.finish(intent_id, "rejected")
                raise ValueError("Order deadline expired before submission")
            try:
                result = self.transport.call(operation, params, user=self.state["user"],
                                             trade=self.state["trade"], request_id=rid)
            except BrokerError as exc:
                # A refused placement is final. Only a cancellation of an
                # existing ticket can be retried after a session denial.
                if operation == "cancel" and not attempt and exc.code in USER_SESSION_ERRORS | TRADE_SESSION_ERRORS:
                    try:
                        if exc.code in USER_SESSION_ERRORS:
                            self.auth.login()
                        self.auth.unlock()
                        self.auth.validate_trade()
                        rid = journal.retry_authenticated(intent_id, params, exc.code)
                    except Exception:
                        journal.finish(intent_id, "rejected", broker_code=exc.code)
                        raise
                    continue
                journal.finish(intent_id, "rejected", broker_code=exc.code)
                raise
            except Exception as exc:
                journal.finish(intent_id, "unknown")
                raise OutcomeUnknown("Write response is uncertain; inspect broker orders before any new attempt") from exc
            # Preserve acknowledgement, never describe it as an execution/fill.
            if not isinstance(result, dict) or not result.get("orderId"):
                journal.finish(intent_id, "unknown", result=result)
                raise OutcomeUnknown("No broker order id in acknowledgement; reconcile before retrying")
            journal.finish(intent_id, "acknowledged", result=result)
            return result
