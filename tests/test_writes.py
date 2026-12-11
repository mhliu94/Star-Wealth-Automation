import pytest
from conftest import NOW
from starwealth.client import Client
from starwealth.journal import Journal
from starwealth.errors import BrokerError, DuplicateIntent, OutcomeUnknown


@pytest.mark.parametrize("failure", [TimeoutError(), ConnectionResetError(), ValueError("bad response")])
def test_uncertain_write_is_never_resent(tmp_path, state, failure):
    class Transport:
        count = 0
        def call(self, *args, **kwargs):
            self.count += 1
            raise failure
    transport=Transport(); state["trade"]={}
    client=Client(state,transport=transport); journal=Journal(tmp_path/"journal.db")
    try:
        with pytest.raises(OutcomeUnknown):
            client._write("create", {"stockCode":"AAPL"}, journal, "intent-1")
        assert journal.get("intent-1")["state"] == "unknown"
        with pytest.raises(DuplicateIntent):
            client._write("create", {"stockCode":"AAPL"}, journal, "intent-1")
        assert transport.count == 1
    finally: journal.close()


def test_pending_intent_survives_restart(tmp_path):
    path=tmp_path/"journal.db"
    journal=Journal(path); journal.reserve("one","create",{}); journal.close()
    reopened=Journal(path)
    try:
        with pytest.raises(DuplicateIntent): reopened.reserve("one","create",{})
        assert reopened.get("one")["state"] == "pending"
    finally: reopened.close()


def test_smart_deadline_expiring_before_write_is_definitively_rejected(tmp_path, state):
    from unittest.mock import Mock
    transport = Mock()
    journal = Journal(tmp_path / "journal")
    try:
        with pytest.raises(ValueError, match="deadline expired"):
            Client(state, transport=transport)._write("create", {}, journal, "expired", deadline=0)
        transport.call.assert_not_called()
        assert journal.get("expired")["state"] == "rejected"
    finally:
        journal.close()


@pytest.mark.parametrize("code", [100008, 100032, 210001])
def test_rejected_placement_is_final_even_after_restart(tmp_path, state, code):
    from unittest.mock import Mock
    transport = Mock()
    transport.call.side_effect = BrokerError(code)
    state["trade"] = {}
    client = Client(state, transport=transport)
    path = tmp_path / "journal.db"
    journal = Journal(path)
    try:
        with pytest.raises(BrokerError):
            client._write("create", {"price": "10"}, journal, "one")
    finally:
        journal.close()
    journal = Journal(path)
    try:
        prior = journal.get("one")
        assert prior["state"] == "rejected" and prior["broker_code"] == code
        assert len(prior["attempts"]) == 1
        with pytest.raises(DuplicateIntent):
            client._write("create", {"price": "10"}, journal, "one")
        transport.call.assert_called_once()
    finally:
        journal.close()


def test_exact_cancellation_retains_its_auth_recovery(tmp_path, state):
    from unittest.mock import Mock
    transport = Mock()
    transport.call.side_effect = [BrokerError(100032), {"orderId": "accepted"}]
    state["trade"] = {}
    client = Client(state, transport=transport)
    client.auth.unlock = Mock()
    client.auth.validate_trade = Mock()
    journal = Journal(tmp_path / "journal.db")
    try:
        result = client._write("cancel", {"orderId": "accepted"}, journal, "withdraw")
        assert result["orderId"] == "accepted"
        assert transport.call.call_count == 2
        client.auth.unlock.assert_called_once()
    finally:
        journal.close()


def test_rejection_is_not_treated_as_auth_failure(tmp_path,state):
    class Transport:
        def call(self,*args,**kwargs):raise BrokerError(210001)
    state["trade"]={};client=Client(state,transport=Transport());journal=Journal(tmp_path/"journal.db")
    try:
        with pytest.raises(BrokerError):client._write("create",{},journal,"one")
        assert journal.get("one")["state"]=="rejected"
    finally:journal.close()
