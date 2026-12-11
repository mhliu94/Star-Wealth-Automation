import pytest
from test_fok import Broker, COMMAND, OutcomeUnknown, actions, view


def test_ticket_known_in_submission_journal_does_not_restart_on_recovery(tmp_path):
    path = tmp_path / "fok.db"
    broker = Broker([view(), view(), view("CANCELED")])
    broker.submit_error = KeyboardInterrupt()
    executor = broker.executor(path)
    with pytest.raises(KeyboardInterrupt):
        executor.execute(COMMAND, "intent")
    executor.close()
    broker.now = 106
    executor = broker.executor(path, resolve_submit=lambda _: "broker-1",
                               acknowledged_ticket=lambda _: ("broker-1", 100))
    assert executor.recover_pending()[0]["status"] == "CANCELED"
    assert executor._row("intent")["cancel_due"] == 101
    assert not actions(broker, "sleep")
    assert len(actions(broker, "cancel")) == 1
    executor.close()


def test_new_operator_ticket_uses_first_verified_time(tmp_path):
    broker = Broker([view(), view(), view(), view("CANCELED")])
    broker.submit_error = TimeoutError()
    executor = broker.executor(tmp_path / "fok.db")
    with pytest.raises(OutcomeUnknown):
        executor.execute(COMMAND, "intent")
    assert executor._row("intent")["cancel_due"] is None
    broker.now = 150
    assert executor.reconcile_submission("intent", "broker-1")["status"] == "CANCELED"
    assert executor._row("intent")["cancel_due"] == 151
    assert actions(broker, "sleep") == [("sleep", 1)]
    executor.close()


@pytest.mark.parametrize("delay", [0, 4000, 4937, 6000])
def test_cancel_interval_is_bound_to_the_verified_order(tmp_path, delay):
    broker = Broker([view(), view(), view("CANCELED")])
    path = tmp_path / "fok.db"
    executor = broker.executor(path)
    command = dict(COMMAND, ioc_cancel_after_ms=delay)
    try:
        executor.execute(command, "intent", handoff=lambda *args: None)
    finally:
        executor.close()
    restored = broker.executor(path, cancel_after_seconds=10)
    try:
        assert restored._row("intent")["cancel_due"] == pytest.approx(100 + delay / 1000)
        restored.recover_pending()
        assert len(actions(broker, "cancel")) == 1
        cancel_index = broker.events.index(actions(broker, "cancel")[0])
        pre_cancel = broker.events[:cancel_index]
        assert sum(event[1] for event in pre_cancel if event[0] == "sleep") == pytest.approx(delay / 1000)
    finally:
        restored.close()
