"""Unit tests for the invoker retry / DLQ decision logic (HTTP mocked)."""
import os
import sys
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, os.path.dirname(__file__))


@pytest.fixture
def inv(monkeypatch):
    # Build an Invoker without touching real Kafka by stubbing the clients.
    import invoker as inv_mod

    monkeypatch.setattr(inv_mod, "Consumer", MagicMock())
    monkeypatch.setattr(inv_mod, "Producer", MagicMock())
    return inv_mod.Invoker()


class _Resp:
    def __init__(self, status):
        self.status_code = status


def _span():
    s = MagicMock()
    return s


def test_2xx_succeeds_first_try(inv):
    inv.session.post = MagicMock(return_value=_Resp(200))
    assert inv._invoke_with_retries(b"{}", _span()) is True
    assert inv.session.post.call_count == 1


def test_4xx_is_not_retried(inv):
    inv.session.post = MagicMock(return_value=_Resp(400))
    assert inv._invoke_with_retries(b"{}", _span()) is False
    # 4xx is terminal -> DLQ, exactly one attempt.
    assert inv.session.post.call_count == 1


def test_5xx_retries_then_fails(inv, monkeypatch):
    monkeypatch.setattr("time.sleep", lambda *_: None)  # no real backoff sleep
    from config import settings

    inv.session.post = MagicMock(return_value=_Resp(503))
    assert inv._invoke_with_retries(b"{}", _span()) is False
    # attempts = max_retries + 1
    assert inv.session.post.call_count == settings.max_retries + 1


def test_5xx_then_recovers(inv, monkeypatch):
    monkeypatch.setattr("time.sleep", lambda *_: None)
    inv.session.post = MagicMock(side_effect=[_Resp(503), _Resp(200)])
    assert inv._invoke_with_retries(b"{}", _span()) is True
    assert inv.session.post.call_count == 2
