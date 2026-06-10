"""Pytest fixtures: in-memory Redis + a fake Kafka sink so stages can be tested
without real infrastructure."""
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(__file__))


@pytest.fixture
def fake_store():
    import fakeredis

    from store import RedisStore

    client = fakeredis.FakeStrictRedis(decode_responses=True)
    return RedisStore(client)


class _FakeSink:
    def __init__(self):
        self.produced = []

    def produce(self, message_id, record):
        self.produced.append((message_id, record))


@pytest.fixture
def fake_sink():
    return _FakeSink()
