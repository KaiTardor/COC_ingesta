import json
import unittest
from unittest.mock import patch

from scripts.common.api import (
    RequestBudgetExceeded,
    RequestUsage,
    RateLimitExceeded,
    fetch_json,
    request_budget,
)
from urllib.error import HTTPError


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def read(self):
        return json.dumps(self.payload).encode()


class FakeContext:
    def __init__(self, response):
        self.response = response

    def __enter__(self):
        return self.response

    def __exit__(self, *args):
        return False


def ok_cm(payload):
    return FakeContext(FakeResponse(payload))


def raise_429(*args, **kwargs):
    raise HTTPError("https://example.test", 429, "Too Many Requests", None, None)


class TestRequestUsage(unittest.TestCase):
    def test_check_raises_when_limit_reached(self):
        usage = RequestUsage(limit=1)
        usage.requests = 1

        with self.assertRaises(RequestBudgetExceeded):
            usage.check()

    def test_from_dict_roundtrip(self):
        usage = RequestUsage(limit=10, max_429_retries=3, requests=4, retries_429=1)
        restored = RequestUsage.from_dict(usage.as_dict())

        self.assertEqual(restored.limit, 10)
        self.assertEqual(restored.max_429_retries, 3)
        self.assertEqual(restored.requests, 4)
        self.assertEqual(restored.retries_429, 1)


class TestFetchJsonBudget(unittest.TestCase):
    def test_successful_call_consumes_one_request(self):
        with patch("scripts.common.api.urlopen", return_value=ok_cm({"ok": True})):
            usage = RequestUsage(limit=1)
            with request_budget(usage):
                fetch_json("https://example.test", "token")

            self.assertEqual(usage.requests, 1)

    def test_second_call_breaks_budget(self):
        with patch("scripts.common.api.urlopen", return_value=ok_cm({"ok": True})):
            usage = RequestUsage(limit=1)
            with request_budget(usage):
                fetch_json("https://example.test", "token")
                with self.assertRaises(RequestBudgetExceeded):
                    fetch_json("https://example.test", "token")

            self.assertEqual(usage.requests, 1)

    def test_429_retries_are_bounded(self):
        with patch("scripts.common.api.urlopen", side_effect=raise_429):
            usage = RequestUsage(max_429_retries=0)
            with request_budget(usage):
                with self.assertRaises(RateLimitExceeded):
                    fetch_json("https://example.test", "token")

            self.assertEqual(usage.retries_429, 1)
