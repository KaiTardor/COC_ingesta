import unittest

from datetime import datetime, timezone
from unittest.mock import Mock, call
from urllib.error import HTTPError, URLError

from scripts.tracking.procesar_solicitudes import process_requests


def request(request_id, tag, day=3):
    return {
        "id": request_id,
        "clan_tag": tag,
        "activation_started_at": datetime(2026, 12, day, tzinfo=timezone.utc),
    }


class TestTrackingRequests(unittest.TestCase):

    def setUp(self):
        from unittest.mock import patch

        patcher = patch("scripts.tracking.recovery_requests.register_request")
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_batch_deduplicates_clans_and_uses_latest_activation(self):
        requests = [
            request("first", "#2PP"),
            request("second", "2pp", day=4),
            request("third", "#2PY"),
        ]
        lookup = Mock()
        execute = Mock()

        results = process_requests(
            requests, lookup_clan=lookup, execute_merge=execute
        )

        self.assertEqual(results, dict.fromkeys(("first", "second", "third"), "active"))
        self.assertEqual(lookup.call_args_list, [call("#2PP"), call("#2PY")])
        execute.assert_called_once()
        statement = execute.call_args.args[0]
        self.assertEqual(statement.count("'#2PP'"), 1)
        self.assertIn("('#2PP', cast('2026-12-04T00:00:00+00:00'", statement)
        self.assertIn("('#2PY', cast('2026-12-03T00:00:00+00:00'", statement)

    def test_api_errors_only_leave_the_affected_requests_pending(self):
        lookup = Mock(side_effect=[
            HTTPError("", 404, "Not found", {}, None),
            HTTPError("", 429, "Rate limited", {}, None),
            URLError("temporary failure"),
            {},
        ])
        execute = Mock()

        results = process_requests(
            [
                request("missing", "#2PP"),
                request("rate-limited", "#2PY"),
                request("unreachable", "#2PQ"),
                request("found", "#2PL"),
            ],
            lookup_clan=lookup,
            execute_merge=execute,
        )

        self.assertEqual(results, {
            "missing": "not_found",
            "rate-limited": "pending",
            "unreachable": "pending",
            "found": "active",
        })
        execute.assert_called_once()
        self.assertIn("'#2PL'", execute.call_args.args[0])
        self.assertNotIn("'#2PP'", execute.call_args.args[0])

    def test_retry_after_uncertain_merge_preserves_expiry_and_manual_tracking(self):
        requests = [request("retry", "#2PP")]
        lookup = Mock()
        execute = Mock(side_effect=[TimeoutError(), None])

        with self.assertRaises(TimeoutError):
            process_requests(requests, lookup_clan=lookup, execute_merge=execute)

        results = process_requests(requests, lookup_clan=lookup, execute_merge=execute)

        self.assertEqual(results, {"retry": "active"})
        self.assertEqual(execute.call_args_list[0], execute.call_args_list[1])
        statement = execute.call_args.args[0]
        self.assertNotIn("current_timestamp()", statement)
        self.assertIn("t.tracking_until < s.tracking_until", statement)
        self.assertIn("not coalesce(t.manual_tracking, false)", statement)

    def test_non_retryable_api_error_does_not_activate_the_batch(self):
        lookup = Mock(side_effect=[{}, HTTPError("", 403, "Forbidden", {}, None)])
        execute = Mock()

        with self.assertRaises(HTTPError):
            process_requests(
                [request("found", "#2PP"), request("blocked", "#2PY")],
                lookup_clan=lookup,
                execute_merge=execute,
            )

        execute.assert_not_called()
