import io
import unittest

from contextlib import redirect_stdout, redirect_stderr
from unittest.mock import call, patch
from urllib.error import HTTPError

from scripts.orchestration import cwl_archive_probe as probe


class CwlArchiveProbeTest(unittest.TestCase):
    def test_denied_clan_does_not_skip_other_clans(self):
        tags = ["#2002CYRY8", "#28UU8UPUV", "#Q8C8QRL2"]
        season = "2026-05"
        denied = HTTPError(probe.ARCHIVE, 403, "Forbidden", {}, None)
        group = {"season": season, "clans": [{"tag": tags[1]}], "rounds": []}
        stdout = io.StringIO()

        with (
            patch("sys.argv", ["probe", "--season", season, "--limit", "0"]),
            patch.object(probe, "cwl_tracked_clans", return_value=tags) as tracked,
            patch.object(probe, "archive_group", side_effect=[denied, group, None]) as archive,
            patch.object(probe.time, "sleep"),
            redirect_stdout(stdout),
        ):
            self.assertEqual(probe.main(), 0)

        tracked.assert_called_once_with(limit=0)
        self.assertEqual(archive.call_args_list, [call(tag, season) for tag in tags])
        report = stdout.getvalue()
        self.assertIn(f"| {tags[0]} | Acceso bloqueado (HTTP 403) | — | — | — |", report)
        self.assertIn("Clanes con consulta completada: 2/3.", report)
        self.assertIn("Con grupo: 1. Sin grupo: 1.", report)
        self.assertIn("Cobertura sin verificar por acceso bloqueado: 1.", report)

    def test_rate_limit_stops_following_requests(self):
        tags = ["#2002CYRY8", "#28UU8UPUV"]
        season = "2026-05"
        rate_limited = HTTPError(probe.ARCHIVE, 429, "Too Many Requests", {}, None)

        with (
            patch("sys.argv", ["probe", "--season", season, "--limit", "0"]),
            patch.object(probe, "cwl_tracked_clans", return_value=tags),
            patch.object(probe, "urlopen", side_effect=rate_limited) as request,
            redirect_stdout(io.StringIO()),
            redirect_stderr(io.StringIO()) as stderr,
        ):
            self.assertEqual(probe.main(), 1)

        request.assert_called_once()
        self.assertIn("HTTP 429", stderr.getvalue())
