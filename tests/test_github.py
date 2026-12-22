"""Transport policy tests with synthetic HTTP responses; no remote calls."""

import io, sys, unittest, urllib.error, urllib.parse
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from logistica360 import GitHubSource, SourceHTTPError, safe_error


class GitHubTests(unittest.TestCase):
    def source(self):
        source = object.__new__(GitHubSource)
        source.owner = "example"
        source.repo = "example"
        source._token = "placeholder_not_a_credential"
        source._quote = urllib.parse.quote
        return source

    def test_transient_retry(self):
        error = urllib.error.HTTPError(
            "https://example.invalid", 503, "unavailable", {}, None
        )
        with patch(
            "urllib.request.urlopen", side_effect=[error, io.BytesIO(b"ok")]
        ) as request, patch("time.sleep"):
            self.assertEqual(self.source()._get("contents/a"), b"ok")
            self.assertEqual(request.call_count, 2)

    def test_unauthorized_not_retried_or_leaked(self):
        error = urllib.error.HTTPError(
            "https://example.invalid/private", 401, "ignored", {}, None
        )
        with patch("urllib.request.urlopen", side_effect=error) as request, patch(
            "time.sleep"
        ) as wait:
            with self.assertRaises(SourceHTTPError) as caught:
                self.source()._get("contents/a")
            self.assertEqual(safe_error(caught.exception), "GITHUB_HTTP_401")
            self.assertEqual(request.call_count, 1)
            wait.assert_not_called()
            self.assertNotIn("private", str(caught.exception))
            self.assertNotIn("placeholder", str(caught.exception))

    def test_server_wait_above_budget_stops(self):
        error = urllib.error.HTTPError(
            "https://example.invalid", 429, "rate limited", {"Retry-After": "120"}, None
        )
        with patch("urllib.request.urlopen", side_effect=error), patch(
            "time.sleep"
        ) as wait:
            with self.assertRaises(SourceHTTPError):
                self.source()._get("contents/a")
            wait.assert_not_called()

    def test_secondary_limit_with_retry_after(self):
        error = urllib.error.HTTPError(
            "https://example.invalid", 403, "rate limited", {"Retry-After": "2"}, None
        )
        with patch(
            "urllib.request.urlopen", side_effect=[error, io.BytesIO(b"ok")]
        ), patch("time.sleep") as wait:
            self.assertEqual(self.source()._get("contents/a"), b"ok")
            wait.assert_called_once_with(2.0)
