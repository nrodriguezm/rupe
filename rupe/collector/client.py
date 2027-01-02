"""One request at a time to one host, slowly, and a full stop at the first sign of being unwelcome.

Nothing here tries to get past a protection: a 401 / 403 / 429 or a challenge page raises Blocked, which ends
the run. Redirects are never followed, cookies are never kept."""
from __future__ import annotations

import http.client
import re
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from urllib.parse import urlsplit

from rupe.collector.robots import Robots

USER_AGENT = "Mozilla/5.0 (compatible; generic-collector/1.0)"
MIN_DELAY = 3.0              # seconds; not configurable
DEFAULT_DELAY = 5.0
MAX_BODY = 20_000_000
RETRY_WAITS = (60, 300, 900)
_CHALLENGE = re.compile(
    rb"captcha|cf-chl|challenge-platform|just a moment|attention required|_incapsula_|request rejected|unusual traffic|"
    rb"verify you are (?:a )?human|verifi(?:que|car) que (?:es|eres|usted es) (?:un )?human|access denied|acceso denegado|radware|perfdrive", re.I)


class Stop(Exception):
    """Ends the run. `code` is the exit status of `rupe collect`."""
    code = 1


class Trouble(Stop):
    code = 2


class Blocked(Stop):
    code = 3

    def __init__(self, message: str, retry_after: int = 0):
        super().__init__(message)
        self.retry_after = retry_after


class Refused(Stop):
    code = 4


class TooEarly(Stop):
    """An earlier run was blocked, and its wait is not over."""
    code = 6


class LimitReached(Stop):
    code = 5


@dataclass(frozen=True)
class Response:
    status: int
    headers: dict          # lower-case names
    body: bytes

    def is_challenge(self) -> bool:
        return "cf-mitigated" in self.headers or bool(_CHALLENGE.search(self.body[:300_000]))


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class PoliteClient:
    def __init__(self, base: str, delay: float = DEFAULT_DELAY, max_requests: int | None = None, *, sleep=time.sleep, clock=time.monotonic,
                 timeout: float = 60):
        if not delay >= MIN_DELAY:
            raise Refused(f"the delay between requests cannot be under {MIN_DELAY:g} seconds, got {delay:g}")
        self.base, self.delay, self.max_requests, self.timeout = base.rstrip("/"), delay, max_requests, timeout
        self.requests, self.robots = 0, None
        self._sleep, self._clock, self._last = sleep, clock, None
        self._opener = urllib.request.build_opener(_NoRedirect)

    def after_another_run(self) -> None:
        """Wait before the first request too: an earlier process may have made one just now."""
        self._last = self._clock()

    # ------------------------------------------------------------ robots.txt

    def load_robots(self, accept_missing: bool = False) -> str:
        """Must succeed before any other request. Returns a line for the log."""
        r = self._request("/robots.txt")
        head = r.body.lstrip(b"\xef\xbb\xbf \r\n\t")[:1]
        if r.status == 200 and head != b"<":
            self.robots = Robots(r.body.decode("utf-8", "replace"), USER_AGENT)
            self.delay = max(self.delay, self.robots.crawl_delay or 0)
            return f"robots.txt read: {len(self.robots.rules)} rules, crawl-delay {self.robots.crawl_delay}, using {self.delay:g} s"
        if r.is_challenge():
            raise Blocked("robots.txt was answered with a challenge page")
        found = f"no robots.txt: HTTP {r.status}" + (f" to {r.headers['location']}" if "location" in r.headers else "")
        if not accept_missing:
            raise Refused(f"{found}. The site states no rules; the owner decides whether to go on (--accept-missing-robots)")
        self.robots = Robots("", USER_AGENT)
        return f"{found}; accepted by option, using {self.delay:g} s"

    def require(self, *paths: str) -> None:
        for path in paths:
            if self.robots is None or not self.robots.allowed(path):
                raise Refused(f"robots.txt does not allow {path}" if self.robots else "robots.txt was not read")

    # ------------------------------------------------------------ requests

    def get(self, path: str) -> Response:
        self.require(path)
        return self._request(path)

    def _request(self, path: str) -> Response:
        for wait in (*RETRY_WAITS, None):
            if self.max_requests is not None and self.requests >= self.max_requests:
                raise LimitReached(f"limit of {self.max_requests} requests reached")
            try:
                r = self._once(path)
            except (OSError, http.client.HTTPException) as exc:      # URLError, timeouts, resets and cut answers
                reason = f"{type(exc).__name__}: {exc}"
            else:
                if r.status in (401, 403, 429):
                    after = r.headers.get("retry-after", "")
                    raise Blocked(f"HTTP {r.status} on {path}", int(after) if after.isdigit() else 0)
                if r.status >= 500 and r.is_challenge():
                    raise Blocked(f"challenge page (HTTP {r.status}) on {path}")
                if r.status < 500:
                    return r
                reason = f"HTTP {r.status}"
            if wait is None:
                raise Trouble(f"{reason} on {path}, after {len(RETRY_WAITS) + 1} attempts")
            self._sleep(wait)
        raise AssertionError("unreachable")

    def _once(self, path: str) -> Response:
        if self._last is not None and (left := self._last + self.delay - self._clock()) > 0:
            self._sleep(left)
        url = self.base + path
        if urlsplit(url).netloc != urlsplit(self.base).netloc:
            raise Refused(f"{url} is another host")
        self.requests += 1
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"})
        try:
            try:
                answer = self._opener.open(request, timeout=self.timeout)
            except urllib.error.HTTPError as error:
                answer = error
            with answer:
                body = answer.read(MAX_BODY + 1)
                if len(body) > MAX_BODY:
                    raise Trouble(f"the answer to {path} is over {MAX_BODY} bytes")
                return Response(answer.status, {k.lower(): v for k, v in answer.headers.items()}, body)
        finally:
            self._last = self._clock()
