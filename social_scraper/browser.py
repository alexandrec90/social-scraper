"""Playwright transport: a persistent, logged-in Chrome profile per platform.

Why a persistent profile: the login survives between runs (you sign in once with
`social-scraper login <platform>`), and a returning browser with history and cookies
looks like a person rather than a fresh bot every half hour.

Why the installed Chrome (`BROWSER_CHANNEL=chrome`): its fingerprint is a real
Chrome's. `--disable-blink-features=AutomationControlled` and dropping
`--enable-automation` remove the two loudest automation tells (`navigator.webdriver`
and the "controlled by automated software" bar).

Why headless works (`BROWSER_HEADLESS`, the default): measured 2026-10-02 with Chrome
154 and logged-out throwaway profiles. Playwright's `headless=True` on the Chrome
channel is Chrome's new headless mode, and its only tell that mattered was the
user-agent token `HeadlessChrome/`: with it, Reddit served "blocked by network security"
on every load and 403 on the JSON, and X answered with an HTTP error. Renaming the token
(`headful_user_agent`) got through both, twice. Client hints (`Sec-CH-UA`), the WebGL
renderer (the real GPU, not SwiftShader), plugins and `window.chrome` already match
headful Chrome. Measured residual: `outerWidth/outerHeight` equal the viewport. The
headful alternatives open a window: `--window-position=-32000,-32000` alone took the
keyboard focus on the first navigation, and `--start-minimized` was ignored (the window
opened on screen). A headed run is kept out of the way as described next.

Server-rendered data. X's 2026 web app streams the first page of a timeline into the
HTML as JavaScript (TanStack Router / seroval: `self.$R`), not as a GraphQL XHR, and
deletes `self.$R` once hydrated. `KEEP_SSR_JS` runs before any page script and keeps a
reference to that object; `SSR_TWEETS_JS` later walks it for `Tweet` objects and
returns plain-JSON copies, which `capture()` hands back as one more payload. Since
2026-12-10 the stream carries each GraphQL response as a JSON *string*, which the walk
parses (`SSR_RESPONSE_PREFIX`). The parser does not care which route a tweet arrived by.

Out of the way (`BROWSER_MINIMIZED`, the default for a headed scraper run; a headless one
has no window, so it is ignored there, and `--headed` turns it off). Chrome takes the
keyboard focus when it launches -- measured 2026-10-02: the foreground window became
Chrome even when placed off-screen -- so a cycle would steal whatever you were typing
into, twice. Minimizing the window over CDP straight after launch hands the focus back
to the previous window within ~0.3 s, and launching it off-screen means nothing flashes
up first. The page keeps rendering minimized (`visibilityState` stays "visible": the
Playwright launch disables Chrome's backgrounding), but wheel events are dropped there,
so a minimized window scrolls with PageDown, which landed a full viewport every time.

This module is deliberately logic-free: every decision about what a page *means* lives
in the scrapers, which are tested against a fake `Browser`.
"""

from __future__ import annotations

import logging
import re
import secrets
from collections.abc import Callable
from pathlib import Path
from types import TracebackType
from typing import Any

from social_scraper.fetch import LaunchTimedOut, PageResult, Payload

log = logging.getLogger(__name__)

NAV_TIMEOUT_MS = 45_000
# A crawl's result key when a Playwright timeout escaped it, where any other failure is
# `error`. A page load past `NAV_TIMEOUT_MS` comes back as `PageResult.timed_out` and a
# launch past Playwright's three minutes as `LaunchTimedOut`; this is any other wait.
TIMED_OUT = "timed_out"
# Chrome's network errors that mean the site gave no answer -- the connection dropped,
# was refused, or never resolved. `_goto` returns one as a `PageResult` with no status,
# which the throttle reads as a 5xx (`SERVER_ERROR`), the same as `apiclient` reads a
# reset socket. Raised, it ended the platform's crawl and failed the scheduled scrape
# (2026-10-30: one `net::ERR_CONNECTION_CLOSED` from TradingView). The code is kept as the
# result's `no_answer`, since on a machine with no network every load ends this way
# (`runner.offline_verdict`). Any other `net::` error -- an aborted navigation, a blocked
# request -- is not the site's trouble and still raises.
DROPPED_CONNECTION = re.compile(
    r"net::ERR_(?:CONNECTION_(?:CLOSED|RESET|REFUSED|ABORTED|FAILED|TIMED_OUT)"
    r"|TIMED_OUT|EMPTY_RESPONSE|NETWORK_CHANGED|INTERNET_DISCONNECTED|NAME_NOT_RESOLVED"
    r"|ADDRESS_UNREACHABLE|HTTP2_PROTOCOL_ERROR|QUIC_PROTOCOL_ERROR|SSL_PROTOCOL_ERROR)\b"
)
TEXT_EXCERPT_CHARS = 3_000
LAUNCH_ARGS = ["--disable-blink-features=AutomationControlled"]
# Where Windows itself parks minimized windows: off every monitor.
OFFSCREEN_ARG = "--window-position=-32000,-32000"
# A focused input (X's search box) would take PageDown instead of the page.
BLUR_JS = "() => document.activeElement && document.activeElement.blur()"
# What `Page.evaluate` raises when the page navigated while the script ran. The blur then
# has nothing to do -- a freshly loaded page has no focused input -- so the scroll goes
# on. Raised, it ended X's whole crawl and failed the scheduled scrape (2026-12-19).
CONTEXT_DESTROYED = "Execution context was destroyed"
SSR_PAYLOAD_SUFFIX = "#ssr"
SSR_MAX_NODES = 200_000
# How a GraphQL response the server streamed as *text* begins. Since 2026-12-10 X's Relay
# store streams each one as `{kind, value: '{"data":{...}}'}` -- the JSON a GraphQL XHR
# would have returned, as one string -- so walking objects alone found no `Tweet`, every
# profile and search came back empty, and no `UserTweets`/`SearchTimeline` XHR fires for
# the first page any more (measured 2026-12-14 on the collector PC, signed in).
SSR_RESPONSE_PREFIX = '{"data":'

# The stream runtime deletes `self.$R.tsr` (the refs array), not `self.$R`, so holding
# `$R` is not enough: every object read *through* `$R` is kept -- which catches the refs
# array the first time a stream script does `$R["tsr"]`.
KEEP_SSR_JS = """
(() => {
  const kept = (self.__keptSsr = self.__keptSsr || []);
  const seen = new WeakSet();
  const keep = (v) => {
    if (v && typeof v === 'object' && !seen.has(v)) { seen.add(v); kept.push(v); }
    return v;
  };
  let current;
  Object.defineProperty(self, '$R', {
    configurable: true,
    get() { return current; },
    set(value) {
      current = value && typeof value === 'object'
        ? new Proxy(keep(value), { get: (t, p) => keep(t[p]) })
        : value;
    },
  });
})();
"""

SSR_TWEETS_JS = """
(maxNodes) => {
  const seen = new Set();
  const stack = [...(self.__keptSsr || [])];
  const tweets = [];
  let visited = 0;
  while (stack.length && visited < maxNodes) {
    const node = stack.pop();
    if (!node || typeof node !== 'object' || seen.has(node)) continue;
    seen.add(node);
    visited += 1;
    if (node.__typename === 'Tweet' && node.rest_id) {
      try { tweets.push(JSON.parse(JSON.stringify(node))); } catch (e) { /* cyclic: skip */ }
    }
    for (const key in node) {
      const value = node[key];
      if (value && typeof value === 'object') stack.push(value);
      else if (typeof value === 'string' && value.startsWith(SSR_RESPONSE_PREFIX)) {
        try { stack.push(JSON.parse(value)); } catch (e) { /* not JSON after all: skip */ }
      }
    }
  }
  return tweets;
}
""".replace("SSR_RESPONSE_PREFIX", repr(SSR_RESPONSE_PREFIX))


def headful_user_agent(user_agent: str) -> str:
    """Chrome's own user agent with the headless tell renamed (see the module docstring)."""
    return user_agent.replace("HeadlessChrome/", "Chrome/")


def launch_args(minimized: bool) -> list[str]:
    return [*LAUNCH_ARGS, OFFSCREEN_ARG] if minimized else list(LAUNCH_ARGS)


class PlaywrightBrowser:
    def __init__(
        self,
        profile_dir: Path,
        channel: str = "chrome",
        headless: bool = False,
        minimized: bool = False,
    ) -> None:
        self.profile_dir = profile_dir
        self.channel = channel
        self.headless = headless
        # A headless browser has no window to move.
        self.minimized = minimized and not headless
        self._pw: Any = None
        self._ctx: Any = None
        self._page: Any = None
        self._rng = secrets.SystemRandom()

    def __enter__(self) -> PlaywrightBrowser:
        """Start Playwright and Chrome. A launch past Playwright's timeout is
        `LaunchTimedOut`; whatever fails, what was started is stopped before it raises --
        a `with` whose `__enter__` raises never reaches `__exit__`, so the driver and any
        Chrome it had started would outlive the run, holding the profile."""
        from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
        from playwright.sync_api import sync_playwright

        self.profile_dir.mkdir(parents=True, exist_ok=True)
        self._pw = sync_playwright().start()
        try:
            self._launch()
        except PlaywrightTimeoutError as exc:
            self.__exit__(None, None, None)
            raise LaunchTimedOut(f"{self.profile_dir.name}: {exc}") from exc
        except BaseException:
            self.__exit__(None, None, None)
            raise
        return self

    def _launch(self) -> None:
        user_agent = headful_user_agent(self._probe_user_agent()) if self.headless else None
        self._ctx = self._pw.chromium.launch_persistent_context(**self.launch_options(user_agent))
        self._ctx.add_init_script(KEEP_SSR_JS)
        self._page = self._ctx.pages[0] if self._ctx.pages else self._ctx.new_page()
        if self.minimized:
            self._minimize()

    def launch_options(self, user_agent: str | None) -> dict[str, Any]:
        options: dict[str, Any] = {
            "user_data_dir": str(self.profile_dir),
            "channel": self.channel or None,
            "headless": self.headless,
            "viewport": {"width": 1366, "height": 900},
            "locale": "en-US",
            "args": launch_args(self.minimized),
            "ignore_default_args": ["--enable-automation"],
        }
        if user_agent:
            options["user_agent"] = user_agent
        return options

    def _probe_user_agent(self) -> str:
        """The installed Chrome's own UA, read from a profile-less headless launch.

        Read rather than hard-coded so the version always matches the binary: a UA
        claiming Chrome 140 from a Chrome 154 engine is a tell of its own.
        """
        probe = self._pw.chromium.launch(channel=self.channel or None, headless=True)
        try:
            return probe.new_page().evaluate("navigator.userAgent")
        finally:
            probe.close()

    def _minimize(self) -> None:
        from playwright.sync_api import Error as PlaywrightError

        try:
            cdp = self._ctx.new_cdp_session(self._page)
            window = cdp.send("Browser.getWindowForTarget")["windowId"]
            cdp.send(
                "Browser.setWindowBounds",
                {"windowId": window, "bounds": {"windowState": "minimized"}},
            )
            cdp.detach()
        except PlaywrightError as exc:
            # Still off-screen, so it works; it just keeps the focus it took at launch.
            log.warning("could not minimize the browser window: %s", exc)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            if self._ctx is not None:
                self._ctx.close()
        finally:
            self._ctx = None
            if self._pw is not None:
                self._pw.stop()
                self._pw = None

    def _goto(self, url: str) -> Any:
        """The navigation's response, or the `PageResult` of a load that got no answer:
        timed out, or its connection dropped (`DROPPED_CONNECTION`)."""
        from playwright.sync_api import Error as PlaywrightError
        from playwright.sync_api import TimeoutError as PlaywrightTimeoutError

        try:
            return self._page.goto(url, wait_until="domcontentloaded", timeout=NAV_TIMEOUT_MS)
        except PlaywrightTimeoutError as exc:
            log.warning("page load timed out: %s (%s)", url, exc)
            return PageResult(status=None, final_url=url, timed_out=True)
        except PlaywrightError as exc:
            dropped = DROPPED_CONNECTION.search(str(exc))
            if dropped is None:
                raise
            log.warning("page load got no answer: %s (%s)", url, dropped.group())
            return PageResult(
                status=None, final_url=url, text=dropped.group(), no_answer=dropped.group()
            )

    def get_json(self, url: str) -> PageResult:
        from playwright.sync_api import Error as PlaywrightError

        resp = self._goto(url)
        if isinstance(resp, PageResult):
            return resp
        data = None
        if resp is not None:
            try:
                data = resp.json()
            except (PlaywrightError, ValueError):
                data = None
        return PageResult(
            status=resp.status if resp is not None else None,
            final_url=self._page.url,
            data=data,
            text="" if data is not None else self._visible_text(),
        )

    def get_html(self, url: str) -> PageResult:
        from playwright.sync_api import Error as PlaywrightError

        resp = self._goto(url)
        if isinstance(resp, PageResult):
            return resp
        try:
            html = self._page.content()
        except PlaywrightError:
            html = ""
        return PageResult(
            status=resp.status if resp is not None else None,
            final_url=self._page.url,
            html=html,
            text=self._visible_text(),
        )

    def capture(
        self,
        url: str,
        want: Callable[[str], bool],
        scrolls: int,
        between: Callable[[], None],
    ) -> PageResult:
        from playwright.sync_api import Error as PlaywrightError

        hits: list[Any] = []

        def on_response(response: Any) -> None:
            # Only collect here: a blocking call inside a sync-API event handler can
            # deadlock the dispatcher. Bodies are read after the page has settled.
            if want(response.url):
                hits.append(response)

        self._page.on("response", on_response)
        try:
            resp = self._goto(url)
            if isinstance(resp, PageResult):
                return resp
            self._settle()
            for _ in range(scrolls):
                between()
                self._scroll()
                self._settle()
            payloads = []
            for hit in hits:
                try:
                    payloads.append(Payload(hit.url, hit.status, hit.json()))
                except (PlaywrightError, ValueError):
                    log.debug("unreadable response body: %s", hit.url)
            ssr = self._ssr_tweets()
            if ssr:
                payloads.append(Payload(self._page.url + SSR_PAYLOAD_SUFFIX, 200, ssr))
        finally:
            self._page.remove_listener("response", on_response)
        return PageResult(
            status=resp.status if resp is not None else None,
            final_url=self._page.url,
            payloads=payloads,
            text=self._visible_text(),
        )

    def _scroll(self) -> None:
        if not self.minimized:
            self._page.mouse.wheel(0, self._rng.randint(1200, 2600))
            return
        # About the same distance as the wheel: two or three viewports.
        self._blur()
        for _ in range(self._rng.randint(2, 3)):
            self._page.keyboard.press("PageDown")
            self._page.wait_for_timeout(self._rng.uniform(150, 450))

    def _blur(self) -> None:
        from playwright.sync_api import Error as PlaywrightError

        try:
            self._page.evaluate(BLUR_JS)
        except PlaywrightError as exc:
            if CONTEXT_DESTROYED not in str(exc):
                raise
            log.debug("page navigated during the blur; scrolling on: %s", self._page.url)

    def _settle(self) -> None:
        # A jittered wait instead of "networkidle": X keeps a connection open forever.
        self._page.wait_for_timeout(self._rng.uniform(2500, 4500))

    def _ssr_tweets(self) -> list[Any]:
        from playwright.sync_api import Error as PlaywrightError

        try:
            return self._page.evaluate(SSR_TWEETS_JS, SSR_MAX_NODES) or []
        except PlaywrightError:
            return []

    def _visible_text(self) -> str:
        from playwright.sync_api import Error as PlaywrightError

        try:
            return self._page.inner_text("body", timeout=5_000)[:TEXT_EXCERPT_CHARS]
        except PlaywrightError:
            return ""


def open_for_login(profile_dir: Path, channel: str, url: str) -> None:
    """Open a visible browser on `url` and wait until the user closes it.

    The session cookies land in `profile_dir`, which every later run reuses.
    """
    with PlaywrightBrowser(profile_dir, channel=channel, headless=False) as browser:
        browser._page.goto(url, wait_until="domcontentloaded", timeout=NAV_TIMEOUT_MS)
        browser._ctx.wait_for_event("close", timeout=0)
