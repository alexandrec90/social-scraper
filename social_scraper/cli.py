"""`uv run social-scraper <command>` -- `uv run` supplies the venv, so no activation.

init-db               create the operational tables
login reddit|x        open a visible browser to sign in once; the profile keeps it. Refused
                      on a PC devkit does not have run the scraper (--here overrides) and
                      while a scrape has the profile open. It is also what lets X load
                      signed in again after it locked the account; --start-over does so
                      once X was stopped for locking it twice
scrape [PLATFORM|all] one cycle, then export (skip with --no-export); first waits a
                      random 0-20% of CYCLE_MINUTES, for schedulers -- --now skips it.
                      PLATFORM: reddit, x, stocktwits, tradingview, hfboards, bluesky,
                      polymarket; all is SCRAPE_PLATFORMS
run                   cycle forever every CYCLE_MINUTES (or --cycles N)
                      scrape and run take --headed: show Chrome despite BROWSER_HEADLESS
                      and BROWSER_MINIMIZED
export [--full]       copy new rows to the lake (the local tree, and the bucket when
                      ARCHIVE_BACKEND=s3); --full re-sends every row, which is how a
                      newly configured bucket gets the history
status               budgets, pauses, row counts, trending symbols, X accounts, Polymarket
                      markets (and the sports equivalents when DOMAINS includes sports)
lake [--days N]       what the lake holds, per symbol and day (DuckDB lens)
universe              refresh the symbol directory and print its size
reddit-import PATH... backfill the lake from Pushshift / Arctic Shift dump files (or
                      folders of them); --since/--until YYYY-MM-DD (default since
                      2015-01-01), --all-posts keeps posts naming no symbol,
                      --local-only skips the bucket, --dry-run counts without writing
x-import FOLDER...    backfill X history from tweet CSV datasets (tweets.csv[.zip], with
                      users.csv[.zip] beside it); same options, no default --since
stocktwits-import FOLDER...
                      backfill StockTwits 2008-2022 from the NYU dataset (a folder with
                      messages/ and feature_wo_messages/); same options as x-import
bluesky-import PATH...
                      backfill Bluesky 2023-2024 from Zenodo 14669616's user_posts.tar.gz
                      (or .jsonl files); keeps only posts naming an explicit $TICKER
hn-import PATH...     backfill Hacker News from open-index/hacker-news Parquet files (or
                      folders of them); keeps only items naming an explicit $TICKER
sports-sync [KEY...]  re-read the named leagues (default: all) from Wikidata now; the
                      outcome goes to logs/sports-sync.json, and any failure exits 1
dashboard [--port N]  serve a read-only page of what has been scraped on 127.0.0.1
                      (default 8002); devkit's dashboard gateway runs it on demand

`scrape` exits 1 when the cycle failed -- the database unreachable, a browser crash, a
platform erroring, a failed export -- and 0 otherwise. A platform deliberately left alone
(outside X active hours, budget spent, circuit breaker open) is a skip, not a failure, so
a scheduler firing outside the active hours sees 0. A cycle still going when the next fire
is due -- a step blocked on a frozen database -- is ended there and judged as a timeout
(`watchdog`).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from social_scraper import backfill, dashboard, scratch, watchdog
from social_scraper.archive import lens
from social_scraper.archive.store import LocalStore, ObjectStore, stores_for
from social_scraper.bluesky import dumps as bluesky_dumps
from social_scraper.config import SPORTS, Settings
from social_scraper.db import repository, schema
from social_scraper.db.throttle_store import DbThrottleStore
from social_scraper.export import export_to_lake
from social_scraper.backfill import ArchiveFilter, ImportReport
from social_scraper.hackernews import dumps as hn_dumps
from social_scraper.models import LOGIN_PLATFORMS, PLATFORMS, REDDIT, X, X_PUBLIC
from social_scraper.polymarket import store as polymarket_store
from social_scraper.reddit import dumps
from social_scraper.throttle import PERSON_STEP, name_pc, owed_steps, step_taken
from social_scraper.runner import (
    ENDS_AT_ENV,
    FIRED_AT_ENV,
    OFFLINE_STREAK,
    OFFLINE_STREAK_FAILS,
    TIMEOUT_STREAK_FAILS,
    RunReport,
    before_devkit_ends,
    cycle_deadline,
    cycle_start,
    hard_deadline,
    judge_lake,
    judge_offline,
    judge_timeouts,
    previous_lake_down,
    previous_streak,
    run_cycle,
    run_forever,
    start_jitter_s,
    stuck_report,
    universe_for,
    write_report,
)
from social_scraper.watchdog import Watchdog
from social_scraper.sports import registry as sports_registry
from social_scraper.sports.leagues import LeagueConfigError, load_leagues
from social_scraper.sports.sync import SyncPolicy, sync_leagues
from social_scraper.sports.wikidata import WikidataClient
from social_scraper.stocktwits import dumps as stocktwits_dumps
from social_scraper.symbols.universe import Universe
from social_scraper.x import tweet_dumps
from social_scraper.x.pace import START_OVER, describe, pace_for, read_state

LOGIN_URLS = {REDDIT: "https://www.reddit.com/login/", X: "https://x.com/i/flow/login"}
# devkit's `app` port for this project (base 8000 + slot 2 in its ports.toml). Under the
# gateway the command is given a free port instead; this is for running it by hand.
DASHBOARD_PORT = 8002


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="social-scraper", description=__doc__.splitlines()[0])
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init-db")
    login = sub.add_parser("login")
    login.add_argument("platform", choices=LOGIN_PLATFORMS)
    login.add_argument("--here", action="store_true")
    login.add_argument("--start-over", action="store_true")
    for name in ("scrape", "run"):
        cmd = sub.add_parser(name)
        cmd.add_argument("platform", nargs="?", default="all", choices=(*PLATFORMS, "all"))
        cmd.add_argument("--no-export", action="store_true")
        cmd.add_argument("--headed", action="store_true")
    sub.choices["scrape"].add_argument("--now", action="store_true")
    sub.choices["run"].add_argument("--cycles", type=int, default=None)
    sub.add_parser("export").add_argument("--full", action="store_true")
    sub.add_parser("status")
    lake = sub.add_parser("lake")
    lake.add_argument("--days", type=int, default=3)
    sub.add_parser("universe")
    for name, since in (
        ("reddit-import", dumps.DEFAULT_SINCE),
        ("x-import", None),
        ("stocktwits-import", None),
        ("bluesky-import", None),
        ("hn-import", None),
    ):
        imp = sub.add_parser(name)
        imp.add_argument("paths", nargs="+", type=Path)
        imp.add_argument("--since", type=utc_date, default=since)
        imp.add_argument("--until", type=utc_date, default=None)
        imp.add_argument("--all-posts", action="store_true")
        imp.add_argument("--local-only", action="store_true")
        imp.add_argument("--dry-run", action="store_true")
    sub.add_parser("sports-sync").add_argument("leagues", nargs="*", metavar="KEY")
    sub.add_parser("dashboard").add_argument("--port", type=int, default=DASHBOARD_PORT)
    return parser


def utc_date(value: str) -> datetime:
    """`2021-01-31` (or a full ISO timestamp) as an aware UTC datetime."""
    parsed = datetime.fromisoformat(value)
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def platforms_of(choice: str, enabled: tuple[str, ...] = PLATFORMS) -> tuple[str, ...]:
    """The platforms a `scrape`/`run` crawls: `enabled` (`SCRAPE_PLATFORMS`) for `all`,
    else the one named, enabled or not -- naming it is asking for it."""
    return enabled if choice == "all" else (choice,)


def end_process(code: int) -> None:
    """End the process from the watchdog's thread, whatever the cycle's is blocked in."""
    os._exit(code)


def end_stuck(settings: Settings, started: str) -> int:
    """`Watchdog`'s ending of a cycle still going at its hard deadline: where it was stuck,
    then its report and outcome line, last, as devkit reads it. The exit code."""
    watchdog.print_stacks()
    report = stuck_report(started, datetime.now(UTC), settings.logs_dir)
    print(outcome_line(report, write_report(report, settings.logs_dir)), flush=True)
    return 0 if report.ok else 1


def cmd_scrape(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    # From the scheduler's fire, before the db came up and before the jitter: all of it
    # is part of the cycle the next fire is due after.
    started_at = cycle_start(datetime.now(UTC), os.environ.get(FIRED_AT_ENV))
    deadline = cycle_deadline(started_at, settings.cycle_minutes)
    started = datetime.now(UTC).isoformat()
    # Ends the run at its hard deadline wherever it is stuck; whichever of it and the
    # cycle claims the ending first writes the report (`watchdog`). Before devkit's own
    # bound ends it, or the kill comes first and says nothing (`before_devkit_ends`).
    guard = Watchdog(
        before_devkit_ends(
            hard_deadline(started_at, settings.cycle_minutes), os.environ.get(ENDS_AT_ENV)
        ),
        lambda: end_stuck(settings, started),
        end_process,
    ).start()
    try:
        report = scrape_cycle(settings, engine, args, deadline)
    except Exception as exc:
        if not guard.finish():
            return guard.outcome()
        # The database down, or a bug outside the per-platform guard. Still overwrite the
        # report: the previous run's "ok" must not be what is left on disk. Re-raised, so
        # the traceback is printed and the process exits 1 as an uncaught error does.
        failed = RunReport(
            started_at=started,
            finished_at=datetime.now(UTC).isoformat(),
            errors=[f"cycle: {type(exc).__name__}: {exc}"],
        )
        print(f"FAILED -- details in {write_report(failed, settings.logs_dir)}")
        raise
    if not guard.finish():
        return guard.outcome()
    judge_timeouts(report, previous_streak(settings.logs_dir))
    judge_lake(report, previous_lake_down(settings.logs_dir), datetime.now(UTC))
    judge_offline(report, previous_streak(settings.logs_dir, OFFLINE_STREAK))
    path = write_report(report, settings.logs_dir)
    print(outcome_line(report, path))
    return 0 if report.ok else 1


def scrape_cycle(
    settings: Settings, engine: Engine, args: argparse.Namespace, deadline: datetime
) -> RunReport:
    """`cmd_scrape`'s cycle: the start jitter, then one `run_cycle`."""
    if not args.now:
        # A scheduler fires on a fixed grid, and a fixed interval is a bot signature. The
        # default, not a flag: devkit's scheduled task runs bare `scrape`, and with the
        # old opt-in `--jitter` every cycle started at :00:0x or :30:0x (2026-10-03).
        wait = start_jitter_s(settings.cycle_minutes)
        print(f"waiting {wait:.0f} s so the start is off the clock grid (--now to skip)")
        time.sleep(wait)
    schema.create_all(engine)
    platforms = platforms_of(args.platform, settings.enabled_platforms)
    report = run_cycle(settings, engine, platforms, export=not args.no_export, deadline=deadline)
    report.owed = owed_steps(DbThrottleStore(engine), platforms)
    return report


def lift_pause(settings: Settings, platform: str, start_over: bool = False) -> int:
    """After a sign-in by hand: end the pause that was waiting for it (`step_taken`), and
    start X's slow build-up from it (`x.pace`). The exit code.

    Nothing else ends that pause, so a database that is down is a failure to say aloud:
    the sign-in is saved in the profile, but the scrape goes on skipping the platform."""
    now = datetime.now(UTC)
    try:
        engine = repository.make_engine(settings.database_url)
        schema.create_all(engine)
        pace = pace_for(settings, platform, engine)
        if pace is not None and not pace.logged_in(now, start_over):
            print(
                f"signed in, but {platform} stays off: it locked the account at the lowered "
                f"pace too. To try again all the same: `{START_OVER}`"
            )
            return 1
        lifted = step_taken(DbThrottleStore(engine), platform, now)
    except SQLAlchemyError as exc:
        print(
            f"signed in, but {platform}'s pause could not be lifted: {type(exc).__name__}. "
            "Start the database and run this login again"
        )
        return 1
    if lifted:
        print(f"{platform}'s pause is lifted; the next scrape due tries it again")
    return 0


def outcome_line(report: RunReport, path: Path) -> str:
    """The scrape's last word, which devkit's scheduler files as a failure's cause.

    A failure leads with its first error, minus the URL: a bare `FAILED` made a renamed
    X op and one dead account one ledger group, read as a fix that did not hold
    (2026-10-06). The URL, and every other error, are in the report. A deferred export
    is named on an ok line, so a lake falling behind is visible in the scheduled log, and
    so is a crawl that timed out short of `TIMEOUT_STREAK_FAILS` cycles running, a
    bucket that has taken nothing for less than `LAKE_DOWN_FAILS_AFTER`, and a machine
    with no network short of `OFFLINE_STREAK_FAILS` cycles running.

    An ok line also names, whole, each step a person still owes (`owed_steps`): devkit
    takes a pass that names none as proof the step was taken, and retired X's lock from
    the owner's list half an hour after filing it, each day (c385011e, 2026-12-24).
    """
    if report.ok:
        notes = list(report.owed)
        if report.offline:
            streak = f"{report.offline_streak} of {OFFLINE_STREAK_FAILS} before it fails"
            notes.append(f"offline: {report.offline} ({streak})")
        if report.timeouts:
            timed_out = ", ".join(t.split(": ")[0] for t in report.timeouts)
            streak = f"{report.timeout_streak} of {TIMEOUT_STREAK_FAILS} before it fails"
            notes.append(f"{timed_out} timed out, retried next run ({streak})")
        deferred = [d["dataset"] for d in report.export if d.get("deferred")]
        if report.lake_down_since:
            notes.append(f"lake not accepting writes since {report.lake_down_since[:16]}Z")
        if deferred:
            notes.append(f"export of {len(deferred)} dataset(s) deferred to the next run")
        return " -- ".join(["ok", *notes, f"details in {path}"])
    first = report.errors[0].split(" <- ")[0]
    # A person's step is kept whole: cut short, devkit cannot hand it to that person.
    said, marker, step = first.partition(PERSON_STEP)
    return f"FAILED -- {said[:160]}{name_pc(marker + step)} -- details in {path}"


def cmd_run(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    schema.create_all(engine)
    run_forever(
        settings,
        engine,
        platforms_of(args.platform, settings.enabled_platforms),
        cycles=args.cycles,
        export=not args.no_export,
    )
    return 0


def cmd_export(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    # An upgraded database may not have a newer table the export reads (`export_rebuilds`).
    schema.create_all(engine)
    if args.full:
        with engine.begin() as conn:
            repository.clear_watermarks(conn)
        print("watermarks cleared: re-exporting every row")
    result = export_to_lake(engine, settings, datetime.now(UTC))
    for d in result.datasets:
        state = d.error or f"{d.rows} rows, {d.partitions} partitions"
        extra = f", {d.dropped_secrets} dropped (secret pattern)" if d.dropped_secrets else ""
        if d.repaired:
            extra += f", rebuilt unreadable {', '.join(d.repaired)}"
        print(f"{d.dataset}: {state}{extra}")
    return 0 if result.ok else 1


def cmd_status(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    now = datetime.now(UTC)
    store = DbThrottleStore(engine)
    for platform in (*PLATFORMS, X_PUBLIC):
        hour = store.count_since(platform, now - timedelta(hours=1))
        day = store.count_since(platform, now - timedelta(days=1))
        block = store.get_block(platform)
        paused = (
            f" PAUSED until {block.blocked_until:%Y-%m-%d %H:%M}Z ({name_pc(block.reason or '')})"
            if block.blocked_until and block.blocked_until > now
            else ""
        )
        print(f"{platform}: {hour} requests last hour, {day} last day{paused}")
    account = read_state(engine, X)
    if account is not None:
        print(f"x {describe(account, now)}")
    with engine.connect() as conn:
        for table, count in repository.table_counts(conn).items():
            print(f"  {table}: {count}")
        trending = repository.trending_symbols(conn, now - timedelta(hours=24), 15)
        print("trending (24h): " + ", ".join(f"{s} {n}" for s, n in trending))
        t = schema.x_accounts
        rows = conn.execute(select(t.c.status, func.count()).group_by(t.c.status)).all()
        print("x accounts: " + ", ".join(f"{s} {n}" for s, n in rows))
        for table, count in polymarket_store.counts(conn).items():
            print(f"  {table}: {count}")
        if SPORTS in settings.enabled_domains:
            print("sports:")
            for table, count in sports_registry.counts(conn).items():
                print(f"  {table}: {count}")
            hot = sports_registry.trending(conn, now - timedelta(hours=24), 15)
            print("  trending (24h): " + ", ".join(f"{name} {n}" for _, name, n in hot))
            t = schema.sports_x_accounts
            rows = conn.execute(select(t.c.status, func.count()).group_by(t.c.status)).all()
            print("  x accounts: " + ", ".join(f"{s} {n}" for s, n in rows))
    return 0


def cmd_lake(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    con = lens.connect(settings.archive_root)
    since = datetime.now(UTC) - timedelta(days=args.days)
    try:
        rows = lens.symbol_daily(con, since)
    finally:
        con.close()
    print(f"{'symbol':<8} {'day':<10} {'mentions':>8} {'authors':>7} {'stance':>7}")
    for symbol, day, mentions, authors, stance, _engagement in rows:
        print(f"{symbol:<8} {day!s:<10} {mentions:>8} {authors:>7} {stance!s:>7}")
    return 0


def cmd_universe(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    settings.symbol_universe_max_age_hours = 0
    print(f"{len(universe_for(settings))} symbols")
    return 0


BackfillRun = Callable[[Universe, "list[ObjectStore] | None", Path, datetime], ImportReport]


def run_backfill(
    settings: Settings,
    args: argparse.Namespace,
    run: BackfillRun,
    report_file: str,
) -> int:
    """What every `*-import` command shares: stores, symbols, spool, report, exit code."""
    started = datetime.now(UTC)
    try:
        stores: list[ObjectStore] | None = None  # a dry run writes nowhere
        if not args.dry_run:
            stores = (
                [LocalStore(settings.archive_root)] if args.local_only else stores_for(settings)
            )
        universe = universe_for(settings)
        # The spool can reach tens of GiB, a dry run's too; `data/` is on the same disk as
        # the lake tree. `scratch_dir` first clears what a killed run left there.
        with scratch.scratch_dir(settings.data_dir) as spool:
            report = run(universe, stores, spool, started)
    except Exception as exc:
        # A bucket that cannot be configured, the symbol directory unreachable: the
        # previous run's report must not be what is left on disk. Re-raised, as in scrape.
        report = ImportReport(
            started_at=started.isoformat(),
            finished_at=datetime.now(UTC).isoformat(),
            dry_run=args.dry_run,
            errors=[f"import: {type(exc).__name__}: {exc}"],
        )
        path = backfill.write_report(report, settings.logs_dir, report_file)
        print(f"FAILED -- details in {path}")
        raise
    path = backfill.write_report(report, settings.logs_dir, report_file)
    for row in report.by_year:
        print(
            f"  {row['year']}: {row['posts']} posts ({row['comments']} comments), "
            f"{row['symbols']} symbols"
        )
    where = (
        "would be written" if args.dry_run else f"in {sum(report.partitions.values())} partitions"
    )
    print(f"{len(report.files)} file(s): {report.posts} posts, {report.mentions} mentions {where}")
    print(f"{'ok' if report.ok else 'FAILED'} -- details in {path}")
    return 0 if report.ok else 1


def cmd_reddit_import(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    flt = dumps.DumpFilter(
        subreddits=frozenset(s.lower() for s in settings.subreddits),
        since=args.since,
        until=args.until,
        ignore_authors=settings.ignored_reddit_authors,
        all_posts=args.all_posts,
    )

    def run(universe, stores, spool, started):
        paths = dumps.expand_inputs(args.paths)
        return dumps.import_dumps(paths, universe, flt, stores, spool, started)

    return run_backfill(settings, args, run, dumps.REPORT_FILE)


def cmd_x_import(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    flt = tweet_dumps.TweetFilter(since=args.since, until=args.until, all_posts=args.all_posts)

    def run(universe, stores, spool, started):
        return tweet_dumps.import_folder(args.paths, universe, flt, stores, spool, started)

    return run_backfill(settings, args, run, tweet_dumps.REPORT_FILE)


def archive_filter(args: argparse.Namespace) -> ArchiveFilter:
    return ArchiveFilter(since=args.since, until=args.until, all_posts=args.all_posts)


def cmd_stocktwits_import(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    flt = archive_filter(args)

    def run(universe, stores, spool, started):
        return stocktwits_dumps.import_folder(args.paths, universe, flt, stores, spool, started)

    return run_backfill(settings, args, run, stocktwits_dumps.REPORT_FILE)


def cmd_bluesky_import(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    flt = archive_filter(args)

    def run(universe, stores, spool, started):
        return bluesky_dumps.import_files(args.paths, universe, flt, stores, spool, started)

    return run_backfill(settings, args, run, bluesky_dumps.REPORT_FILE)


def cmd_hn_import(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    flt = archive_filter(args)

    def run(universe, stores, spool, started):
        return hn_dumps.import_files(args.paths, universe, flt, stores, spool, started)

    return run_backfill(settings, args, run, hn_dumps.REPORT_FILE)


SPORTS_SYNC_FILE = "sports-sync.json"


def cmd_sports_sync(settings: Settings, engine: Engine, args: argparse.Namespace) -> int:
    """Force a Wikidata refresh now; the result is an artifact, failures exit 1."""
    path = settings.logs_dir / SPORTS_SYNC_FILE
    settings.logs_dir.mkdir(parents=True, exist_ok=True)
    body: dict[str, Any] = {"started_at": datetime.now(UTC).isoformat()}
    try:
        leagues = load_leagues(settings.sports_leagues_file)
        unknown = sorted(set(args.leagues) - {lg.key for lg in leagues})
        if unknown:
            raise LeagueConfigError(f"no such league: {', '.join(unknown)}")
        chosen = tuple(lg for lg in leagues if not args.leagues or lg.key in args.leagues)
        schema.create_all(engine)
        policy = SyncPolicy(timedelta(0), settings.sports_players_per_team)
        stats = sync_leagues(engine, WikidataClient(), chosen, datetime.now(UTC), policy)
    except LeagueConfigError as exc:
        body |= {"ok": False, "error": str(exc)}
        path.write_text(json.dumps(body, indent=2), encoding="utf-8")
        print(f"FAILED -- {exc} (details in {path})")
        return 1
    body |= {"ok": not stats.errors, **asdict(stats)}
    path.write_text(json.dumps(body, indent=2), encoding="utf-8")
    for key, n in stats.synced.items():
        print(f"{key}: {n} entities")
    for key, error in stats.errors.items():
        print(f"{key}: FAILED {error}")
    print(f"{'ok' if not stats.errors else 'FAILED'} -- details in {path}")
    return 0 if not stats.errors else 1


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = Settings()
    if getattr(args, "headed", False):
        settings.browser_headless = False
        settings.browser_minimized = False  # --headed is for watching the window
    if args.command == "login":
        from social_scraper.browser import open_for_login
        from social_scraper.signin import refusal

        why_not = refusal(args.platform, settings.profile_dir(args.platform), here=args.here)
        if why_not:
            print(why_not)
            return 1
        print(f"Sign in to {args.platform} in the window that opens, then close it.")
        open_for_login(
            settings.profile_dir(args.platform), settings.browser_channel, LOGIN_URLS[args.platform]
        )
        return lift_pause(settings, args.platform, args.start_over)
    if args.command == "dashboard":
        dashboard.serve(
            dashboard.dashboard_engine(settings.database_url), settings.logs_dir, args.port
        )
        return 0
    engine = repository.make_engine(settings.database_url)
    if args.command == "init-db":
        schema.create_all(engine)
        print("tables ready")
        return 0
    handler = {
        "scrape": cmd_scrape,
        "run": cmd_run,
        "export": cmd_export,
        "status": cmd_status,
        "lake": cmd_lake,
        "universe": cmd_universe,
        "reddit-import": cmd_reddit_import,
        "x-import": cmd_x_import,
        "stocktwits-import": cmd_stocktwits_import,
        "bluesky-import": cmd_bluesky_import,
        "hn-import": cmd_hn_import,
        "sports-sync": cmd_sports_sync,
    }[args.command]
    return handler(settings, engine, args)


if __name__ == "__main__":
    sys.exit(main())
