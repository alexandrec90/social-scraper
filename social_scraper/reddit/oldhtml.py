"""old.reddit.com listing pages -> `Post`. Pure; stdlib `html.parser` only.

Reddit refuses its `.json` listings to this network ("You've been blocked by network
security", 2026-12-22, in a person's everyday Chrome as well as the scraper's) while
still serving the HTML pages, so a listing is read the way a person reads it: as the
old-Reddit page. The listing shapes below were checked against `/r/stocks/new/` and
`/r/stocks/comments/` as a signed-in Chrome saved them on 2026-12-23, and `scrape`
reports any page they do not match as unparseable rather than as "no new posts":

- **Each entry** is a `div.thing` in `#siteTable`, its fullname in `data-fullname`
  (`t3_<id>` a submission, `t1_<id>` a comment), with `data-author`, `data-subreddit`
  and `data-permalink`. A promoted post carries `data-promoted="true"`.
- **A submission** (`/r/<sub>/new/`, `/top/?t=day`) has `data-timestamp` (epoch
  milliseconds), `data-score`, `data-comments-count`, `data-domain` and `data-nsfw`;
  the class list says `self` and `stickied`. The title is `a.title`, the flair
  `span.linkflairlabel`. A listing does not hold a self post's text -- its expando is an
  empty `loading...` placeholder until clicked -- so the crawler opens new self posts
  (`parse_old_thread`), whose own page renders the text in the expando, under `.md`.
- **A comment** (`/r/<sub>/comments/`) has its time in the tagline's `time[datetime]`,
  its score in `span.score.unvoted`'s `title`, its body in `.usertext-body .md`, and the
  thread's title in `p.parent a.title`. Its permalink holds the submission id.
- **The next page** is `span.next-button a`, an absolute old.reddit.com URL with
  `count` and `after`, which the crawler follows the way a reader clicks "next".

Ids, authors and URLs come out exactly as `parse.parse_thing` makes them from the JSON,
so rows from either source, and from the dumps, dedupe on `(platform, external_id)`.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from urllib.parse import urlsplit

from social_scraper.htmltree import Element, parse_html, text_of
from social_scraper.models import REDDIT, AuthorInfo, Engagement, Post
from social_scraper.reddit.parse import REDDIT_BASE

OLD_HOST = "old.reddit.com"
_GONE = frozenset({"[deleted]", "[removed]", ""})
_THREAD_ID = re.compile(r"/comments/([a-z0-9]+)/")
_INT = re.compile(r"-?\d+")


def _text(value: str | None) -> str | None:
    if value is None or value.strip() in _GONE:
        return None
    return value


def _int(value: str | None) -> int | None:
    m = _INT.fullmatch((value or "").strip())
    return int(m.group()) if m else None


def _author(thing: Element) -> AuthorInfo:
    # As in `parse._author`: the name only, so the hash joins with data-lake's connector.
    return AuthorInfo(name=_text(thing.attrs.get("data-author")))


def _url(permalink: str) -> str | None:
    return REDDIT_BASE + permalink if permalink.startswith("/") else None


def _iso_time(value: str) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _expando_md(thing: Element) -> Element | None:
    """The rendered text in a post's expando; None where the page holds no text."""
    expando = thing.find(cls="expando")
    return expando.find(cls="md") if expando is not None else None


def _selftext(thing: Element) -> str | None:
    """The text a post's own page renders in its expando; a listing's expando is an
    empty `loading...` placeholder, so this is None there (`Post.body_unread`)."""
    md = _expando_md(thing)
    return _text(text_of(md)) if md is not None else None


def _submission(thing: Element, fullname: str) -> Post | None:
    stamp = _int(thing.attrs.get("data-timestamp"))
    if stamp is None:
        return None
    link = thing.find("a", "title")
    title = _text(text_of(link)) if link is not None else None
    body = _selftext(thing)
    if not (title or body):
        return None
    permalink = thing.attrs.get("data-permalink", "")
    flair = thing.find("span", "linkflairlabel")
    classes = thing.classes
    raw: dict[str, object] = {
        "permalink": permalink or None,
        "domain": thing.attrs.get("data-domain") or None,
        "is_self": "self" in classes,
        "over_18": thing.attrs.get("data-nsfw") == "true",
        "stickied": "stickied" in classes,
    }
    return Post(
        platform=REDDIT,
        external_id=fullname.removeprefix("t3_"),
        kind="submission",
        channel=thing.attrs.get("data-subreddit", ""),
        created_at=datetime.fromtimestamp(stamp / 1000, tz=UTC),
        author=_author(thing),
        title=title,
        body=body,
        url=_url(permalink),
        flair=_text(flair.attrs.get("title") or text_of(flair)) if flair is not None else None,
        engagement=Engagement(
            score=_int(thing.attrs.get("data-score")),
            comments=_int(thing.attrs.get("data-comments-count")),
        ),
        raw={k: v for k, v in raw.items() if v is not None},
        body_unread="self" in classes and _expando_md(thing) is None,
    )


def _comment_time(tagline: Element) -> datetime | None:
    stamp = tagline.find("time")
    return _iso_time(stamp.attrs.get("datetime", "")) if stamp is not None else None


def _comment_body(entry: Element) -> str | None:
    holder = entry.find(cls="usertext-body")
    md = holder.find(cls="md") if holder is not None else None
    return _text(text_of(md)) if md is not None else None


def _comment_score(tagline: Element) -> int | None:
    # Three `span.score` per tagline -- `dislikes`, `unvoted`, `likes`, the score as it
    # would read after each vote -- and only `unvoted` is the score as it stands.
    for span in tagline.find_all("span", "score"):
        if span.has_class("unvoted"):
            return _int(span.attrs.get("title"))
    return None


def _thread_title(thing: Element) -> str | None:
    parent = thing.find("p", "parent")
    link = parent.find("a", "title") if parent is not None else None
    return (text_of(link) or None) if link is not None else None


def _comment(thing: Element, fullname: str) -> Post | None:
    entry = thing.find(cls="entry") or thing
    tagline = entry.find(cls="tagline") or entry
    created = _comment_time(tagline)
    body = _comment_body(entry)
    if created is None or not body:
        return None
    permalink = thing.attrs.get("data-permalink", "")
    thread = _THREAD_ID.search(permalink)
    raw: dict[str, object] = {
        "permalink": permalink or None,
        "link_title": _thread_title(thing),
        "stickied": "stickied" in thing.classes,
    }
    return Post(
        platform=REDDIT,
        external_id=fullname,
        kind="comment",
        channel=thing.attrs.get("data-subreddit", ""),
        created_at=created,
        author=_author(thing),
        body=body,
        url=_url(permalink),
        parent_id=thread.group(1) if thread else None,
        engagement=Engagement(score=_comment_score(tagline)),
        raw={k: v for k, v in raw.items() if v is not None},
    )


def _thing(thing: Element) -> Post | None:
    if thing.attrs.get("data-promoted") == "true":
        return None
    fullname = thing.attrs.get("data-fullname", "")
    if fullname.startswith("t3_"):
        return _submission(thing, fullname)
    if fullname.startswith("t1_"):
        return _comment(thing, fullname)
    return None


def next_page(root: Element) -> str | None:
    """The "next" link, only when it stays on old.reddit.com over https: a crawler that
    follows a page's links must not be steered anywhere else by one."""
    button = root.find("span", "next-button")
    link = button.find("a") if button is not None else None
    href = link.attrs.get("href", "") if link is not None else ""
    parts = urlsplit(href)
    if parts.scheme != "https" or parts.hostname != OLD_HOST:
        return None
    return href


def _site_table(root: Element) -> Element:
    """`#siteTable`: a listing's entries, or a post page's post. A post page's comments
    are in a table of their own, `#siteTable_t3_<id>`."""
    table = next((el for el in root.iter() if el.attrs.get("id") == "siteTable"), None)
    if table is None:
        raise ValueError("no #siteTable on the page")
    return table


def _things(table: Element) -> list[Element]:
    # Direct children only: a comment's replies are `div.thing`s nested inside it.
    return [c for c in table.children if isinstance(c, Element) and c.has_class("thing")]


def parse_old_thread(html: str, external_id: str) -> Post | None:
    """The submission on its own old-Reddit page (`/r/<sub>/comments/<id>/...`), body
    included, or None when the page holds some other post.

    Raises `ValueError` for a page with no post table: a wall, an interstitial or a
    layout change.
    """
    for thing in _things(_site_table(parse_html(html))):
        if thing.attrs.get("data-fullname") == f"t3_{external_id}":
            return _thing(thing)
    return None


def parse_old_listing(
    html: str, ignore_authors: frozenset[str] = frozenset()
) -> tuple[list[Post], str | None]:
    """The posts on an old-Reddit listing page, and the next page's URL.

    Raises `ValueError` for a page that is not a listing at all -- a wall, an interstitial
    or a layout change -- which the caller must see rather than read as "nothing new".
    An empty listing (a quiet subreddit) is a `#siteTable` with no entries.
    """
    root = parse_html(html)
    posts = []
    for thing in _things(_site_table(root)):
        post = _thing(thing)
        if post is None:
            continue
        if post.author.name and post.author.name.lower() in ignore_authors:
            continue
        posts.append(post)
    return posts, next_page(root)
