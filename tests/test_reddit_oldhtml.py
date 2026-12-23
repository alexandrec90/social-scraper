"""`reddit/oldhtml.py`: old.reddit.com listing pages -> `Post`, matching the JSON parser."""

import pytest
from conftest import (
    OLD_REDDIT,
    old_reddit_html,
    old_reddit_thread_html,
    reddit_comment,
    reddit_submission,
)

from social_scraper.htmltree import parse_html
from social_scraper.reddit.oldhtml import next_page, parse_old_listing, parse_old_thread
from social_scraper.reddit.parse import REDDIT_BASE, parse_thing

T = 1790640000.0


def only(children, **kw):
    posts, _ = parse_old_listing(old_reddit_html(children), **kw)
    assert len(posts) == 1
    return posts[0]


def test_a_self_post_in_a_listing_reads_as_the_json_parser_reads_it_but_its_text():
    thing = reddit_submission("1wsuydk", T, selftext="body text")
    post = only([thing])
    want = parse_thing(thing)
    assert post.external_id == want.external_id == "1wsuydk"
    assert post.kind == "submission"
    assert post.channel == "wallstreetbets"
    assert post.created_at == want.created_at
    assert post.author.name == "someone" and post.author.hash == want.author.hash
    # The listing's expando is an empty placeholder (saved page, 2026-12-23).
    assert post.title == "Post 1wsuydk" and post.body is None and post.body_unread
    assert post.url == want.url == REDDIT_BASE + "/r/wallstreetbets/comments/1wsuydk/post/"
    assert post.flair == "Discussion"
    assert post.engagement.score == 10 and post.engagement.comments == 2
    assert post.engagement.upvote_ratio is None  # old Reddit does not show it
    assert post.raw == {
        "permalink": "/r/wallstreetbets/comments/1wsuydk/post/",
        "domain": "self.wallstreetbets",
        "is_self": True,
        "over_18": False,
        "stickied": False,
    }


def test_a_link_post_has_a_title_and_no_body():
    post = only([reddit_submission("l1", T, is_self=False, domain="example.com", selftext="")])
    assert post.title == "Post l1" and post.body is None and not post.body_unread
    assert post.raw["is_self"] is False and post.raw["domain"] == "example.com"


def test_a_post_page_gives_the_post_with_its_text():
    thing = reddit_submission("s1", T, selftext="calls & puts <3")
    post = parse_old_thread(old_reddit_thread_html(thing, [reddit_comment("c", T)]), "s1")
    assert post.external_id == "s1" and post.kind == "submission"
    assert post.title == "Post s1" and post.body == "calls & puts <3" and not post.body_unread
    assert post.engagement.score == 10 and post.url == parse_thing(thing).url


def test_a_post_page_holding_another_post_gives_none():
    page = old_reddit_thread_html(reddit_submission("other", T, selftext="x"))
    assert parse_old_thread(page, "s1") is None


def test_a_post_page_with_no_post_table_raises():
    with pytest.raises(ValueError):
        parse_old_thread("<html><body>Whoa there, pardner!</body></html>", "s1")


def test_stickied_and_nsfw_flags_come_from_the_markup():
    post = only([reddit_submission("s1", T, stickied=True, over_18=True)])
    assert post.raw["stickied"] is True and post.raw["over_18"] is True


def test_a_comment_reads_as_the_json_parser_reads_it():
    thing = reddit_comment("pcpft3j", T)
    post = only([thing])
    want = parse_thing(thing)
    assert post.external_id == want.external_id == "t1_pcpft3j"
    assert post.kind == "comment"
    assert post.created_at == want.created_at
    assert post.parent_id == want.parent_id == "abc123"
    assert post.title is None and post.body == "comment pcpft3j"
    assert post.url == want.url
    assert post.engagement.score == 3  # the `unvoted` score, not the dislike/like variants
    assert post.raw["link_title"] == "Daily Discussion"
    assert post.raw["stickied"] is False


def test_bots_promoted_posts_and_removed_content_are_skipped():
    posts, _ = parse_old_listing(
        old_reddit_html(
            [
                reddit_submission("a", T),
                reddit_submission("bot", T, author="AutoModerator"),
                reddit_submission("ad", T, promoted=True),
                reddit_submission("gone", T, title="[removed]", selftext=""),
                reddit_comment("c", T),
                reddit_comment("dead", T, body="[deleted]"),
            ]
        ),
        frozenset({"automoderator"}),
    )
    assert [p.external_id for p in posts] == ["a", "t1_c"]


def test_a_deleted_author_becomes_anonymous():
    post = only([reddit_comment("c", T, author="[deleted]")])
    assert post.author.name is None and post.author.hash is None


def test_a_comments_nested_replies_are_not_read_twice():
    html = old_reddit_html([reddit_comment("top", T)]).replace(
        '<div class="child"></div>',
        '<div class="child">' + old_reddit_html([reddit_comment("reply", T)]) + "</div>",
    )
    posts, _ = parse_old_listing(html)
    assert [p.external_id for p in posts] == ["t1_top"]


def test_the_next_page_is_the_next_buttons_link():
    nxt = OLD_REDDIT + "/r/wallstreetbets/new/?count=25&after=t3_a"
    _, url = parse_old_listing(old_reddit_html([reddit_submission("a", T)], nxt))
    assert url == nxt


def test_the_last_page_has_no_next():
    assert parse_old_listing(old_reddit_html([reddit_submission("a", T)]))[1] is None


@pytest.mark.parametrize(
    "href",
    [
        "https://evil.example/r/x/new/?after=t3_a",
        "http://old.reddit.com/r/x/new/?after=t3_a",  # downgraded to plain http
        "/r/x/new/?after=t3_a",
        "javascript:alert(1)",
    ],
)
def test_a_next_link_off_old_reddit_over_https_is_ignored(href):
    root = parse_html(f'<span class="next-button"><a href="{href}">next</a></span>')
    assert next_page(root) is None


def test_an_empty_listing_is_no_posts_not_an_error():
    assert parse_old_listing(old_reddit_html([])) == ([], None)


@pytest.mark.parametrize(
    "html",
    ["", "<html><body>You've been blocked by network security.</body></html>"],
)
def test_a_page_that_is_no_listing_raises(html):
    with pytest.raises(ValueError):
        parse_old_listing(html)


def test_an_entry_missing_its_time_is_skipped():
    html = old_reddit_html([reddit_submission("a", T)]).replace("data-timestamp=", "data-x=")
    assert parse_old_listing(html) == ([], None)
