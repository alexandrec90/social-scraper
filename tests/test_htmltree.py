"""`htmltree.py`: the forgiving DOM the HTML-read sites share."""

from social_scraper.htmltree import Element, parse_html, text_of


def test_parse_html_builds_a_tree_with_classes_and_attributes():
    root = parse_html("<div class='a b' id='x'><p>one</p><br><p>two</p></div>")
    div = root.find("div")
    assert isinstance(div, Element)
    assert div.has_class("a") and div.classes == frozenset({"a", "b"})
    assert div.attrs["id"] == "x"
    assert [p.tag for p in div.find_all("p")] == ["p", "p"]


def test_an_unmatched_end_tag_closes_nothing_and_an_unclosed_one_is_kept():
    root = parse_html("<div><span>a</p>b</div><i>c")
    assert text_of(root.find("div")) == "ab"
    assert root.find("i") is not None


def test_text_of_breaks_lines_at_blocks_and_skips_scripts():
    root = parse_html("<div>a<script>var b = 1;</script> c<p>d</p>e<br>f</div>")
    assert text_of(root) == "a c\nd\ne\nf"


def test_text_of_drops_what_the_caller_names():
    root = parse_html("<div>keep<blockquote>quoted</blockquote></div>")
    assert text_of(root, lambda el: el.tag == "blockquote") == "keep"


def test_find_is_none_when_nothing_matches():
    assert parse_html("<p>x</p>").find("div") is None
