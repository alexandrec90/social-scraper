"""A forgiving DOM over stdlib `html.parser`, for the sites read as HTML.

HFBoards serves no JSON, and Reddit refuses its `.json` listings to this network
(2026-12-22), so both are parsed from the page. `parse_html` builds a tree that tolerates
the unclosed tags real pages are full of; `text_of` reads its visible text.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from html.parser import HTMLParser

VOID = frozenset("area base br col embed hr img input link meta param source track wbr".split())
SKIP = frozenset({"script", "style", "noscript", "template"})
BLOCK = frozenset(
    "address article aside blockquote dd div dl dt figure footer h1 h2 h3 h4 h5 h6 "
    "header li ol p pre section table tbody td tr ul".split()
)
_SPACES = re.compile(r"[ \t\r\f\v\xa0]+")
_BLANK_LINES = re.compile(r"\n{3,}")


@dataclass
class Element:
    tag: str
    attrs: dict[str, str]
    children: list[Element | str] = field(default_factory=list)

    @property
    def classes(self) -> frozenset[str]:
        return frozenset(self.attrs.get("class", "").split())

    def has_class(self, name: str) -> bool:
        return name in self.classes

    def iter(self) -> Iterator[Element]:
        """Every element below this one, depth first, in document order."""
        for child in self.children:
            if isinstance(child, Element):
                yield child
                yield from child.iter()

    def find(self, tag: str | None = None, cls: str | None = None) -> Element | None:
        return next(self.find_all(tag, cls), None)

    def find_all(self, tag: str | None = None, cls: str | None = None) -> Iterator[Element]:
        for el in self.iter():
            if (tag is None or el.tag == tag) and (cls is None or el.has_class(cls)):
                yield el


class _TreeBuilder(HTMLParser):
    """An end tag closes up to its nearest open match, or nothing."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.root = Element("#root", {})
        self.stack = [self.root]

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        el = Element(tag, {k: v or "" for k, v in attrs})
        self.stack[-1].children.append(el)
        if tag not in VOID:
            self.stack.append(el)

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.stack[-1].children.append(Element(tag, {k: v or "" for k, v in attrs}))

    def handle_endtag(self, tag: str) -> None:
        for i in range(len(self.stack) - 1, 0, -1):
            if self.stack[i].tag == tag:
                del self.stack[i:]
                return

    def handle_data(self, data: str) -> None:
        self.stack[-1].children.append(data)


def parse_html(html: str) -> Element:
    builder = _TreeBuilder()
    builder.feed(html)
    builder.close()
    return builder.root


def _keep(_el: Element) -> bool:
    return False


def text_of(el: Element, drop: Callable[[Element], bool] = _keep) -> str:
    """Visible text: block elements and `<br>` break lines, runs of spaces collapse."""
    parts: list[str] = []

    def walk(node: Element) -> None:
        for child in node.children:
            if isinstance(child, str):
                parts.append(child)
                continue
            if child.tag in SKIP or drop(child):
                continue
            if child.tag == "br":
                parts.append("\n")
                continue
            block = child.tag in BLOCK
            if block:
                parts.append("\n")
            walk(child)
            if block:
                parts.append("\n")

    walk(el)
    lines = [_SPACES.sub(" ", line).strip() for line in "".join(parts).split("\n")]
    joined = "\n".join(lines)
    return _BLANK_LINES.sub("\n\n", joined).strip()
