"""Feeds the Astryx theme in ``docs/_themes/astryx``.

Sphinx hands themes its navigation as finished HTML. The theme draws it with
Astryx component markup instead, so this extension passes the same trees to the
templates as plain data.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from docutils import nodes
from sphinx import addnodes
from sphinx.application import Sphinx
from sphinx.environment.adapters.toctree import document_toc, global_toctree_for_doc


@dataclass
class NavItem:
    """One link in the side navigation, with the pages below it."""

    label: str
    href: str
    selected: bool = False
    children: list[NavItem] = field(default_factory=list)

    @property
    def open(self) -> bool:
        """Whether the current page is this item or one below it."""
        return self.selected or any(child.open for child in self.children)


@dataclass
class NavSection:
    """A captioned toctree."""

    label: str
    items: list[NavItem] = field(default_factory=list)


def _nav_items(bullet_list: nodes.Element) -> list[NavItem]:
    items = []
    for entry in bullet_list.children:
        reference = next(entry.findall(nodes.reference))
        children = [
            item
            for child in entry.children
            if isinstance(child, nodes.bullet_list)
            for item in _nav_items(child)
        ]
        if reference["anchorname"]:
            # A page with several top-level headings, like the gallery index,
            # lists each one and nests its subpages under the last. Keep the
            # pages and leave the headings to the page's own outline.
            items.extend(children)
            continue
        items.append(
            NavItem(
                label=reference.astext(),
                href=reference["refuri"] or "#",
                selected="current" in reference["classes"],
                children=children,
            )
        )
    return items


def _navigation(app: Sphinx, pagename: str) -> list[NavSection]:
    toctree = global_toctree_for_doc(
        app.env,
        pagename,
        app.builder,
        tags=app.tags,
        collapse=False,
        includehidden=True,
        # The whole tree: groups collapse, so the toctrees' own depths do not apply.
        maxdepth=-1,
        titles_only=True,
    )
    sections: list[NavSection] = []
    for node in toctree.children if toctree is not None else ():
        if isinstance(node, nodes.title):
            sections.append(NavSection(node.astext()))
        elif isinstance(node, nodes.bullet_list):
            if not sections:
                sections.append(NavSection(app.config.project))
            sections[-1].items.extend(_nav_items(node))
    return sections


def _outline(app: Sphinx, pagename: str) -> list[dict[str, Any]]:
    """The page's headings after its title, as a flat list with levels 2 and 3."""
    items: list[dict[str, Any]] = []

    def visit(node: nodes.Element, level: int) -> None:
        for child in node.children:
            if isinstance(child, nodes.bullet_list):
                visit(child, level + 1)
            elif isinstance(child, nodes.list_item):
                visit(child, level)
            elif isinstance(child, addnodes.compact_paragraph) and level <= 3:
                reference = next(child.findall(nodes.reference))
                if reference["anchorname"]:
                    items.append(
                        {
                            "label": reference.astext(),
                            "href": reference["anchorname"],
                            "level": max(level, 2),
                        }
                    )

    if pagename in app.env.tocs:
        visit(document_toc(app.env, pagename, app.tags), 1)
    return items


def _source_url(app: Sphinx, pagename: str) -> str | None:
    """Where the page's source lives on GitHub, or None if it is generated."""
    options = app.config.html_theme_options
    repository = options.get("source_repository")
    if not repository or pagename not in app.env.found_docs:
        return None
    srcdir = Path(app.srcdir)
    if pagename.startswith("auto_examples/"):
        source = (
            srcdir.parent / "examples" / f"{pagename.removeprefix('auto_examples/')}.py"
        )
    elif pagename.startswith("api/generated/"):
        return None
    else:
        source = Path(app.env.doc2path(pagename))
    if not source.is_file():
        return None
    path = source.relative_to(srcdir.parent).as_posix()
    branch = options.get("source_branch", "main")
    return f"{repository.rstrip('/')}/blob/{branch}/{path}"


def _add_context(
    app: Sphinx,
    pagename: str,
    templatename: str,
    context: dict[str, Any],
    doctree: nodes.document | None,
) -> None:
    context["nav_sections"] = _navigation(app, pagename)
    context["outline_items"] = _outline(app, pagename)
    context["source_url"] = _source_url(app, pagename)


def _wrap_tables(app: Sphinx, doctree: nodes.document, docname: str) -> None:
    """Give each table its own scroller, so a wide one never widens the page."""
    for table in list(doctree.findall(nodes.table)):
        wrapper = nodes.container(classes=["docs-table"])
        table.replace_self(wrapper)
        wrapper += table


def _add_assets(app: Sphinx) -> None:
    if app.builder.format == "html":
        # After the stylesheets of the other extensions, which it restyles.
        app.add_css_file("docs.css", priority=900)
        app.add_js_file("docs.js", priority=900, loading_method="defer")


def setup(app: Sphinx) -> dict[str, Any]:
    app.connect("builder-inited", _add_assets)
    app.connect("doctree-resolved", _wrap_tables)
    app.connect("html-page-context", _add_context)
    return {"parallel_read_safe": True, "parallel_write_safe": True}
