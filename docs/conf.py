"""Sphinx configuration for the Cascade Query documentation site."""

from __future__ import annotations

import importlib.metadata
import os
import shutil
import sys
import tempfile
from pathlib import Path

from sphinx_gallery.sorting import ExplicitOrder, FileNameSortKey

sys.path.insert(0, str(Path(__file__).resolve().parent / "_ext"))

# -- Project information -----------------------------------------------------

project = "Cascade Query"
author = "Cascade Query Contributors"
copyright = "2026, Cascade Query Contributors"

try:
    release = importlib.metadata.version("query-cascade")
except importlib.metadata.PackageNotFoundError:
    release = "0.5.0"
version = ".".join(release.split(".")[:2])

# -- General configuration ---------------------------------------------------

extensions = [
    "astryx_theme",
    "sphinx.ext.autodoc",
    "sphinx.ext.autosummary",
    "sphinx.ext.intersphinx",
    "sphinx.ext.napoleon",
    "sphinx.ext.viewcode",
    "myst_parser",
    "sphinx_autodoc_typehints",
    "sphinx_copybutton",
    "sphinx_design",
    "sphinx_gallery.gen_gallery",
    "sphinxcontrib.mermaid",
]

templates_path = ["_templates"]
exclude_patterns = [
    "_build",
    "_ext",
    "_theme_src",
    "_themes",
    "Thumbs.db",
    ".DS_Store",
    "formal/*.tla",
    "formal/*.cfg",
]

source_suffix = {
    ".rst": "restructuredtext",
    ".md": "markdown",
}

suppress_warnings = [
    "config.cache",
]

# -- MyST-Parser configuration -----------------------------------------------

myst_enable_extensions = [
    "colon_fence",
    "deflist",
    "fieldlist",
    "tasklist",
]
myst_fence_as_directive = ["mermaid"]
myst_heading_anchors = 3

# -- Autodoc & Autosummary configuration -------------------------------------

autosummary_generate = True
autodoc_member_order = "bysource"
autodoc_default_options = {
    "show-inheritance": True,
}
napoleon_google_docstring = True
napoleon_numpy_docstring = True
napoleon_use_param = True
napoleon_use_rtype = True
always_use_bars_union = True
typehints_defaults = "comma"

# -- Intersphinx configuration -----------------------------------------------

intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
}

# -- Sphinx-Gallery configuration --------------------------------------------

_ORIG_CWD = os.getcwd()
_ACTIVE_EXAMPLE_TMPDIR: str | None = None


def _isolate_example_cwd(gallery_conf: dict, fname: str) -> None:
    """Run each gallery example in an isolated temp directory.

    Mirrors ``tests/test_examples.py`` so examples that create persistent disk
    caches in the working directory never pollute the repository or leak state
    into subsequent examples.
    """
    global _ACTIVE_EXAMPLE_TMPDIR
    os.chdir(_ORIG_CWD)
    if _ACTIVE_EXAMPLE_TMPDIR is not None:
        shutil.rmtree(_ACTIVE_EXAMPLE_TMPDIR, ignore_errors=True)
    _ACTIVE_EXAMPLE_TMPDIR = tempfile.mkdtemp(prefix="cascade_gallery_")
    os.chdir(_ACTIVE_EXAMPLE_TMPDIR)


def _restore_cwd(app, exception) -> None:
    global _ACTIVE_EXAMPLE_TMPDIR
    os.chdir(_ORIG_CWD)
    if _ACTIVE_EXAMPLE_TMPDIR is not None:
        shutil.rmtree(_ACTIVE_EXAMPLE_TMPDIR, ignore_errors=True)
        _ACTIVE_EXAMPLE_TMPDIR = None


_EXAMPLE_SUBSECTIONS = [
    "../examples/01_basics",
    "../examples/02_persistence_and_caching",
    "../examples/03_concurrency_and_async",
    "../examples/04_collections_and_incremental",
    "../examples/05_fixed_points_and_cycles",
    "../examples/06_observability_and_real_world",
]

_use_subsection_order = all(
    (Path(__file__).resolve().parent / sub).is_dir() for sub in _EXAMPLE_SUBSECTIONS
)

sphinx_gallery_conf = {
    "examples_dirs": ["../examples"],
    "gallery_dirs": ["auto_examples"],
    "filename_pattern": r"[/\\].*\.py",
    "image_scrapers": (),
    "capture_repr": (),
    "download_all_examples": False,
    "remove_config_comments": True,
    "min_reported_time": 2,
    "within_subsection_order": FileNameSortKey,
    "reset_modules": (_isolate_example_cwd,),
    "nested_sections": True,
    "abort_on_example_error": True,
    "default_thumb_file": str(
        Path(__file__).resolve().parent / "_static" / "example_thumb.png"
    ),
}

if _use_subsection_order:
    sphinx_gallery_conf["subsection_order"] = ExplicitOrder(_EXAMPLE_SUBSECTIONS)

# -- HTML output (Astryx) ----------------------------------------------------

# The theme is in _themes/astryx. Its component markup and CSS are generated
# from the Astryx packages: see _theme_src/build.mjs.
html_theme = "astryx"
html_theme_path = ["_themes"]
html_title = f"Cascade Query {release}"
html_static_path = ["_static"]

html_theme_options = {
    "source_repository": "https://github.com/hmatt1/cascade-query",
    "source_branch": "main",
    "navigation_with_keys": True,
}

# Long signatures put one parameter on each line.
maximum_signature_line_length = 80
# Name methods in the page outline without repeating their class.
toc_object_entries_show_parents = "hide"

# -- Mermaid configuration ---------------------------------------------------

# Size diagrams to their content instead of a fixed 500px box.
mermaid_height = "auto"

# -- Sphinx-copybutton configuration -----------------------------------------

copybutton_prompt_text = r">>> |\.\.\. |\$ "
copybutton_prompt_is_regexp = True


def setup(app) -> None:
    app.connect("build-finished", _restore_cwd)
