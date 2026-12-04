# Agent Notes and Guidelines

This file contains important context and instructions for AI agents working on this repository.

## Linting and Formatting
- **Always run `ruff` before committing:** The CI pipeline enforces strict linting and formatting rules via `ruff`. 
- Before committing and pushing any code changes, always run:
  ```bash
  python -m ruff check --fix .
  python -m ruff format .
  ```
  This ensures that unused imports, missing or unused `noqa` directives, and formatting inconsistencies are automatically resolved without breaking the build.

## Storage Backend
- **Cache Backends:** The project supports multiple persistent cache backends via the `cache_backend` argument (`"mdbx"`, `"sqlite"`).
- **Default is `libmdbx`:** The default and recommended persistent disk cache relies on `libmdbx` (using the `mdbx-py` python package, imported as `mdbx`). 
- **LMDB was removed:** the `lmdb` backend segfaulted under parallel load on free-threaded Python (3.14t) and has been deleted. Do not reintroduce it; use `mdbx` or `sqlite`.

## Documentation Site
- **Sphinx with a local Astryx theme:** the site is static HTML with no React at runtime. The theme is `docs/_themes/astryx`, and `docs/_ext/astryx_theme.py` gives its templates the navigation data.
- **Generated files:** `docs/_themes/astryx/components.html` and `docs/_themes/astryx/static/astryx/` come from real Astryx components. Do not edit them. Edit `docs/_theme_src/docsTheme.ts` (theme) or `docs/_theme_src/build.mjs` (components), run `npm install` once, then `npm run docs:theme`, and commit the output. Building the docs itself needs Python only.
- **Hand-written files:** `layout.html`, `static/docs.css` and `static/docs.js`. Style with Astryx tokens (`var(--color-*)`, `var(--spacing-*)`).
- **Check with CI's command:** `python -m sphinx -b html -W --keep-going docs docs/_build/html`.
- The Astryx block below is written for React apps. Its template and `<div>` rules do not apply to this site.

<!-- ASTRYX:START -->
Astryx v0.7.18 · 174 components
CLI: run every command as `npx astryx <cmd>` (shown below as `astryx ...`).

SETUP (once, in app entry e.g. main.tsx) — without these, components render unstyled:
  import "@astryxdesign/core/reset.css";
  import "@astryxdesign/core/astryx.css";

WORKFLOW — start every page from a template, never from scratch:
1. `astryx build "<idea>"` — names the template to scaffold from and the parts it lacks.
2. `astryx template <name> <path>` — scaffold it; keep its frame, gap and padding; replace the content.
3. `astryx component <Name>` to read props before using one; `astryx template <Block>` prints a block example to read for a part it lacks. Astryx names differ from other libraries: buttons, badges, tokens and tabs take their text in `label` (Text, Heading and Link take children), booleans start with `is` or `has` (`isOpen`, `isDisabled`), and every input takes `value` and `onChange`.
Changing an existing page? Keep it: skip step 2 and add components inside its sections; read a block example when it helps.
Before you deliver a build, run `astryx doctor --built <dir>`; don't deliver it if it fails.
When asked to share a page as one file, run `astryx experimental export <page.tsx>`: the file opens anywhere and its controls work; `--reverse` gets the source back.

RULES:
- No <div> — components handle all layout and spacing.
- Read `astryx docs layout` before changing a template's frame.
- Dense data = rows (Table, List/Item), not Card-wrapped lists. Badge = counts only.
- Style with component props first, then tokens (var(--color-*|--spacing-*|--radius-*)). No raw hex/px. No StyleX/Tailwind compiler here — don't use xstyle/utility classes directly. Some templates use StyleX and need a compiler plugin; see `astryx docs styling-overview`.
- Palettes and custom colors go through the theme, never :root overrides; so does a denser or roomier app, never gap and padding changes page by page. A change to one kind of part (the sidebar, its selected item, the gaps in a form) is a theme change too, not props on one page. Run `astryx theme add <slug>` to import; in code, extend an imported theme to customize it; `theme eject <slug>` only forks source. See `astryx docs theme`.
- SELF-CHECK: re-read the file; replace any raw <div>/<span>, imported .css/@apply, or hardcoded #hex/px with the component or a token.

`astryx help` lists every command. Key ones beyond the workflow:
  search "<query>"   find any component / hook / doc / template
  discover <words>   integrations you could add
  docs <topic>       getting-started, principles, tokens, theme … (`astryx docs` lists all)
  docs cli           commands and API reference
  docs authoring     build an integration package, and every field it holds
  upgrade --from <old version> --apply   run after a dependency bump
To remove this block, run `astryx init --remove-agents`, which removes it from the agent files at the project root and in the folder you run it in; from any other file it leaves, delete everything from ASTRYX:START to ASTRYX:END.
<!-- ASTRYX:END -->
