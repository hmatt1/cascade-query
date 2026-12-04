/**
 * Regenerates the Astryx half of the Sphinx theme in docs/_themes/astryx.
 *
 * The docs site is static HTML, so it cannot mount Astryx's React components.
 * This script renders them once, with placeholders where the content goes, and
 * writes the markup out as Jinja macros. The CSS those macros need is copied
 * from the packages, minus the rules for components the site does not use.
 *
 * The output is committed: building the docs needs Python only. Run
 * `npm run docs:theme` after upgrading Astryx or editing docsTheme.ts.
 */
import {execFileSync} from 'node:child_process';
import {cpSync, mkdirSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {dirname, join, resolve} from 'node:path';
import {fileURLToPath, pathToFileURL} from 'node:url';

import {
  BreadcrumbItem,
  Breadcrumbs,
  Button,
  Icon,
  IconButton,
  Outline,
  SideNav,
  SideNavItem,
  SideNavSection,
  TextInput,
  TopNav,
  TopNavHeading,
} from '@astryxdesign/core';
import {Theme} from '@astryxdesign/core/theme';
import {Moon, Sun} from 'lucide-react';
import postcss from 'postcss';
import {createElement as h} from 'react';
import {renderToStaticMarkup} from 'react-dom/server';

const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, '../..');
const themeDir = resolve(here, '../_themes/astryx');
const out = join(themeDir, 'static/astryx');
const cache = join(root, 'node_modules/.cache/docs-theme');
const require = createRequire(import.meta.url);

// -- 1. Compile the theme ----------------------------------------------------

rmSync(cache, {recursive: true, force: true});
rmSync(out, {recursive: true, force: true});
mkdirSync(cache, {recursive: true});
mkdirSync(out, {recursive: true});
execFileSync(
  process.execPath,
  [
    join(root, 'node_modules/@astryxdesign/cli/clients/cli/bin/astryx.mjs'),
    'theme',
    'build',
    join(here, 'docsTheme.ts'),
    '--out',
    join(cache, 'theme.css'),
  ],
  {cwd: root, stdio: 'inherit'},
);
const built = await import(pathToFileURL(join(cache, 'cascade-docs.js')).href);
const theme = built.cascadeDocsTheme;
if (!theme) throw new Error('The built theme no longer exports cascadeDocsTheme');

// -- 2. Render the components to Jinja macros --------------------------------

const WRAPPER = /^<div ([^>]*data-astryx-theme="[^>]*)>([\s\S]*)<\/div>$/;
const render = element => {
  const html = renderToStaticMarkup(h(Theme, {theme}, element));
  const match = WRAPPER.exec(html);
  if (!match) throw new Error(`Unexpected Theme wrapper: ${html.slice(0, 200)}`);
  return {rootAttrs: match[1], html: match[2]};
};

/** Render, then swap each placeholder for the Jinja expression it stands for. */
const macro = (signature, element, replacements = {}) => {
  let {html} = render(element);
  for (const [from, to] of Object.entries(replacements)) {
    if (!html.includes(from)) {
      throw new Error(`${signature}: no "${from}" in the rendered markup`);
    }
    html = html.replaceAll(from, to);
  }
  const leftover = /__[A-Z]+__|_R_\w+_/.exec(html);
  if (leftover) throw new Error(`${signature}: ${leftover[0]} was not replaced`);
  return `{% macro ${signature} -%}\n${html}\n{%- endmacro %}`;
};

const LABEL = {__LABEL__: '{{ label|e }}'};
const HREF = {__HREF__: '{{ href|e }}'};
const noop = () => {};
const icon = name => h(Icon, {icon: name});

const navItem = isSelected =>
  h(SideNavItem, {label: '__LABEL__', href: '__HREF__', isSelected});

/** The nested item is the one that carries the depth-aware inline padding. */
const nested = isSelected => {
  const {html} = render(
    h(SideNavItem, {label: 'p', collapsible: true}, navItem(isSelected)),
  );
  const start = html.lastIndexOf('<a ');
  return html.slice(start, html.indexOf('</a>', start) + 4);
};
const nestedMacro = (name, isSelected) => {
  const html = nested(isSelected);
  if (!html.includes('1 * var(--spacing-6)')) {
    throw new Error('SideNavItem no longer indents nested items inline');
  }
  return `{% macro ${name}(label, href, depth) -%}\n${html
    .replace('1 * var(--spacing-6)', '{{ depth }} * var(--spacing-6)')
    .replace('__LABEL__', LABEL.__LABEL__)
    .replace('__HREF__', HREF.__HREF__)}\n{%- endmacro %}`;
};

/** The row of an item with children: a link plus its expand button. */
const group = isSelected => {
  const {html} = render(
    h(
      SideNavItem,
      {label: '__LABEL__', href: '__HREF__', isSelected, collapsible: true},
      h('i', null, '__CHILDREN__'),
    ),
  );
  return html
    .replace('<i>__CHILDREN__</i>', '{{ children }}')
    .replace(/_R_\w+?_-/g, '{{ id }}-')
    .replace('aria-label="Collapse __LABEL__"', 'aria-label="Toggle {{ label|e }}"')
    .replace('aria-expanded="true"', `aria-expanded="{{ 'true' if open else 'false' }}"`)
    .replace('aria-hidden="false"', `data-nav-children{{ '' if open else ' hidden' }}`)
    .replaceAll('__LABEL__', LABEL.__LABEL__)
    .replaceAll('__HREF__', HREF.__HREF__);
};
const groupMacro = (name, isSelected) =>
  `{% macro ${name}(label, href, id, open, children) -%}\n${group(isSelected)}\n{%- endmacro %}`;

/** Outline items are indented by level, so render one of each. */
const outline = render(
  h(Outline, {
    label: 'On this page',
    density: 'compact',
    items: [
      {id: 'active', label: 'active', level: 2},
      {id: '__HREF__', label: '__LABEL__', level: 2},
      {id: '__HREF__', label: '__LABEL__', level: 3},
    ],
  }),
).html;
const outlineItems = outline.match(/<li[\s\S]*?<\/li>/g);
const outlineItem = html =>
  html.replace('#__HREF__', HREF.__HREF__).replace('__LABEL__', LABEL.__LABEL__);
const [outlineOpen, outlineClose] = [
  outline.slice(0, outline.indexOf('<li')),
  outline.slice(outline.lastIndexOf('</li>') + 5),
];

const {rootAttrs} = render(h('i'));
const iconButton = (name, label, iconElement, variant = 'ghost') =>
  macro(
    `${name}(attrs='')`,
    h(IconButton, {label, variant, icon: iconElement, 'data-attrs': '__ATTRS__'}),
    {'data-attrs="__ATTRS__"': '{{ attrs }}'},
  );

const macros = [
  `{% set root_attrs = '${rootAttrs}' %}`,
  macro(
    'top_nav(heading, end)',
    h(TopNav, {label: 'Site', heading: '__HEADING__', endContent: '__END__'}),
    {__HEADING__: '{{ heading }}', __END__: '{{ end }}'},
  ),
  macro(
    'top_nav_heading(label, href)',
    h(TopNavHeading, {heading: '__LABEL__', headingHref: '__HREF__'}),
    {...LABEL, ...HREF},
  ),
  iconButton('menu_button', 'Open navigation', icon('menu')),
  iconButton('close_button', 'Close navigation', icon('close')),
  iconButton('dark_button', 'Switch to dark mode', h(Icon, {icon: Moon})),
  iconButton('light_button', 'Switch to light mode', h(Icon, {icon: Sun})),
  macro(
    'link_button(label, href)',
    h(Button, {label: '__LABEL__', href: '__HREF__', variant: 'ghost'}),
    {...LABEL, ...HREF},
  ),
  macro(
    'search_field(id)',
    h(TextInput, {
      label: 'Search the docs',
      isLabelHidden: true,
      type: 'search',
      htmlName: 'q',
      value: '',
      onChange: noop,
      placeholder: 'Search',
      startIcon: 'search',
      autoComplete: 'off',
      id: '__ID__',
    }),
    {__ID__: '{{ id }}'},
  ),
  macro('side_nav(children)', h(SideNav, {}, '__CHILDREN__'), {
    __CHILDREN__: '{{ children }}',
    [/id="_R_\w+_"/.exec(render(h(SideNav, {}, 'x')).html)[0]]: 'id="side-nav"',
  }),
  (() => {
    const {html} = render(
      h(SideNavSection, {title: '__LABEL__'}, h('i', null, '__CHILDREN__')),
    );
    return `{% macro side_nav_section(label, id, children) -%}\n${html
      .replace('<i>__CHILDREN__</i>', '{{ children }}')
      .replace(/_R_\w+?_-/g, '{{ id }}-')
      .replaceAll('__LABEL__', LABEL.__LABEL__)}\n{%- endmacro %}`;
  })(),
  macro('side_nav_item(label, href)', navItem(false), {...LABEL, ...HREF}),
  macro('side_nav_item_selected(label, href)', navItem(true), {...LABEL, ...HREF}),
  nestedMacro('side_nav_child', false),
  nestedMacro('side_nav_child_selected', true),
  groupMacro('side_nav_group', false),
  groupMacro('side_nav_group_selected', true),
  `{% macro outline(children) -%}\n${outlineOpen}{{ children }}${outlineClose}\n{%- endmacro %}`,
  `{% macro outline_item_2(label, href) -%}\n${outlineItem(outlineItems[1])}\n{%- endmacro %}`,
  `{% macro outline_item_3(label, href) -%}\n${outlineItem(outlineItems[2])}\n{%- endmacro %}`,
  macro('breadcrumbs(children)', h(Breadcrumbs, {}, '__CHILDREN__'), {
    __CHILDREN__: '{{ children }}',
  }),
  macro(
    'breadcrumb(label, href)',
    h(BreadcrumbItem, {href: '__HREF__'}, '__LABEL__'),
    {...LABEL, ...HREF},
  ),
  macro(
    'breadcrumb_current(label)',
    h(BreadcrumbItem, {isCurrent: true}, '__LABEL__'),
    LABEL,
  ),
];

const banner =
  'Generated by docs/_theme_src/build.mjs from Astryx components. Do not edit; run `npm run docs:theme`.';
const template = `{# ${banner} #}\n${macros.join('\n\n')}\n`;
writeFileSync(join(themeDir, 'components.html'), template);

// -- 3. Collect the CSS the macros use ---------------------------------------

const used = new Set(template.match(/[A-Za-z][\w-]*/g));

/** Drop rules that can only match a component the macros never render. */
const prune = css => {
  const sheet = postcss.parse(css);
  sheet.walkRules(rule => {
    if (rule.parent.type === 'atrule' && /keyframes$/.test(rule.parent.name)) return;
    const live = rule.selectors.filter(selector =>
      (selector.match(/\.(?:x[0-9a-z]+|astryx-[\w-]+|xds-[\w-]+)/g) ?? []).every(name =>
        used.has(name.slice(1)),
      ),
    );
    if (live.length === 0) rule.remove();
    else if (live.length < rule.selectors.length) rule.selectors = live;
  });
  const text = sheet.toString();
  sheet.walkAtRules(rule => {
    if (rule.name !== 'property' && !/keyframes$/.test(rule.name)) return;
    if (text.split(rule.params).length <= 2) rule.remove();
  });
  sheet.walkComments(comment => comment.remove());
  let emptied;
  do {
    emptied = false;
    sheet.walkAtRules(rule => {
      if (rule.nodes?.length === 0) {
        rule.remove();
        emptied = true;
      }
    });
  } while (emptied);
  return `/* Copyright (c) Meta Platforms, Inc. and affiliates. MIT License. */
/* ${banner} */\n${sheet.toString()}\n`;
};

const read = specifier => readFileSync(require.resolve(specifier), 'utf8');
writeFileSync(join(out, 'reset.css'), read('@astryxdesign/core/reset.css'));
writeFileSync(join(out, 'astryx.css'), prune(read('@astryxdesign/core/astryx.css')));
writeFileSync(
  join(out, 'theme.css'),
  prune(readFileSync(join(cache, 'theme.css'), 'utf8')),
);

const fonts = dirname(require.resolve('@astryxdesign/theme-neutral/fonts.css'));
cpSync(join(fonts, 'fonts.css'), join(out, 'fonts.css'));
cpSync(join(fonts, 'fonts'), join(out, 'fonts'), {recursive: true});

// Icons for content Sphinx renders itself, as masks docs.css can tint.
const ICONS = ['info', 'success', 'warning', 'error', 'copy', 'check', 'chevronRight'];
const icons = ICONS.map(name => {
  const svg = /<svg[\s\S]*<\/svg>/.exec(render(icon(name)).html)[0];
  const plain = svg.replace(/ (class|aria-hidden)="[^"]*"/g, '');
  return `  --icon-${name}: url("data:image/svg+xml,${encodeURIComponent(plain)}");`;
});
writeFileSync(join(out, 'icons.css'), `/* ${banner} */\n:root {\n${icons.join('\n')}\n}\n`);

console.log(`Wrote ${macros.length - 1} macros and their CSS to docs/_themes/astryx`);
