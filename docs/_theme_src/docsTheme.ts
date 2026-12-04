import {defineTheme} from '@astryxdesign/core/theme';
import {neutralTheme} from '@astryxdesign/theme-neutral';

/**
 * The documentation site's Astryx theme: neutral, set for reading.
 *
 * Neutral's 14px body suits dense app screens. Docs are mostly prose, so the
 * type ramp starts at 16px, and the navigation steps back down one size.
 */
export const docsTheme = defineTheme({
  name: 'cascade-docs',
  extends: neutralTheme,
  typography: {
    scale: {base: 16, ratio: 1.125},
    body: {
      family: 'Figtree',
      fallbacks:
        '-apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif',
    },
    heading: {
      family: 'Figtree',
      fallbacks:
        '-apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif',
    },
  },
  components: {
    'side-nav-item': {base: {fontSize: 'var(--font-size-sm)'}},
    'outline-item': {base: {fontSize: 'var(--font-size-sm)'}},
    'breadcrumb-item': {base: {fontSize: 'var(--font-size-sm)'}},
    button: {base: {fontSize: 'var(--font-size-sm)'}},
    'text-input': {base: {fontSize: 'var(--font-size-sm)'}},
  },
});
