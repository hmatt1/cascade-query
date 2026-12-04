/* Behavior the Astryx components get from React, for this static site. */
(() => {
  'use strict';

  // Color mode. The inline script in layout.html applies the stored choice.
  for (const button of document.querySelectorAll('[data-set-theme]')) {
    button.addEventListener('click', () => {
      const mode = button.dataset.setTheme;
      document.documentElement.dataset.theme = mode;
      try {
        localStorage.setItem('docs-theme', mode);
      } catch {
        // Storage can be blocked; the choice then lasts for this page.
      }
      // The pressed button is now hidden, so hand its focus to the other one.
      document.querySelector(`[data-set-theme]:not([data-set-theme="${mode}"])`).focus();
    });
  }

  // Side navigation groups.
  for (const button of document.querySelectorAll('.docs-sidebar [aria-expanded]')) {
    button.addEventListener('click', () => {
      const open = button.getAttribute('aria-expanded') !== 'true';
      button.setAttribute('aria-expanded', String(open));
      document.getElementById(button.getAttribute('aria-controls')).hidden = !open;
    });
  }

  // Bring the current page into view in a long sidebar, without moving the page.
  const current = document.querySelector('.docs-sidebar [aria-current="page"]');
  const scroller = document.querySelector('.docs-sidebar');
  if (current && scroller.scrollHeight > scroller.clientHeight) {
    const offset = current.getBoundingClientRect().top - scroller.getBoundingClientRect().top;
    if (offset > scroller.clientHeight * 0.8) {
      scroller.scrollTop = offset - scroller.clientHeight / 2;
    }
  }

  // "/" focuses search.
  const search = document.getElementById('docs-search');
  document.addEventListener('keydown', event => {
    if (event.key !== '/' || event.ctrlKey || event.metaKey || event.altKey) return;
    if (event.target.closest('input, textarea, select, [contenteditable]')) return;
    event.preventDefault();
    search.focus();
  });
  search.value = new URLSearchParams(location.search).get('q') ?? '';

  // Outline: mark the section being read and slide the indicator to it.
  const outline = document.querySelector('.docs-outline .astryx-outline');
  if (outline) {
    const indicator = outline.querySelector('.astryx-outline-indicator');
    const entries = [...outline.querySelectorAll('a')].flatMap(link => {
      const target = document.getElementById(decodeURIComponent(link.hash.slice(1)));
      return target ? [{link, target}] : [];
    });
    let active;
    const update = () => {
      const line = parseFloat(getComputedStyle(document.documentElement).scrollPaddingTop) + 8;
      const atEnd = innerHeight + scrollY >= document.documentElement.scrollHeight - 2;
      let next = entries[0];
      for (const entry of entries) {
        if (entry.target.getBoundingClientRect().top <= line) next = entry;
      }
      if (atEnd && scrollY > 0) next = entries.at(-1);
      if (!next || next === active) return;
      active?.link.removeAttribute('aria-current');
      next.link.setAttribute('aria-current', 'location');
      active = next;
      const top = next.link.getBoundingClientRect().top - outline.getBoundingClientRect().top;
      indicator.style.transform = `translateY(${top}px)`;
      indicator.style.height = `${next.link.offsetHeight}px`;
      next.link.scrollIntoView({block: 'nearest'});
    };
    let queued = false;
    const queue = () => {
      if (queued) return;
      queued = true;
      requestAnimationFrame(() => {
        queued = false;
        update();
      });
    };
    addEventListener('scroll', queue, {passive: true});
    addEventListener('resize', queue);
    update();
  }
})();
