export type DocsTheme = 'light' | 'dark';

const STORAGE_KEY = 'spyd_docs_theme';

class ThemeStore {
  current = $state<DocsTheme>('light');

  constructor() {
    if (typeof document !== 'undefined') {
      this.current = document.documentElement.classList.contains('dark') ? 'dark' : 'light';
    }
  }

  toggle() {
    this.set(this.current === 'dark' ? 'light' : 'dark');
  }

  set(next: DocsTheme) {
    this.current = next;
    if (typeof document !== 'undefined') {
      document.documentElement.classList.toggle('dark', next === 'dark');
      try {
        localStorage.setItem(STORAGE_KEY, next);
      } catch {
        // ignore storage errors
      }
    }
  }
}

export const docsTheme = new ThemeStore();
