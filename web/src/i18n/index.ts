// Tiny in-house i18n: English keys fall back to themselves, zh-CN labels are
// looked up in ./zh. Chinese is the default UI language (docs/glossary.md uses
// Chinese for UI copy); users can switch to English and the choice persists.
//
// Usage: t('Load more') or t('Scanned {segments} segments', { segments: 3 }).

import { zh } from './zh';

export type Lang = 'zh-CN' | 'en';

const LANG_KEY = 'golog.lang';

let current: Lang = detectLang();

export function detectLang(): Lang {
  try {
    const saved = localStorage.getItem(LANG_KEY);
    if (saved === 'zh-CN' || saved === 'en') return saved;
  } catch {
    /* localStorage unavailable (SSR / privacy mode) */
  }
  return 'zh-CN';
}

export function getLang(): Lang {
  return current;
}

export function setLang(lang: Lang): void {
  current = lang;
  try {
    localStorage.setItem(LANG_KEY, lang);
  } catch {
    /* ignore */
  }
  if (typeof document !== 'undefined') document.documentElement.lang = lang;
}

export type TParams = Record<string, string | number>;

/** Translate a key (English fallback key -> zh-CN label). */
export function t(key: string, params?: TParams): string {
  const dictionary: Record<string, string> = current === 'zh-CN' ? zh : {};
  let text = dictionary[key] ?? key;
  if (params) {
    for (const [name, value] of Object.entries(params)) {
      text = text.split(`{${name}}`).join(String(value));
    }
  }
  return text;
}

/** Exposed for tests / coverage tooling. */
export function dictionary(): Record<string, string> {
  return zh;
}
