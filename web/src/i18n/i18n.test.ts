import { describe, expect, it } from 'vitest';
import { dictionary, getLang, setLang, t } from '../i18n';

describe('i18n', () => {
  it('defaults to zh-CN and translates known English keys', () => {
    expect(getLang()).toBe('zh-CN');
    expect(t('Log search')).toBe('日志检索');
    expect(t('Load more')).toBe('加载更多');
  });

  it('interpolates parameters', () => {
    expect(t('{count} results', { count: 12 })).toBe('12 条结果');
    expect(t('Window: {from} → {to}', { from: 'a', to: 'b' })).toBe('时间窗：a → b');
  });

  it('falls back to the English key for unknown keys', () => {
    expect(t('Some brand new label')).toBe('Some brand new label');
  });

  it('switches to English on request', () => {
    setLang('en');
    expect(getLang()).toBe('en');
    expect(t('Log search')).toBe('Log search');
    expect(t('{count} results', { count: 3 })).toBe('3 results');
    setLang('zh-CN');
  });

  it('has no empty translations', () => {
    const entries = Object.entries(dictionary());
    expect(entries.length).toBeGreaterThan(100);
    for (const [key, value] of entries) {
      expect(value.trim(), key).not.toBe('');
    }
  });
});
