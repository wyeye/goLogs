import { describe, expect, it } from 'vitest';
import {
  MAX_SAVED_QUERIES,
  SAVED_QUERIES_KEY,
  addSavedQuery,
  readSavedQueries,
  removeSavedQuery,
  savedQuerySearch,
  type NewSavedLogQuery,
} from './savedQueries';

const NOW_MS = 1_735_689_600_000;

const entry = (name: string, overrides: Partial<NewSavedLogQuery> = {}): NewSavedLogQuery => ({
  name,
  filters: {
    app_id: '',
    services: ['order-svc'],
    instance: 'order-svc-1',
    level_min: 'WARN',
    q: 'timeout',
    trace_id: '',
    span_id: '',
    order: 'desc',
  },
  window: { kind: 'absolute', from_ms: NOW_MS - 900_000, to_ms: NOW_MS },
  ...overrides,
});

describe('saved queries storage', () => {
  it('round-trips a saved query', () => {
    const next = addSavedQuery(
      entry('orders', {
        filters: {
          app_id: '7',
          services: ['order-svc'],
          instance: 'order-svc-1',
          level_min: 'WARN',
          q: 'timeout',
          trace_id: '',
          span_id: '',
          order: 'desc',
        },
      }),
      NOW_MS * 1000,
    );
    expect(next).toHaveLength(1);
    expect(next[0]?.name).toBe('orders');
    expect(next[0]?.filters.app_id).toBe('7');
    expect(readSavedQueries()).toEqual(next);
    expect(JSON.parse(localStorage.getItem(SAVED_QUERIES_KEY) ?? '[]')).toHaveLength(1);
  });

  it('defaults app_id to empty for legacy entries without it', () => {
    localStorage.setItem(
      SAVED_QUERIES_KEY,
      JSON.stringify([
        {
          name: 'legacy',
          id: 'id-1',
          created_us: NOW_MS * 1000,
          filters: {
            services: [],
            instance: '',
            level_min: 'DEBUG',
            q: '',
            trace_id: '',
            span_id: '',
            order: 'desc',
          },
          window: { kind: 'relative', quick: '1h' },
        },
      ]),
    );
    const [legacy] = readSavedQueries();
    expect(legacy?.filters.app_id).toBe('');
  });

  it('ignores corrupt JSON and invalid entries', () => {
    localStorage.setItem(SAVED_QUERIES_KEY, '{not json');
    expect(readSavedQueries()).toEqual([]);

    localStorage.setItem(
      SAVED_QUERIES_KEY,
      JSON.stringify([
        { name: '' },
        { name: 'bad-window', filters: {}, window: { kind: 'absolute', from_ms: 2, to_ms: 1 } },
        {
          name: 'good',
          id: 'id-1',
          created_us: NOW_MS * 1000,
          filters: {
            services: [], instance: '', level_min: 'DEBUG', q: '', trace_id: '', span_id: '', order: 'desc',
          },
          window: { kind: 'relative', quick: '1h' },
        },
      ]),
    );
    const entries = readSavedQueries();
    expect(entries).toHaveLength(1);
    expect(entries[0]?.name).toBe('good');
  });

  it('keeps at most 20 entries, newest first', () => {
    for (let i = 0; i < MAX_SAVED_QUERIES + 3; i++) {
      addSavedQuery(entry(`query-${i}`), NOW_MS * 1000 + i);
    }
    const entries = readSavedQueries();
    expect(entries).toHaveLength(MAX_SAVED_QUERIES);
    expect(entries[0]?.name).toBe(`query-${MAX_SAVED_QUERIES + 2}`);
    expect(entries.some((item) => item.name === 'query-0')).toBe(false);
  });

  it('deletes only the requested entry', () => {
    const first = addSavedQuery(entry('a'));
    addSavedQuery(entry('b'));
    const remaining = removeSavedQuery(first[0]!.id);
    expect(remaining.map((item) => item.name)).toEqual(['b']);
  });
});

describe('savedQuerySearch', () => {
  it('keeps an absolute window and serializes the filters', () => {
    const [saved] = addSavedQuery(
      entry('absolute', {
        filters: {
          app_id: '42',
          services: ['order-svc'],
          instance: 'order-svc-1',
          level_min: 'WARN',
          q: 'timeout',
          trace_id: '',
          span_id: '',
          order: 'desc',
        },
      }),
    );
    const search = savedQuerySearch(saved!, NOW_MS + 60_000);
    expect(search.get('from')).toBe(String(NOW_MS - 900_000));
    expect(search.get('to')).toBe(String(NOW_MS));
    expect(search.get('app_id')).toBe('42');
    expect(search.getAll('service')).toEqual(['order-svc']);
    expect(search.get('instance')).toBe('order-svc-1');
    expect(search.get('level_min')).toBe('WARN');
    expect(search.get('q')).toBe('timeout');
  });

  it('re-evaluates a relative preset when it is applied', () => {
    const [saved] = addSavedQuery(entry('relative', { window: { kind: 'relative', quick: '1h' } }));
    const later = NOW_MS + 3_600_000;
    const search = savedQuerySearch(saved!, later);
    expect(Number(search.get('to'))).toBe(later);
    expect(Number(search.get('to')) - Number(search.get('from'))).toBe(3_600_000);
  });
});
