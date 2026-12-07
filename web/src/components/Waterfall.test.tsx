import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { fireEvent } from '@testing-library/dom';
import { describe, expect, it } from 'vitest';
import type { Span, TraceDetail } from '../api/types';
import { t } from '../i18n';
import { Waterfall } from './Waterfall';

const span = (overrides: Partial<Span>): Span => ({
  span_id: 'root',
  parent_span_id: '',
  service: 'gateway',
  instance: 'gw-1',
  name: 'root',
  kind: 'SERVER',
  start_us: 1000,
  duration_us: 1000,
  self_us: 0,
  offset_us: 0,
  depth: 0,
  status: 'UNSET',
  status_message: '',
  attrs: {},
  ...overrides,
});

const trace: TraceDetail = {
  trace_id: 'a'.repeat(32),
  start_us: 1000,
  duration_us: 1000,
  span_count: 4,
  services: ['gateway', 'order-svc'],
  status: 'ERROR',
  incomplete: true,
  orphan_count: 1,
  spans: [
    span({ span_id: 'root', name: 'root', start_us: 1000, duration_us: 1000, offset_us: 0 }),
    span({
      span_id: 'child',
      parent_span_id: 'root',
      name: 'child',
      service: 'order-svc',
      start_us: 1200,
      duration_us: 100,
      offset_us: 200,
      depth: 1,
    }),
    span({
      span_id: 'tiny',
      parent_span_id: 'root',
      name: 'tiny',
      start_us: 1500,
      duration_us: 1,
      depth: 1,
    }),
    span({
      span_id: 'orphan',
      parent_span_id: 'gone',
      name: 'orphan',
      start_us: 1600,
      duration_us: 50,
      status: 'ERROR',
    }),
  ],
  stats: { path: 'mixed', scanned_segments: 3, elapsed_ms: 12 },
};

describe('Waterfall', () => {
  it('renders rows, indentation, bars, orphan badge and error styling', () => {
    render(<Waterfall trace={trace} selectedSpanId="child" onSelect={() => undefined} />);

    const rows = screen.getAllByTestId('waterfall-row');
    expect(rows).toHaveLength(4);
    expect(rows[0]).toHaveAttribute('aria-level', '1');
    expect(rows[1]).toHaveAttribute('aria-level', '2');
    expect(rows[1]).toHaveAttribute('aria-selected', 'true');

    // child bar: offset 20%, width 10% of the trace
    const childBar = screen.getByRole('img', { name: 'child, 100µs' });
    expect(childBar).toHaveStyle({ left: '20%', width: '10%' });
    // 1µs span is clamped to the 3px minimum => 0.3125% of 960px
    const tinyBar = screen.getByRole('img', { name: 'tiny, 1µs' });
    expect(tinyBar).toHaveStyle({ width: '0.3125%' });
    // ERROR span uses the error style
    expect(screen.getByRole('img', { name: 'orphan, 50µs' })).toHaveClass('is-error');

    const orphanLabel = screen.getByText(t('Orphan'));
    expect(orphanLabel).toBeInTheDocument();
  });

  it('selects a span on click and on Enter', async () => {
    const user = userEvent.setup();
    const selected: string[] = [];
    render(
      <Waterfall
        trace={trace}
        selectedSpanId={null}
        onSelect={(span) => {
          selected.push(span.span_id);
        }}
      />,
    );
    const rows = screen.getAllByTestId('waterfall-row');
    await user.click(rows[1] as HTMLElement);
    fireEvent.keyDown(rows[2] as HTMLElement, { key: 'Enter' });
    expect(selected).toEqual(['child', 'tiny']);
  });

  it('collapses and expands the tree via mouse and keyboard', async () => {
    const user = userEvent.setup();
    render(<Waterfall trace={trace} selectedSpanId={null} onSelect={() => undefined} />);
    expect(screen.getAllByTestId('waterfall-row')).toHaveLength(4);

    await user.click(screen.getByRole('button', { name: t('Collapse') }));
    // The orphan is a second root and remains visible.
    expect(screen.getAllByTestId('waterfall-row')).toHaveLength(2);
    expect(
      screen.getByText(t('{count} spans hidden by collapsed rows', { count: 2 })),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: t('Expand') }));
    expect(screen.getAllByTestId('waterfall-row')).toHaveLength(4);

    // Keyboard: collapse with ArrowLeft on the focused root row.
    const rootRow = screen.getAllByTestId('waterfall-row')[0] as HTMLElement;
    rootRow.focus();
    fireEvent.keyDown(rootRow, { key: 'ArrowLeft' });
    expect(screen.getAllByTestId('waterfall-row')).toHaveLength(2);
    fireEvent.keyDown(screen.getAllByTestId('waterfall-row')[0] as HTMLElement, { key: 'ArrowRight' });
    expect(screen.getAllByTestId('waterfall-row')).toHaveLength(4);
  });

  it('moves focus with arrow up/down', () => {
    render(<Waterfall trace={trace} selectedSpanId={null} onSelect={() => undefined} />);
    const rows = screen.getAllByTestId('waterfall-row') as HTMLElement[];
    rows[0]?.focus();
    fireEvent.keyDown(rows[0] as HTMLElement, { key: 'ArrowDown' });
    expect(document.activeElement).toBe(rows[1]);
    fireEvent.keyDown(rows[1] as HTMLElement, { key: 'ArrowUp' });
    expect(document.activeElement).toBe(rows[0]);
  });
});

describe('Waterfall multi-service highlighting', () => {
  it('dims spans of every service except the legend-highlighted one', () => {
    render(
      <Waterfall
        trace={trace}
        selectedSpanId={null}
        onSelect={() => undefined}
        highlightService="gateway"
      />,
    );
    const rows = screen.getAllByTestId('waterfall-row');
    // row 0 root (gateway), row 1 child (order-svc), row 2 tiny (gateway)
    expect(rows[0]).not.toHaveClass('is-dimmed');
    expect(rows[1]).toHaveClass('is-dimmed');
    expect(rows[2]).not.toHaveClass('is-dimmed');
  });

  it('marks remote-call spans without a downstream span with a dashed marker and tooltip', () => {
    render(
      <Waterfall
        trace={trace}
        selectedSpanId={null}
        onSelect={() => undefined}
        unreportedSpanIds={new Set(['child'])}
      />,
    );
    const rows = screen.getAllByTestId('waterfall-row');
    expect(rows[1]).toHaveClass('is-unreported');
    expect(rows[0]).not.toHaveClass('is-unreported');
    expect(screen.getByLabelText(t('Unreported remote call'))).toHaveAttribute(
      'title',
      t('No downstream span for this remote call (not instrumented, sampled or not reported yet)'),
    );
    const childBar = screen.getByRole('img', { name: 'child, 100µs' });
    expect(childBar).toHaveClass('is-unreported');
    expect(childBar).toHaveAttribute('title', expect.stringContaining(t('No downstream span')));
  });
});
