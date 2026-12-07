import { render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { t } from '../i18n';
import { CollapsibleFilters } from './CollapsibleFilters';

function mockNarrow(matches: boolean): void {
  vi.spyOn(window, 'matchMedia').mockImplementation(
    (query: string) =>
      ({
        matches,
        media: query,
        onchange: null,
        addListener: () => undefined,
        removeListener: () => undefined,
        addEventListener: () => undefined,
        removeEventListener: () => undefined,
        dispatchEvent: () => false,
      }) as unknown as MediaQueryList,
  );
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe('CollapsibleFilters', () => {
  it('renders a plain form on desktop', () => {
    mockNarrow(false);
    const { container } = render(
      <CollapsibleFilters activeCount={2} onSubmit={() => {}}>
        <input aria-label="keyword" />
      </CollapsibleFilters>,
    );
    expect(container.querySelector('details')).toBeNull();
    expect(screen.getByRole('form', { name: t('Filters') })).toBeInTheDocument();
    expect(screen.getByLabelText('keyword')).toBeInTheDocument();
  });

  it('collapses into a closed details toggle with an active-filter badge on narrow screens', () => {
    mockNarrow(true);
    const { container } = render(
      <CollapsibleFilters activeCount={3} onSubmit={() => {}}>
        <input aria-label="keyword" />
      </CollapsibleFilters>,
    );
    const details = container.querySelector('details');
    expect(details).not.toBeNull();
    expect(details).not.toHaveAttribute('open');
    const summary = screen.getByText(t('Filters')).closest('summary');
    expect(summary).toHaveTextContent('3');
    expect(summary?.querySelector('.badge')?.getAttribute('title') ?? '').not.toBe('');
    expect(screen.getByLabelText('keyword')).toBeInTheDocument();
  });
});
