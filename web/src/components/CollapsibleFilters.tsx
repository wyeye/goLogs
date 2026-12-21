import type { FormEvent, ReactNode } from 'react';
import { t } from '../i18n';
import { NARROW_BREAKPOINT, useMediaQuery } from '../lib/useMediaQuery';

export interface CollapsibleFiltersProps {
  children: ReactNode;
  onSubmit: (event: FormEvent) => void;
  /** Number of non-default filters currently applied. */
  activeCount: number;
  className?: string;
}

/**
 * Filter form wrapper. On desktop it is a plain form (unchanged layout); on
 * <=640px it collapses into a closed `<details>` toggle with an active-filter
 * count badge.
 */
export function CollapsibleFilters({
  children,
  onSubmit,
  activeCount,
  className = 'filter-bar',
}: CollapsibleFiltersProps): JSX.Element {
  const narrow = useMediaQuery(NARROW_BREAKPOINT);

  if (!narrow) {
    return (
      <form className={className} onSubmit={onSubmit} aria-label={t('Filters')} noValidate>
        {children}
      </form>
    );
  }

  return (
    <details className="filters-collapsible" data-testid="filter-collapsible">
      <summary className="filters-summary">
        <span>{t('Filters')}</span>
        <span
          className={`badge ${activeCount > 0 ? 'badge-warn' : ''}`}
          title={t('Active filters: {count}', { count: activeCount })}
        >
          {activeCount}
        </span>
      </summary>
      <form className={className} onSubmit={onSubmit} aria-label={t('Filters')} noValidate>
        {children}
      </form>
    </details>
  );
}
