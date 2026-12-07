import { useEffect, useMemo, useRef, useState } from 'react';
import { t } from '../i18n';

export interface Option {
  value: string;
  label: string;
}

export interface MultiSelectProps {
  label: string;
  options: Option[];
  selected: string[];
  onChange: (selected: string[]) => void;
  placeholder?: string;
  max?: number;
  id?: string;
}

/**
 * Accessible checkbox dropdown for multi-value filters (service etc.).
 * Supports filtering the option list and closing via Escape / outside click.
 */
export function MultiSelect({
  label,
  options,
  selected,
  onChange,
  placeholder,
  max,
  id,
}: MultiSelectProps): JSX.Element {
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState('');
  const containerRef = useRef<HTMLDivElement | null>(null);
  const buttonRef = useRef<HTMLButtonElement | null>(null);
  const declaredId = useRef(`multi-${Math.random().toString(36).slice(2, 8)}`);
  const selectId = id ?? declaredId.current;

  useEffect(() => {
    if (!open) return;
    const onDocumentMouseDown = (event: MouseEvent): void => {
      if (!containerRef.current?.contains(event.target as Node)) setOpen(false);
    };
    const onKeyDown = (event: KeyboardEvent): void => {
      if (event.key === 'Escape') {
        setOpen(false);
        buttonRef.current?.focus();
      }
    };
    document.addEventListener('mousedown', onDocumentMouseDown);
    document.addEventListener('keydown', onKeyDown);
    return () => {
      document.removeEventListener('mousedown', onDocumentMouseDown);
      document.removeEventListener('keydown', onKeyDown);
    };
  }, [open]);

  const filtered = useMemo(() => {
    const needle = query.trim().toLowerCase();
    if (!needle) return options;
    return options.filter((option) => option.label.toLowerCase().includes(needle));
  }, [options, query]);

  const toggle = (value: string): void => {
    if (selected.includes(value)) {
      onChange(selected.filter((item) => item !== value));
      return;
    }
    if (max && selected.length >= max) return;
    onChange([...selected, value]);
  };

  const summary =
    selected.length === 0
      ? placeholder ?? t('All services')
      : selected.length <= 2
        ? selected.join(', ')
        : `${selected.slice(0, 2).join(', ')} +${selected.length - 2}`;

  return (
    <div className="multi-select" ref={containerRef}>
      <label className="field-label" htmlFor={selectId}>
        {label}
      </label>
      <button
        id={selectId}
        ref={buttonRef}
        type="button"
        className="multi-select-trigger"
        aria-haspopup="listbox"
        aria-expanded={open}
        onClick={() => setOpen((value) => !value)}
      >
        <span className={selected.length === 0 ? 'muted' : ''}>{summary}</span>
        <span aria-hidden="true" className="chevron">
          ▾
        </span>
      </button>
      {open ? (
        <div className="multi-select-panel" role="listbox" aria-multiselectable="true" aria-label={label}>
          {options.length > 8 ? (
            <input
              className="multi-select-search"
              type="search"
              value={query}
              placeholder={t('Search services')}
              aria-label={t('Search services')}
              onChange={(event) => setQuery(event.target.value)}
            />
          ) : null}
          {selected.length > 0 ? (
            <button type="button" className="link-button" onClick={() => onChange([])}>
              {t('Reset filters')}
            </button>
          ) : null}
          <div className="multi-select-options">
            {filtered.map((option) => {
              const checked = selected.includes(option.value);
              return (
                <label key={option.value} className="checkbox-row" role="option" aria-selected={checked}>
                  <input
                    type="checkbox"
                    checked={checked}
                    onChange={() => toggle(option.value)}
                    disabled={!checked && max !== undefined && selected.length >= max}
                  />
                  <span>{option.label}</span>
                </label>
              );
            })}
            {filtered.length === 0 ? <p className="muted small">{t('No data')}</p> : null}
          </div>
        </div>
      ) : null}
    </div>
  );
}
