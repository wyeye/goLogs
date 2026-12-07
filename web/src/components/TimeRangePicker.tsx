import { useEffect, useId, useState } from 'react';
import { t } from '../i18n';
import {
  QUICK_RANGES,
  formatDurationMs,
  formatLocalWindowTime,
  formatUtcTime,
  parseDateTimeLocal,
  rangeForQuick,
  timezoneLabel,
  toDateTimeLocal,
  validateRange,
  type QuickRange,
  type RangeErrorCode,
} from '../lib/time';

export interface TimeRangeValue {
  fromMs: number;
  toMs: number;
}

export interface TimeRangePickerProps {
  fromMs: number;
  toMs: number;
  onApply: (value: TimeRangeValue, meta: { quick?: QuickRange }) => void;
  maxWindowMs?: number;
  /** Compact mode hides the absolute summary line. */
  compact?: boolean;
}

const ERROR_KEYS: Record<RangeErrorCode, string> = {
  required: 'Range is required',
  invalid: 'Range is invalid',
  order: 'From must be before to',
  too_large: 'Window is too large',
};

/**
 * Global time range picker. Quick ranges are resolved to absolute epoch-ms at
 * click time; the parent writes them to the URL. Custom ranges are validated
 * (from < to, optional max window) before being applied.
 */
export function TimeRangePicker({
  fromMs,
  toMs,
  onApply,
  maxWindowMs,
  compact = false,
}: TimeRangePickerProps): JSX.Element {
  const [customOpen, setCustomOpen] = useState(false);
  const [fromInput, setFromInput] = useState(() => toDateTimeLocal(fromMs));
  const [toInput, setToInput] = useState(() => toDateTimeLocal(toMs));
  const [error, setError] = useState<string | null>(null);
  const idPrefix = useId();

  useEffect(() => {
    setFromInput(toDateTimeLocal(fromMs));
    setToInput(toDateTimeLocal(toMs));
  }, [fromMs, toMs]);

  const applyQuick = (quick: QuickRange): void => {
    setError(null);
    onApply(rangeForQuick(quick), { quick });
  };

  const applyCustom = (): void => {
    const parsedFrom = parseDateTimeLocal(fromInput);
    const parsedTo = parseDateTimeLocal(toInput);
    const result = validateRange(parsedFrom, parsedTo, maxWindowMs);
    if (!result.ok) {
      setError(t(ERROR_KEYS[result.error ?? 'invalid']));
      return;
    }
    setError(null);
    onApply({ fromMs: result.fromMs as number, toMs: result.toMs as number }, {});
    setCustomOpen(false);
  };

  const durationMs = Math.max(0, toMs - fromMs);

  return (
    <div className="time-range-picker" role="group" aria-label={t('Time range')}>
      <div className="quick-ranges">
        {QUICK_RANGES.map((range) => (
          <button
            key={range.key}
            type="button"
            className="chip-button"
            onClick={() => applyQuick(range.key)}
          >
            {t(range.labelKey)}
          </button>
        ))}
        <button
          type="button"
          className={`chip-button ${customOpen ? 'active' : ''}`}
          aria-expanded={customOpen}
          aria-controls={`${idPrefix}-custom`}
          onClick={() => setCustomOpen((value) => !value)}
        >
          {t('Custom range')}
        </button>
      </div>
      {customOpen ? (
        <div id={`${idPrefix}-custom`} className="custom-range">
          <div className="field">
            <label className="field-label" htmlFor={`${idPrefix}-from`}>
              {t('From')}
            </label>
            <input
              id={`${idPrefix}-from`}
              className="input"
              type="datetime-local"
              value={fromInput}
              onChange={(event) => setFromInput(event.target.value)}
            />
          </div>
          <div className="field">
            <label className="field-label" htmlFor={`${idPrefix}-to`}>
              {t('To')}
            </label>
            <input
              id={`${idPrefix}-to`}
              className="input"
              type="datetime-local"
              value={toInput}
              onChange={(event) => setToInput(event.target.value)}
            />
          </div>
          <button type="button" className="button button-primary" onClick={applyCustom}>
            {t('Apply')}
          </button>
          {error ? (
            <p className="inline-error" role="alert">
              {error}
            </p>
          ) : null}
        </div>
      ) : null}
      {!compact ? (
        <p
          className="range-summary"
          data-testid="range-summary"
          title={`${formatUtcTime(fromMs * 1000)} → ${formatUtcTime(toMs * 1000)}`}
        >
          {t('Window: {from} → {to}', {
            from: formatLocalWindowTime(fromMs * 1000),
            to: formatLocalWindowTime(toMs * 1000),
          })}
          {' '}
          <span className="timezone-label">({timezoneLabel(fromMs)})</span>
          {' · '}
          {t('Duration: {duration}', { duration: formatDurationMs(durationMs) })}
          {maxWindowMs
            ? ` · ${t('Max window: {duration}', { duration: formatDurationMs(maxWindowMs) })}`
            : ''}
        </p>
      ) : null}
    </div>
  );
}
