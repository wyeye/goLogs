import { useEffect, useId, useRef, useState } from 'react';
import { t } from '../i18n';

const ROWS: { syntax: string; descriptionKey: string }[] = [
  { syntax: 'timeout order', descriptionKey: 'All tokens must appear (AND).' },
  { syntax: '"query timed out"', descriptionKey: 'Phrase: tokens in order, contiguous.' },
  {
    syntax: '-keyword',
    descriptionKey:
      'Exclude records containing the token/phrase. At least one positive keyword is required.',
  },
  {
    syntax: 'contains:foo',
    descriptionKey:
      'Substring match, bypasses the token index and has a stricter scan budget.',
  },
];

/** Popover explaining the `q` syntax from docs/api.md §3.2. */
export function KeywordHelp(): JSX.Element {
  const [open, setOpen] = useState(false);
  const wrapperRef = useRef<HTMLDivElement | null>(null);
  const buttonRef = useRef<HTMLButtonElement | null>(null);
  const panelId = useId();

  useEffect(() => {
    if (!open) return;
    const onMouseDown = (event: MouseEvent): void => {
      if (!wrapperRef.current?.contains(event.target as Node)) setOpen(false);
    };
    const onKeyDown = (event: KeyboardEvent): void => {
      if (event.key === 'Escape') {
        setOpen(false);
        buttonRef.current?.focus();
      }
    };
    document.addEventListener('mousedown', onMouseDown);
    document.addEventListener('keydown', onKeyDown);
    return () => {
      document.removeEventListener('mousedown', onMouseDown);
      document.removeEventListener('keydown', onKeyDown);
    };
  }, [open]);

  return (
    <div className="keyword-help" ref={wrapperRef}>
      <button
        ref={buttonRef}
        type="button"
        className="help-button"
        aria-label={t('Keyword syntax help')}
        title={t('Keyword syntax help')}
        aria-expanded={open}
        aria-controls={panelId}
        onClick={() => setOpen((value) => !value)}
      >
        ?
      </button>
      {open ? (
        <div id={panelId} className="help-popover" role="dialog" aria-label={t('Keyword syntax help')}>
          <p className="help-intro">
            {t('Keywords are matched against msg, error.type and error.message (case-insensitive).')}
          </p>
          <table className="help-table">
            <thead>
              <tr>
                <th scope="col">{t('Example')}</th>
                <th scope="col">{t('Meaning')}</th>
              </tr>
            </thead>
            <tbody>
              {ROWS.map((row) => (
                <tr key={row.syntax}>
                  <td>
                    <code>{t(row.syntax)}</code>
                  </td>
                  <td>{t(row.descriptionKey)}</td>
                </tr>
              ))}
            </tbody>
          </table>
          <p className="muted small">{t('-health contains:pool')}</p>
        </div>
      ) : null}
    </div>
  );
}
