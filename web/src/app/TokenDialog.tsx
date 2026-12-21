import { useEffect, useRef, useState } from 'react';
import { useAuth } from './AuthProvider';
import { ActionButton } from '../components/Form';
import { t } from '../i18n';

/** Console token dialog, opened manually or automatically on a 401. */
export function TokenDialog(): JSX.Element | null {
  const auth = useAuth();
  const { dialogOpen, token, closeTokenDialog } = auth;
  const [value, setValue] = useState('');
  const [error, setError] = useState<string | null>(null);
  const inputRef = useRef<HTMLInputElement | null>(null);

  useEffect(() => {
    if (dialogOpen) {
      setValue(token ?? '');
      setError(null);
      inputRef.current?.focus();
    }
  }, [dialogOpen, token]);

  useEffect(() => {
    if (!dialogOpen) return;
    const onKeyDown = (event: KeyboardEvent): void => {
      if (event.key !== 'Escape') return;
      event.preventDefault();
      closeTokenDialog();
    };
    document.addEventListener('keydown', onKeyDown);
    return () => document.removeEventListener('keydown', onKeyDown);
  }, [dialogOpen, closeTokenDialog]);

  if (!dialogOpen) return null;

  const save = (): void => {
    if (!value.trim()) {
      setError(t('Token is empty'));
      return;
    }
    auth.setToken(value);
    auth.closeTokenDialog();
  };

  return (
    <div className="modal-backdrop" role="presentation">
      <div className="modal" role="dialog" aria-modal="true" aria-label={t('Console token required')}>
        <h2>{t('Console token required')}</h2>
        <p className="muted">
          {t(
            'The API answered 401. Paste a console token; it is stored only in this browser (localStorage) and sent as Authorization: Bearer.',
          )}
        </p>
        <label className="field-label" htmlFor="console-token">
          {t('Token')}
        </label>
        <input
          ref={inputRef}
          id="console-token"
          className="input mono"
          type="password"
          autoComplete="off"
          value={value}
          onChange={(event) => {
            setValue(event.target.value);
            setError(null);
          }}
          onKeyDown={(event) => {
            if (event.key === 'Enter') save();
          }}
        />
        {error ? (
          <p className="inline-error" role="alert">
            {error}
          </p>
        ) : null}
        <div className="modal-actions">
          <ActionButton variant="primary" onClick={save}>
            {t('Save')}
          </ActionButton>
          {auth.token ? (
            <ActionButton variant="ghost" onClick={auth.clearToken}>
              {t('Clear token')}
            </ActionButton>
          ) : null}
          <ActionButton variant="ghost" onClick={auth.closeTokenDialog}>
            {t('Cancel')}
          </ActionButton>
        </div>
      </div>
    </div>
  );
}
