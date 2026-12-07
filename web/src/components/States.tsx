import type { ReactNode } from 'react';
import { t } from '../i18n';
import { ApiErrorPanel } from './ApiErrorPanel';

export function LoadingState({ label }: { label?: string }): JSX.Element {
  return (
    <div className="state state-loading" role="status" aria-live="polite">
      <span className="spinner" aria-hidden="true" />
      <span>{label ?? t('Loading...')}</span>
    </div>
  );
}

export function EmptyState({
  title,
  hint,
  children,
}: {
  title?: string;
  hint?: string;
  children?: ReactNode;
}): JSX.Element {
  return (
    <div className="state state-empty">
      <p className="state-title">{title ?? t('No data')}</p>
      {hint ? <p className="state-hint">{hint}</p> : null}
      {children}
    </div>
  );
}

export function ErrorView({
  error,
  onRetry,
}: {
  error: unknown;
  onRetry?: () => void;
}): JSX.Element {
  return <ApiErrorPanel error={error} onRetry={onRetry} />;
}

export function InlineError({ children }: { children: ReactNode }): JSX.Element {
  return (
    <p className="inline-error" role="alert">
      {children}
    </p>
  );
}
