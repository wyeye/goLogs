import { Component, type ErrorInfo, type ReactNode } from 'react';
import { t } from '../i18n';

interface ErrorBoundaryState {
  error: Error | null;
}

/** Global error boundary: renders a recoverable error page instead of a blank screen. */
export class ErrorBoundary extends Component<{ children: ReactNode }, ErrorBoundaryState> {
  override state: ErrorBoundaryState = { error: null };

  static getDerivedStateFromError(error: Error): ErrorBoundaryState {
    return { error };
  }

  override componentDidCatch(error: Error, info: ErrorInfo): void {
    console.error('[goLogs] UI error boundary caught:', error, info.componentStack);
  }

  override render(): ReactNode {
    if (this.state.error) {
      return (
        <div className="state state-error" role="alert">
          <h2>{t('Something went wrong')}</h2>
          <pre className="stack-trace">{this.state.error.message}</pre>
          <button
            type="button"
            className="button button-primary"
            onClick={() => {
              this.setState({ error: null });
              window.location.reload();
            }}
          >
            {t('Reload page')}
          </button>
        </div>
      );
    }
    return this.props.children;
  }
}
