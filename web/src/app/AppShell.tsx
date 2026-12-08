import { useState } from 'react';
import { NavLink, Outlet } from 'react-router-dom';
import { useAuth } from './AuthProvider';
import { useTheme, type ThemeMode } from './ThemeProvider';
import { TokenDialog } from './TokenDialog';
import { ErrorBoundary } from './ErrorBoundary';
import { getLang, setLang, t, type Lang } from '../i18n';
import { useSystemInfo } from '../api/hooks';
import { searchDelayMinutes } from '../lib/systemInfo';

const NAV_ITEMS: { to: string; label: string; icon: string; end?: boolean }[] = [
  { to: '/logs', label: 'Log search', icon: '≡', end: true },
  { to: '/logs/live', label: 'Live tail', icon: '▷' },
  { to: '/traces', label: 'Traces', icon: '⤳' },
  { to: '/services', label: 'Services', icon: '▤' },
  { to: '/storage', label: 'Storage', icon: '◫' },
  { to: '/admin', label: 'Admin', icon: '⚙' },
];

/** Application shell: left nav, header actions (theme/language/token), content. */
export function AppShell(): JSX.Element {
  const theme = useTheme();
  const auth = useAuth();
  const systemInfo = useSystemInfo();
  const info = systemInfo.data;
  const [lang, setLangState] = useState<Lang>(() => getLang());
  const delayMinutes = searchDelayMinutes(info);
  const roleCount = Array.isArray(info?.roles) ? info.roles.length : 0;

  const changeLang = (next: Lang): void => {
    setLang(next);
    setLangState(next);
  };

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand">
          <span className="brand-mark" aria-hidden="true">
            ▤
          </span>
          <div>
            <strong>{t('goLogs')}</strong>
            <span className="muted small block">{t('Logs and traces platform')}</span>
          </div>
        </div>
        <nav className="nav" aria-label={t('goLogs')}>
          {NAV_ITEMS.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.end}
              className={({ isActive }) => `nav-link ${isActive ? 'active' : ''}`}
            >
              <span className="nav-icon" aria-hidden="true">
                {item.icon}
              </span>
              <span>{t(item.label)}</span>
            </NavLink>
          ))}
        </nav>
        <div className="sidebar-footer muted small">
          <span>
            {t('goLogs')}
            {info?.version ? ` ${info.version}` : ''}
          </span>
        </div>
      </aside>

      <div className="app-main">
        <header className="app-header">
          <div className="header-left muted small" data-testid="system-summary">
            {info ? (
              <>
                {info.node_id ? <span>{t('Node {id}', { id: info.node_id })}</span> : null}
                {roleCount > 0 ? (
                  <>
                    <span className="summary-sep" aria-hidden="true"> · </span>
                    <span>{t('{count} roles', { count: roleCount })}</span>
                  </>
                ) : null}
                {delayMinutes !== null ? (
                  <>
                    <span className="summary-sep" aria-hidden="true"> · </span>
                    <span>{t('Cold data searchable in ~{minutes} min', { minutes: delayMinutes })}</span>
                  </>
                ) : null}
              </>
            ) : null}
          </div>
          <div className="header-actions">
            <button
              type="button"
              className={`token-button ${auth.hasToken ? 'ok' : 'missing'}`}
              onClick={auth.openTokenDialog}
              title={t('Console token')}
            >
              <span className="status-dot" aria-hidden="true" />
              {auth.hasToken ? t('Token saved') : t('Console token')}
            </button>
            <label className="sr-only" htmlFor="theme-select">
              {t('Theme')}
            </label>
            <select
              id="theme-select"
              className="select select-compact"
              value={theme.mode}
              onChange={(event) => theme.setMode(event.target.value as ThemeMode)}
            >
              <option value="system">{t('System')}</option>
              <option value="light">{t('Light')}</option>
              <option value="dark">{t('Dark')}</option>
            </select>
            <label className="sr-only" htmlFor="lang-select">
              {t('Language')}
            </label>
            <select
              id="lang-select"
              className="select select-compact"
              value={lang}
              onChange={(event) => changeLang(event.target.value as Lang)}
            >
              <option value="zh-CN">{t('Chinese')}</option>
              <option value="en">{t('English')}</option>
            </select>
          </div>
        </header>
        <main className="app-content">
          <ErrorBoundary>
            {/* The route element is memoized by React Router; keying it on the
                language forces pages to re-render (and call t()) on a switch. */}
            <Outlet key={lang} />
          </ErrorBoundary>
        </main>
      </div>

      <TokenDialog />
    </div>
  );
}
