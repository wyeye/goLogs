import { Link } from 'react-router-dom';
import { t } from '../i18n';

export function NotFoundPage(): JSX.Element {
  return (
    <div className="state state-empty">
      <h1>{t('Not found')}</h1>
      <Link to="/logs" className="link-button">
        ← {t('Back to log search')}
      </Link>
    </div>
  );
}
