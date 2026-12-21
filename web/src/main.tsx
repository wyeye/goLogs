import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { BrowserRouter } from 'react-router-dom';
import { App } from './App';
import { AppProviders } from './app/AppProviders';
import { ErrorBoundary } from './app/ErrorBoundary';
import { ROUTER_FUTURE } from './app/routes';
import './styles/base.css';
import './styles/components.css';

const container = document.getElementById('root');
if (!container) throw new Error('#root element is missing');

// The deployment prefix (http.base_path of the server, Vite `base` at build
// time) with the trailing slash removed: "/gologs/" -> "/gologs", "/" -> "/".
// Without it every in-app link and redirect would leave the prefix.
const basename = (import.meta.env.BASE_URL || '/').replace(/\/+$/, '') || '/';

createRoot(container).render(
  <StrictMode>
    <ErrorBoundary>
      <AppProviders>
        <BrowserRouter basename={basename} future={ROUTER_FUTURE}>
          <App />
        </BrowserRouter>
      </AppProviders>
    </ErrorBoundary>
  </StrictMode>,
);
