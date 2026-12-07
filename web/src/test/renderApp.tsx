import { render } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { App } from '../App';
import { ROUTER_FUTURE } from '../app/routes';
import { AppProviders } from '../app/AppProviders';

/** Render the whole app (routes + providers) at the given URL. */
export function renderApp(initialEntries: string[]): ReturnType<typeof render> {
  return render(
    <AppProviders>
      <MemoryRouter initialEntries={initialEntries} future={ROUTER_FUTURE}>
        <App />
      </MemoryRouter>
    </AppProviders>,
  );
}
