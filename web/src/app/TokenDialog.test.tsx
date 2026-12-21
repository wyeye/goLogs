import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it } from 'vitest';
import { AppProviders } from './AppProviders';
import { useAuth } from './AuthProvider';
import { TokenDialog } from './TokenDialog';
import { ROUTER_FUTURE } from './routes';
import { t } from '../i18n';

function Harness(): JSX.Element {
  const auth = useAuth();
  return (
    <>
      <button type="button" onClick={auth.openTokenDialog}>
        open-token
      </button>
      <TokenDialog />
    </>
  );
}

describe('TokenDialog', () => {
  it('focuses the token input when opened and closes on Escape', async () => {
    const user = userEvent.setup();
    render(
      <AppProviders>
        <MemoryRouter future={ROUTER_FUTURE}>
          <Harness />
        </MemoryRouter>
      </AppProviders>,
    );

    await user.click(screen.getByRole('button', { name: 'open-token' }));
    const input = await screen.findByLabelText(t('Token'));
    await waitFor(() => expect(input).toHaveFocus());

    await user.keyboard('{Escape}');
    expect(screen.queryByRole('dialog', { name: t('Console token required') })).not.toBeInTheDocument();
  });
});
