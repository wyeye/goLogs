import { screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

describe('application root', () => {
  afterEach(() => {
    vi.restoreAllMocks();
    vi.doUnmock('./app/AppProviders');
    vi.resetModules();
    document.body.innerHTML = '';
  });

  it('wraps AppProviders in an outer ErrorBoundary so provider/shell crashes show the error page', async () => {
    document.body.innerHTML = '<div id="root"></div>';
    vi.resetModules();
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    vi.doMock('./app/AppProviders', () => ({
      AppProviders: (): JSX.Element => {
        throw new Error('provider boom');
      },
    }));
    await import('./main');
    expect(await screen.findByText('页面出错了')).toBeInTheDocument();
    expect(screen.getByText('provider boom')).toBeInTheDocument();
  });
});
