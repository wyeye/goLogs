import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ApiKey, App } from '../api/types';
import { t } from '../i18n';
import { renderApp } from '../test/renderApp';
import { stubFetch, type FetchStub, type RecordedCall } from '../test/httpMock';

const NOW = 1_735_689_600_000;
const NOW_US = NOW * 1000;

const createdApp: App = {
  id: 'app-1',
  name: 'acme-mall',
  status: 'ACTIVE',
  quota: { daily_bytes: 107_374_182, rate_bps: 104_858 },
  created_us: NOW_US,
  keys: [],
};

const makeKey = (overrides: Partial<ApiKey>): ApiKey => ({
  id: 'key-1',
  app_id: 'app-1',
  prefix: 'gl_prod_abcd',
  status: 'ACTIVE',
  created_us: NOW_US,
  ...overrides,
});

const keyedApp: App = {
  ...createdApp,
  name: 'keyed-app',
  quota: { daily_bytes: 5 * 1024 ** 3, rate_bps: null },
  keys: [
    makeKey({ id: 'key-1', prefix: 'gl_prod_1111', last_used_us: Date.now() * 1000 - 3 * 60_000_000 }),
    makeKey({ id: 'key-2', prefix: 'gl_prod_2222', last_used_us: Date.now() * 1000 - 5_000 }),
    makeKey({ id: 'key-3', prefix: 'gl_prod_3333' }),
  ],
};

let stub: FetchStub;

function stubAdmin(apps: App[] = []): void {
  stub = stubFetch([
    { path: '/api/v1/apps', method: 'GET', body: { items: apps } },
    { path: '/api/v1/apps', method: 'POST', status: 201, body: createdApp },
    { path: '/api/v1/apps/app-1', method: 'PATCH', body: { ...createdApp, status: 'DISABLED' } },
    {
      path: '/api/v1/apps/app-1/keys',
      method: 'POST',
      status: 201,
      body: {
        key: makeKey({ id: 'key-new', prefix: 'gl_prod_9999' }),
        plaintext: 'gl_prod_9999deadbeefdeadbeef',
      },
    },
    { path: /^\/api\/v1\/apps\/app-1\/keys\/[^/]+$/, method: 'DELETE', body: {} },
  ]);
}

function postCall(): RecordedCall | undefined {
  return stub.calls.find(
    (call) => call.url.pathname === '/api/v1/apps' && call.init?.method === 'POST',
  );
}

/** The quota number input, disambiguated from the group that carries the same label. */
function quotaInput(label: string): HTMLElement {
  return screen.getByLabelText(label, { selector: 'input' });
}

beforeEach(() => {
  stubAdmin();
});

afterEach(() => {
  stub.restore();
});

describe('AdminPage quotas', () => {
  it('rounds fractional GB/MB quota input to integer bytes', async () => {
    const user = userEvent.setup();
    renderApp(['/admin']);

    await user.type(screen.getByLabelText(t('App name')), 'acme-mall');
    await user.click(
      screen.getByRole('radio', { name: `${t('Daily bytes')} · ${t('Limited')}` }),
    );
    await user.type(quotaInput(t('Daily bytes')), '0.1');
    await user.click(
      screen.getByRole('radio', { name: `${t('Rate (bytes/s)')} · ${t('Limited')}` }),
    );
    await user.type(quotaInput(t('Rate (bytes/s)')), '0.1');
    await user.click(screen.getByRole('button', { name: t('Create app') }));

    await waitFor(() => expect(postCall()).toBeTruthy());
    const body = JSON.parse(String(postCall()?.init?.body)) as {
      quota: { daily_bytes: number; rate_bps: number };
    };
    expect(body.quota.daily_bytes).toBe(107_374_182);
    expect(body.quota.rate_bps).toBe(104_858);
    expect(Number.isInteger(body.quota.daily_bytes)).toBe(true);
    expect(Number.isInteger(body.quota.rate_bps)).toBe(true);
  });

  it('defaults to unlimited and submits null quotas without numeric input', async () => {
    const user = userEvent.setup();
    renderApp(['/admin']);

    expect(screen.getAllByRole('radio', { name: new RegExp(t('Unlimited')) }).length).toBe(2);
    await user.type(screen.getByLabelText(t('App name')), 'acme-mall');
    // The numeric inputs are not rendered in unlimited mode.
    expect(screen.queryByLabelText(t('Daily bytes'), { selector: 'input' })).toBeNull();
    await user.click(screen.getByRole('button', { name: t('Create app') }));

    await waitFor(() => expect(postCall()).toBeTruthy());
    const body = JSON.parse(String(postCall()?.init?.body)) as {
      quota: { daily_bytes: number | null; rate_bps: number | null };
    };
    expect(body.quota).toEqual({ daily_bytes: null, rate_bps: null });
  });

  it('rejects empty limited quotas instead of submitting zero/null', async () => {
    const user = userEvent.setup();
    renderApp(['/admin']);

    await user.type(screen.getByLabelText(t('App name')), 'acme-mall');
    await user.click(
      screen.getByRole('radio', { name: `${t('Daily bytes')} · ${t('Limited')}` }),
    );
    await user.click(screen.getByRole('button', { name: t('Create app') }));

    expect(await screen.findByRole('alert')).toHaveTextContent(
      t('quota must be null (unlimited) or > 0'),
    );
    expect(postCall()).toBeUndefined();
  });
});

describe('AdminPage keys', () => {
  it('renders relative last-used times with absolute tooltips', async () => {
    stub.restore();
    stubAdmin([keyedApp]);
    renderApp(['/admin']);

    const minutes = await screen.findByText(t('{count} minutes ago', { count: 3 }));
    expect(minutes).toBeInTheDocument();
    expect(minutes.getAttribute('title')).toContain('UTC');
    expect(screen.getByText(t('Just now'))).toBeInTheDocument();
    expect(screen.getByText(t('Never used'))).toBeInTheDocument();
  });

  it('requires confirmation before revoking a key', async () => {
    const user = userEvent.setup();
    stub.restore();
    stubAdmin([keyedApp]);
    renderApp(['/admin']);

    await user.click((await screen.findAllByRole('button', { name: t('Revoke') }))[0]);

    const dialog = screen.getByRole('dialog', { name: t('Revoke API key') });
    expect(within(dialog).getByText(t('Revoking is irreversible'))).toBeInTheDocument();
    expect(dialog).toHaveTextContent('gl_prod_1111');

    // Escape cancels without calling the API.
    await user.keyboard('{Escape}');
    expect(screen.queryByRole('dialog', { name: t('Revoke API key') })).not.toBeInTheDocument();
    expect(stub.calls.some((call) => call.init?.method === 'DELETE')).toBe(false);

    await user.click(screen.getAllByRole('button', { name: t('Revoke') })[0]);
    await user.click(screen.getByRole('button', { name: t('Confirm revoke') }));
    await waitFor(() =>
      expect(stub.calls.some((call) => call.init?.method === 'DELETE')).toBe(true),
    );
  });

  it('requires confirmation before disabling an app', async () => {
    const user = userEvent.setup();
    stub.restore();
    stubAdmin([keyedApp]);
    renderApp(['/admin']);

    await user.click(await screen.findByRole('button', { name: t('Disable') }));
    const dialog = screen.getByRole('dialog', { name: t('Disable app {name}', { name: keyedApp.name }) });
    expect(
      within(dialog).getByText(t('Disabling an app immediately invalidates all of its API keys.')),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: t('Cancel') }));
    expect(stub.calls.some((call) => call.init?.method === 'PATCH')).toBe(false);

    await user.click(screen.getByRole('button', { name: t('Disable') }));
    await user.click(screen.getByRole('button', { name: t('Confirm disable') }));
    await waitFor(() =>
      expect(stub.calls.some((call) => call.init?.method === 'PATCH')).toBe(true),
    );
  });

  it('keeps the one-time plaintext panel visible until dismissed', async () => {
    const user = userEvent.setup();
    stub.restore();
    stubAdmin([keyedApp]);
    renderApp(['/admin']);

    await user.click(await screen.findByRole('button', { name: t('Issue key') }));
    const dialog = await screen.findByRole('dialog', { name: t('New API key') });
    expect(within(dialog).getByText(t('Shown only once, copy it now.'))).toBeInTheDocument();
    expect(dialog).toHaveTextContent('gl_prod_9999deadbeefdeadbeef');
    expect(
      within(dialog).getByRole('button', { name: /gl_prod_9999deadbeefdeadbeef/ }),
    ).toBeInTheDocument();

    // The apps query is invalidated and refetched after issuing, but the panel
    // must stay until the operator dismisses it.
    await waitFor(() =>
      expect(
        stub.calls.filter(
          (call) => call.url.pathname === '/api/v1/apps' && call.init?.method !== 'POST',
        ).length,
      ).toBeGreaterThan(1),
    );
    expect(screen.getByRole('dialog', { name: t('New API key') })).toBeInTheDocument();

    await user.click(within(dialog).getByRole('button', { name: t('Close') }));
    expect(screen.queryByRole('dialog', { name: t('New API key') })).not.toBeInTheDocument();
  });
});


describe('AdminPage sampling rules', () => {
  const apps: App[] = [
    { ...createdApp, id: '7', name: 'billing', keys: [] },
    { ...createdApp, id: '8', name: 'orders', keys: [] },
    { ...createdApp, id: '9', name: 'broken', keys: [] },
  ];

  const rule = (priority: number, service: string) => ({
    id: `rule-${priority}`,
    priority,
    service,
    level_range: { min: 'DEBUG', max: 'INFO' },
    action: 'DROP',
  });

  function stubbedSamplingFetch() {
    const calls: Array<{ url: URL; init?: RequestInit }> = [];
    let resolveB: ((value: unknown) => void) | null = null;
    const bRules = new Promise((resolve) => {
      resolveB = resolve;
    });
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : String(input),
        'http://localhost',
      );
      calls.push({ url, init });
      const jsonResponse = (status: number, body: unknown) =>
        new Response(JSON.stringify(body), {
          status,
          headers: { 'content-type': 'application/json' },
        });
      if (url.pathname === '/api/v1/apps') return jsonResponse(200, { items: apps });
      if (url.pathname === '/api/v1/apps/7/sampling-rules') {
        return jsonResponse(200, { rules: [rule(10, 'billing-svc')] });
      }
      if (url.pathname === '/api/v1/apps/8/sampling-rules') {
        return jsonResponse(200, await bRules);
      }
      if (url.pathname === '/api/v1/apps/9/sampling-rules') {
        return jsonResponse(400, {
          error: { code: 'INVALID_PARAM', message: 'rules unreadable' },
        });
      }
      return jsonResponse(404, { error: { code: 'NOT_FOUND', message: 'no stub' } });
    });
    vi.stubGlobal('fetch', fetchMock);
    return {
      calls,
      resolveB: (body: unknown) => resolveB?.(body),
    };
  }

  it('clears the draft when the application changes and disables Save while loading', async () => {
    const user = userEvent.setup();
    stub.restore();
    const custom = stubbedSamplingFetch();
    renderApp(['/admin']);

    await user.click(await screen.findByRole('tab', { name: t('Sampling rules') }));
    expect(await screen.findByDisplayValue('billing-svc')).toBeInTheDocument();
    const save = screen.getByRole('button', { name: t('Save rules') });
    await waitFor(() => expect(save).toBeEnabled());

    await user.selectOptions(screen.getByLabelText(t('App')), '8');
    // The old app's draft must disappear immediately while the new rules load.
    expect(screen.queryByDisplayValue('billing-svc')).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: t('Save rules') })).toBeDisabled();

    custom.resolveB({ rules: [rule(20, 'orders-svc')] });
    expect(await screen.findByDisplayValue('orders-svc')).toBeInTheDocument();
    await waitFor(() =>
      expect(screen.getByRole('button', { name: t('Save rules') })).toBeEnabled(),
    );
    const putCalls = custom.calls.filter((call) => call.init?.method === 'PUT');
    expect(putCalls).toHaveLength(0);
    stub.restore();
  });

  it('keeps Save disabled and shows an error panel when loading that app rules fails', async () => {
    const user = userEvent.setup();
    stub.restore();
    stubbedSamplingFetch();
    renderApp(['/admin']);

    await user.click(await screen.findByRole('tab', { name: t('Sampling rules') }));
    expect(await screen.findByDisplayValue('billing-svc')).toBeInTheDocument();
    await user.selectOptions(screen.getByLabelText(t('App')), '9');

    expect(await screen.findByText('rules unreadable')).toBeInTheDocument();
    expect(screen.queryByDisplayValue('billing-svc')).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: t('Save rules') })).toBeDisabled();
    stub.restore();
  });

  it('renders appsQuery errors with retry and hides the rule editor', async () => {
    const user = userEvent.setup();
    stub.restore();
    stub = stubFetch([
      {
        path: '/api/v1/apps',
        status: 403,
        body: { error: { code: 'FORBIDDEN', message: 'apps list forbidden' } },
      },
    ]);
    renderApp(['/admin']);

    await user.click(await screen.findByRole('tab', { name: t('Sampling rules') }));
    expect(await screen.findByText('apps list forbidden')).toBeInTheDocument();
    // No rule editor or Save button while the app list is unavailable.
    expect(screen.queryByLabelText(t('App'))).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: t('Save rules') })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: t('Add rule') })).not.toBeInTheDocument();

    const calls = () => stub.calls.filter((call) => call.url.pathname === '/api/v1/apps');
    const before = calls().length;
    await user.click(screen.getByRole('button', { name: t('Retry') }));
    await waitFor(() => expect(calls().length).toBeGreaterThan(before));
  });
});
