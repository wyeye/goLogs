import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { t } from '../i18n';
import { renderApp } from '../test/renderApp';
import { stubFetch, type FetchStub } from '../test/httpMock';

type Listener = (event: MessageEvent) => void;

class FakeEventSource {
  static instances: FakeEventSource[] = [];
  readonly url: string;
  closed = false;
  private readonly listeners = new Map<string, Set<Listener>>();

  constructor(url: string) {
    this.url = url;
    FakeEventSource.instances.push(this);
  }
  addEventListener(type: string, listener: Listener): void {
    const set = this.listeners.get(type) ?? new Set<Listener>();
    set.add(listener);
    this.listeners.set(type, set);
  }
  removeEventListener(type: string, listener: Listener): void {
    this.listeners.get(type)?.delete(listener);
  }
  close(): void {
    this.closed = true;
  }
}

const NOW = 1_735_689_600_000;

const servicesResponse = {
  items: [
    {
      name: 'order-svc',
      log_count: 10,
      error_count: 0,
      warn_count: 0,
      last_seen_us: NOW * 1000,
      instance_count: 1,
      langs: ['java'],
    },
  ],
  window: { from_us: (NOW - 3_600_000) * 1000, to_us: NOW * 1000, clamped: false },
  warnings: [],
};

let stub: FetchStub;

beforeEach(() => {
  stub = stubFetch([{ path: '/api/v1/services', body: servicesResponse }]);
});

afterEach(() => {
  stub.restore();
  FakeEventSource.instances = [];
});

describe('LiveTailPage', () => {
  it('subscribes without a console token (auth_disabled deployments)', async () => {
    const user = userEvent.setup();
    FakeEventSource.instances = [];
    vi.stubGlobal('EventSource', FakeEventSource);
    renderApp(['/logs/live']);

    await user.click(await screen.findByLabelText(t('Services filter')));
    await user.click(screen.getByRole('checkbox', { name: 'order-svc' }));
    await user.click(screen.getByRole('button', { name: t('Subscribe') }));

    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
    const source = FakeEventSource.instances[0] as FakeEventSource;
    expect(source.url).toContain('/api/v1/logs/stream');
    expect(source.url).toContain('service=order-svc');
    expect(source.url).not.toContain('token=');
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });

  it('narrows the service options to the selected application', async () => {
    const user = userEvent.setup();
    stub.restore();
    stub = stubFetch([
      {
        path: '/api/v1/apps',
        body: {
          items: [{ id: '7', name: 'billing', status: 'ACTIVE', quota: {}, created_us: 1, keys: [] }],
        },
      },
      { path: '/api/v1/services', body: servicesResponse },
    ]);
    renderApp(['/logs/live']);

    await screen.findByRole('option', { name: 'billing' });
    await user.selectOptions(screen.getByLabelText(t('Application')), '7');

    await waitFor(() => {
      const calls = stub.calls.filter((call) => call.url.pathname === '/api/v1/services');
      expect(calls.at(-1)?.url.searchParams.get('app_id')).toBe('7');
    });
  });

  it('subscribes by application without selecting any service', async () => {
    const user = userEvent.setup();
    FakeEventSource.instances = [];
    stub.restore();
    vi.stubGlobal('EventSource', FakeEventSource);
    stub = stubFetch([
      {
        path: '/api/v1/apps',
        body: {
          items: [{ id: '7', name: 'billing', status: 'ACTIVE', quota: {}, created_us: 1, keys: [] }],
        },
      },
      { path: '/api/v1/services', body: servicesResponse },
    ]);
    renderApp(['/logs/live']);

    await screen.findByRole('option', { name: 'billing' });
    await user.selectOptions(screen.getByLabelText(t('Application')), '7');
    await user.click(screen.getByRole('button', { name: t('Subscribe') }));

    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
    const source = FakeEventSource.instances[0] as FakeEventSource;
    expect(source.url).toContain('app_id=7');
    expect(source.url).not.toContain('service=');
  });

  it('lets the operator select more than five services', async () => {
    const user = userEvent.setup();
    FakeEventSource.instances = [];
    stub.restore();
    vi.stubGlobal('EventSource', FakeEventSource);
    const many = {
      ...servicesResponse,
      items: Array.from({ length: 6 }, (_, index) => ({
        ...servicesResponse.items[0],
        name: `svc-${index}`,
      })),
    };
    stub = stubFetch([{ path: '/api/v1/services', body: many }]);
    renderApp(['/logs/live']);

    await user.click(await screen.findByLabelText(t('Services filter')));
    for (let index = 0; index < 6; index += 1) {
      await user.click(screen.getByRole('checkbox', { name: `svc-${index}` }));
    }
    await user.click(screen.getByRole('button', { name: t('Subscribe') }));

    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
    const source = FakeEventSource.instances[0] as FakeEventSource;
    expect(source.url.match(/service=/g)).toHaveLength(6);
  });

  it('caps the live-tail selection at fifteen services', async () => {
    const user = userEvent.setup();
    FakeEventSource.instances = [];
    stub.restore();
    vi.stubGlobal('EventSource', FakeEventSource);
    const many = {
      ...servicesResponse,
      items: Array.from({ length: 16 }, (_, index) => ({
        ...servicesResponse.items[0],
        name: `svc-${index}`,
      })),
    };
    stub = stubFetch([{ path: '/api/v1/services', body: many }]);
    renderApp(['/logs/live']);

    await user.click(await screen.findByLabelText(t('Services filter')));
    for (let index = 0; index < 15; index += 1) {
      await user.click(screen.getByRole('checkbox', { name: `svc-${index}` }));
    }

    expect(screen.getByRole('checkbox', { name: 'svc-15' })).toBeDisabled();
    expect(
      screen.getByText(t('Selected {count}/{max}', { count: 15, max: 15 })),
    ).toBeInTheDocument();
  });

  it('asks the operator to narrow an application with more than fifteen services', async () => {
    const user = userEvent.setup();
    FakeEventSource.instances = [];
    stub.restore();
    vi.stubGlobal('EventSource', FakeEventSource);
    const many = {
      ...servicesResponse,
      items: Array.from({ length: 16 }, (_, index) => ({
        ...servicesResponse.items[0],
        name: `svc-${index}`,
      })),
    };
    stub = stubFetch([
      {
        path: '/api/v1/apps',
        body: {
          items: [{ id: '9', name: 'big-app', status: 'ACTIVE', quota: {}, created_us: 1, keys: [] }],
        },
      },
      { path: '/api/v1/services', body: many },
    ]);
    renderApp(['/logs/live']);

    await screen.findByRole('option', { name: 'big-app' });
    await user.selectOptions(screen.getByLabelText(t('Application')), '9');
    await user.click(screen.getByLabelText(t('Services filter')));
    await screen.findByRole('checkbox', { name: 'svc-0' });
    await user.keyboard('{Escape}');
    await user.click(screen.getByRole('button', { name: t('Subscribe') }));

    expect(
      await screen.findByText(
        t('This application has {count} services; select at most {max}', {
          count: 16,
          max: 15,
        }),
      ),
    ).toBeInTheDocument();
    expect(FakeEventSource.instances).toHaveLength(0);
  });

  it('does not subscribe when the selected application has no services', async () => {
    const user = userEvent.setup();
    FakeEventSource.instances = [];
    stub.restore();
    vi.stubGlobal('EventSource', FakeEventSource);
    stub = stubFetch([
      {
        path: '/api/v1/apps',
        body: {
          items: [{ id: '9', name: 'empty-app', status: 'ACTIVE', quota: {}, created_us: 1, keys: [] }],
        },
      },
      { path: '/api/v1/services', body: { ...servicesResponse, items: [] } },
    ]);
    renderApp(['/logs/live']);

    await screen.findByRole('option', { name: 'empty-app' });
    await user.selectOptions(screen.getByLabelText(t('Application')), '9');
    await user.click(screen.getByLabelText(t('Services filter')));
    await screen.findByText(t('No data'));
    await user.keyboard('{Escape}');
    await user.click(screen.getByRole('button', { name: t('Subscribe') }));

    expect(await screen.findByText(t('This application has no services to tail'))).toBeInTheDocument();
    expect(FakeEventSource.instances).toHaveLength(0);
  });
});
