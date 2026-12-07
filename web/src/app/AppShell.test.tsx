import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { setLang, t } from '../i18n';
import { renderApp } from '../test/renderApp';
import { stubFetch, type FetchStub } from '../test/httpMock';

const NOW = 1_735_689_600_000;
const servicesResponse = {
  items: [],
  window: { from_us: (NOW - 86_400_000) * 1000, to_us: NOW * 1000, clamped: false },
  warnings: [],
};

let stub: FetchStub;

beforeEach(() => {
  setLang('zh-CN');
  stub = stubFetch([{ path: '/api/v1/services', body: servicesResponse }]);
});

afterEach(() => {
  stub.restore();
  setLang('zh-CN');
});

const systemInfo = {
  version: 'v9.9.9',
  node_id: 'coding-new-1',
  roles: ['collector', 'chunker', 'indexer', 'compactor', 'retention', 'query'],
  server_time_us: NOW * 1000,
  bucket_tz: 'Asia/Shanghai',
  retention: { hot_days: 15, cold_days: 180, hot_min_level: 'WARN' },
  query: { seal_lag_seconds: 300 },
  chunker: { segment_max_age_seconds: 300 },
};

describe('AppShell language switch', () => {
  it('re-renders the routed page in the newly selected language', async () => {
    const user = userEvent.setup();
    renderApp(['/services']);

    expect(await screen.findByRole('heading', { name: '服务概览' })).toBeInTheDocument();
    await user.selectOptions(screen.getByLabelText(t('Language')), 'en');

    // The route element is memoized by React Router; without the language key
    // the page kept rendering its old zh-CN strings.
    expect(await screen.findByRole('heading', { name: 'Service overview' })).toBeInTheDocument();
    expect(screen.queryByRole('heading', { name: '服务概览' })).not.toBeInTheDocument();
  });

  it('shows the server version and a compact system summary when available', async () => {
    stub.restore();
    stub = stubFetch([
      { path: '/api/v1/services', body: servicesResponse },
      { path: '/api/v1/system/info', body: systemInfo },
    ]);
    renderApp(['/services']);

    expect(await screen.findByText('goLogs v9.9.9')).toBeInTheDocument();
    const summary = await screen.findByTestId('system-summary');
    expect(summary).toHaveTextContent('节点 coding-new-1');
    expect(summary).toHaveTextContent('6 个角色');
    expect(summary).toHaveTextContent('冷数据约 10 分钟后可检索');
  });

  it('degrades silently when the older server has no /system/info', async () => {
    renderApp(['/services']);
    expect(await screen.findByRole('heading', { name: '服务概览' })).toBeInTheDocument();

    expect(document.querySelector('.sidebar-footer')?.textContent).toBe('goLogs');
    expect(screen.queryByTestId('system-summary')).toBeEmptyDOMElement();
    // The page is not blocked by the missing metadata endpoint.
    expect(screen.getByRole('heading', { name: '服务概览' })).toBeInTheDocument();
  });
});
