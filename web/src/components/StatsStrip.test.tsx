import { render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { ROUTER_FUTURE } from '../app/routes';
import { describe, expect, it } from 'vitest';
import type { QueryStats } from '../api/types';
import { t } from '../i18n';
import { formatLocalWindowTime } from '../lib/time';
import { StatsStrip, WarningsBanners } from './StatsStrip';

const stats = (overrides: Partial<QueryStats> = {}): QueryStats => ({
  path: 'cold',
  scanned_segments: 12,
  scanned_bytes: 1024 * 1024,
  pruned_segments: 3,
  elapsed_ms: 42,
  ...overrides,
});

const renderBanners = (
  warnings: Parameters<typeof WarningsBanners>[0]['warnings'],
  recentGap?: Parameters<typeof WarningsBanners>[0]['recentGap'],
) =>
  render(
    <MemoryRouter future={ROUTER_FUTURE}>
      <WarningsBanners warnings={warnings} recentGap={recentGap} />
    </MemoryRouter>,
  );

describe('StatsStrip', () => {
  it('shows the scan accounting and the scan_truncated badge', () => {
    render(<StatsStrip stats={stats({ scan_truncated: true })} />);
    expect(screen.getByLabelText('路径：冷路径')).toBeInTheDocument();
    expect(screen.getByText('已裁剪 3 个分段')).toBeInTheDocument();
    expect(screen.getByText('扫描被提前终止，结果可能不完整')).toBeInTheDocument();
  });

  it('renders the skipped segment count of a partial cold result', () => {
    render(<StatsStrip stats={stats({ skipped_segments: 2 })} />);
    expect(screen.getByText('跳过 2 个分段')).toBeInTheDocument();
  });

  it('renders nothing without stats', () => {
    const { container } = render(<StatsStrip />);
    expect(container).toBeEmptyDOMElement();
  });
});

describe('WarningsBanners', () => {
  it('keeps the documented banners', () => {
    renderBanners(['window_clamped', 'recent_gap', 'scan_truncated']);
    expect(screen.getByText('时间窗早于保留期，已自动裁剪到保留期起点')).toBeInTheDocument();
    expect(screen.getByText('最近 5 分钟内的冷数据尚未封存，这一段仅包含 WARN 及以上日志')).toBeInTheDocument();
    expect(screen.getByText('扫描被提前终止，结果可能不完整')).toBeInTheDocument();
  });

  it('shows the actual recent-gap range and min level when the server provides it', () => {
    const gap = {
      from_us: 1_735_689_300_000_000,
      to_us: 1_735_689_600_000_000,
      min_level: 'WARN' as const,
    };
    renderBanners(['recent_gap'], gap);
    expect(
      screen.getByText(
        t('Logs below {level} in {from} – {to} may be missing until sealed (they appear automatically after sealing).', {
          level: 'WARN',
          from: formatLocalWindowTime(gap.from_us),
          to: formatLocalWindowTime(gap.to_us),
        }),
      ),
    ).toBeInTheDocument();
    expect(
      screen.queryByText('最近 5 分钟内的冷数据尚未封存，这一段仅包含 WARN 及以上日志'),
    ).not.toBeInTheDocument();
  });

  it('falls back to the legacy recent-gap text when only the warning is present', () => {
    renderBanners(['recent_gap']);
    expect(
      screen.getByText('最近 5 分钟内的冷数据尚未封存，这一段仅包含 WARN 及以上日志'),
    ).toBeInTheDocument();
  });

  it('renders segments_skipped and spans_truncated as informational chips', () => {
    renderBanners(['segments_skipped', 'spans_truncated']);
    expect(screen.getByText('部分分段不可读，结果可能不完整')).toBeInTheDocument();
    expect(screen.getByText('链路 span 数超过上限，结果不完整')).toBeInTheDocument();
    // Informational: no warning banner, no live-tail detour.
    expect(screen.queryByText('Recent window is incomplete')).not.toBeInTheDocument();
  });

  it('deduplicates the warnings and ignores unknown codes', () => {
    renderBanners(['segments_skipped', 'segments_skipped', 'some_new_code' as never]);
    expect(screen.getAllByText('部分分段不可读，结果可能不完整')).toHaveLength(1);
    expect(screen.queryByText('some_new_code')).not.toBeInTheDocument();
  });

  it('renders nothing without warnings', () => {
    const { container } = renderBanners([]);
    expect(container).toBeEmptyDOMElement();
  });
});
