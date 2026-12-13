import { afterEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen } from '@testing-library/svelte';
import ComponentRow from './ComponentRow.svelte';
import type { Check, LatencyPoint, UptimeResponse } from '../lib/api';

afterEach(() => cleanup());

const mkCheck = (enabled: boolean): Check => ({
  check_id: 'dns', name: 'DNS', status: 'up', latency_ms: 12,
  last_check: Date.now(), uptime_24h: 1, latency_graph: enabled, type: 'dns',
});

const uptime: UptimeResponse = {
  check_id: 'dns', name: 'DNS', days: 1, overall_uptime: 1,
  buckets: [
    { start: 1000, end: 2000, uptime: 1, up: 2, total: 2 },
    { start: 2000, end: 3000, uptime: 1, up: 3, total: 3 },
  ],
};
const sparkline: LatencyPoint[] = [
  { timestamp: 1000, avg_latency_ms: 12, attempts: 1, up: 1 },
  { timestamp: 2000, avg_latency_ms: 20, attempts: 1, up: 1 },
  { timestamp: 3000, avg_latency_ms: 14, attempts: 1, up: 1 },
];

function mount(enabled: boolean, points: LatencyPoint[] | null = sparkline) {
  const onselect = vi.fn();
  const onbarclick = vi.fn();
  const rendered = render(ComponentRow, {
    props: {
      check: mkCheck(enabled), uptime, sparkline: points,
      onselect, onbarclick,
    },
  });
  return { ...rendered, onselect, onbarclick };
}

describe('compact public service rows', () => {
  it('renders the original latency chart when enabled', () => {
    const { container } = mount(true);
    expect(screen.getByRole('img', { name: 'Latency history for DNS' })).toBeInTheDocument();
    expect(container.querySelector('.public-service-latency')).toBeInTheDocument();
  });

  it('does not show a redundant chart heading when latency is enabled', () => {
    mount(true);
    expect(screen.getByRole('img', { name: 'Latency history for DNS' })).toBeInTheDocument();
    expect(screen.queryByText('Latency over selected window')).not.toBeInTheDocument();
  });

  it('labels an intentionally disabled public monitor as paused rather than unknown', () => {
    const paused: Check = { ...mkCheck(false), enabled: false, status: 'unknown' };
    render(ComponentRow, { props: {
      check: paused, uptime: undefined, sparkline: null,
      onselect: vi.fn(),
    } });
    expect(screen.getByRole('button', { name: /DNS/ })).toHaveTextContent('Paused');
    expect(screen.getByRole('button', { name: /DNS/ })).not.toHaveTextContent('Unknown ·');
  });

  it('says when a monitor was last seen once its status is no longer current', () => {
    const now = 1_800_000_000_000;
    const late: Check = { ...mkCheck(false), cron: '*/30 * * * * *', last_check: now - 2 * 3_600_000 };
    const { container } = render(ComponentRow, { props: {
      check: late, uptime, sparkline: null, onselect: vi.fn(), now,
    } });
    const row = screen.getByRole('button', { name: /^DNS/ });
    expect(row).toHaveTextContent('Last checked 2h ago');
    expect(row).not.toHaveTextContent('Operational');
    expect(container.querySelector('.public-service-row')).toHaveAttribute('data-status', 'unknown');
  });

  it('keeps a recently observed monitor live', () => {
    const now = 1_800_000_000_000;
    const fresh: Check = { ...mkCheck(false), cron: '*/30 * * * * *', last_check: now - 40_000 };
    render(ComponentRow, { props: { check: fresh, uptime, sparkline: null, onselect: vi.fn(), now } });
    expect(screen.getByRole('button', { name: /^DNS/ })).toHaveTextContent('Operational');
  });

  it('with no known schedule, notes an old observation without calling it stale', () => {
    const now = 1_800_000_000_000;
    const old: Check = { ...mkCheck(false), last_check: now - 2 * 3_600_000 };
    delete old.cron;
    const { container } = render(ComponentRow, { props: { check: old, uptime, sparkline: null, onselect: vi.fn(), now } });
    expect(screen.getByRole('button', { name: /^DNS/ })).toHaveTextContent('Operational · checked 2h ago');
    expect(container.querySelector('.public-service-row')).not.toHaveClass('stale');
    expect(container.querySelector('.public-service-row')).toHaveAttribute('data-status', 'up');
  });

  it('preserves no-data buckets as unknown rather than labeling them failures', () => {
    const check = mkCheck(false);
    render(ComponentRow, {
      props: {
        check,
        uptime: { ...uptime, buckets: [{ start: 1000, end: 2000, uptime: null, up: 0, total: 0 }] },
        sparkline: null,
        onselect: vi.fn(),
      },
    });
    const noDataBar = document.querySelector('.public-service-history .ubar.nodata');
    expect(noDataBar).toBeInTheDocument();
    expect(document.querySelector('.public-service-history .ubar.down')).not.toBeInTheDocument();
  });

  it('keeps latency hidden when disabled, even when sparkline samples exist', () => {
    mount(false);
    expect(screen.queryByRole('img', { name: /Latency history/ })).not.toBeInTheDocument();
  });

  it('does not fabricate a graph if fewer than two samples are available', () => {
    mount(true, sparkline.slice(0, 1));
    expect(screen.queryByRole('img', { name: /Latency history/ })).not.toBeInTheDocument();
  });

  it('opens each segment directly and keeps monitor navigation separate', async () => {
    const { onselect, onbarclick } = mount(true);
    const history = screen.getByRole('group', { name: 'Uptime history for DNS' });
    const segments = Array.from(history.querySelectorAll('button.ubar'));
    expect(segments).toHaveLength(2);
    // One Tab stop for the whole strip, on the newest segment.
    expect(segments.map((s) => s.getAttribute('tabindex'))).toEqual(['-1', '0']);
    expect(segments[0]).toHaveAccessibleName(/100% up|operational/i);
    await fireEvent.click(segments[0]);
    expect(onbarclick).toHaveBeenCalledWith('dns', uptime.buckets[0]);
    expect(onselect).not.toHaveBeenCalled();
    expect(screen.queryByRole('combobox')).not.toBeInTheDocument();
    await fireEvent.click(screen.getByRole('button', { name: /^DNS/ }));
    expect(onselect).toHaveBeenCalledWith('dns');
  });
});
