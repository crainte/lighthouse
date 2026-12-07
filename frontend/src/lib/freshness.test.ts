import { describe, expect, it } from 'vitest';
import type { Check } from './api';
import { AGE_NOTE_MS, freshness, isStale, nextRun, parseCron, staleAt } from './freshness';

// 2027-01-15 12:00:00 UTC, a Friday.
const NOW = Date.UTC(2027, 0, 15, 12, 0, 0);
const check = (over: Partial<Check> = {}): Check => ({
  check_id: 'c', name: 'C', status: 'up', latency_ms: 10, last_check: NOW - 1000, uptime_24h: 1, ...over,
});
const next = (cron: string, after: number) => nextRun(parseCron(cron)!, after);

describe('parseCron / nextRun', () => {
  it('reads the fixed-step schedules the coordinator writes', () => {
    expect(next('*/30 * * * * *', NOW)).toBe(NOW + 30_000);
    expect(next('*/5 * * * *', NOW)).toBe(NOW + 300_000);
    expect(next('0 0 */2 * * *', NOW)).toBe(NOW + 7_200_000);
  });

  it('repairs the legacy */60 the same way the backend does', () => {
    expect(next('*/60 * * * * *', NOW)).toBe(NOW + 60_000);
    expect(next('0 */60 * * * *', NOW)).toBe(NOW + 3_600_000);
  });

  it('handles irregular schedules: fixed times, lists, ranges, names', () => {
    expect(next('0 0 3 * * *', NOW)).toBe(Date.UTC(2027, 0, 16, 3));
    expect(next('0 0,30 9-17 * * *', NOW)).toBe(Date.UTC(2027, 0, 15, 12, 30));
    // Weekdays count from Sunday = 1, as in the cron crate; NOW is a Friday.
    expect(next('0 0 9 * * MON', NOW)).toBe(Date.UTC(2027, 0, 18, 9));
    expect(next('0 0 9 * * 2', NOW)).toBe(Date.UTC(2027, 0, 18, 9));
    expect(next('0 0 0 1 JAN *', NOW)).toBe(Date.UTC(2028, 0, 1));
    expect(next('0 0 0 29 2 *', NOW)).toBe(Date.UTC(2028, 1, 29));
  });

  it('refuses what it cannot read instead of guessing', () => {
    for (const cron of ['', 'nonsense', '0 0 L * * *', '0 0 9 * * 1#2', '0 0 9 * * 0', '0 61 * * * *', undefined]) {
      expect(parseCron(cron)).toBeNull();
    }
  });
});

describe('freshness', () => {
  it('goes stale after three missed runs plus slack', () => {
    const last = NOW - 1000;
    // Seen 11:59:59; runs due 12:00:00, 12:00:30, 12:01:00; plus a minute.
    expect(staleAt('*/30 * * * * *', last)).toBe(NOW + 120_000);
    expect(freshness(check({ cron: '*/30 * * * * *', last_check: NOW - 140_000 }), NOW)).toBe('current');
    expect(freshness(check({ cron: '*/30 * * * * *', last_check: NOW - 160_000 }), NOW)).toBe('stale');
  });

  it('judges a daily schedule by its next runs, not a fixed guess', () => {
    const daily = '0 0 3 * * *';
    // Seen at today's 03:00 run: nine hours later it is current.
    expect(freshness(check({ cron: daily, last_check: Date.UTC(2027, 0, 15, 3) }), NOW)).toBe('current');
    // Last seen four days ago: three daily runs have been missed.
    expect(freshness(check({ cron: daily, last_check: Date.UTC(2027, 0, 11, 3) }), NOW)).toBe('stale');
  });

  it('never calls a monitor stale without a readable schedule; only notes its age', () => {
    expect(freshness(check({ last_check: NOW - AGE_NOTE_MS + 1000 }), NOW)).toBe('current');
    expect(freshness(check({ last_check: NOW - 2 * 3_600_000 }), NOW)).toBe('aged');
    expect(freshness(check({ cron: '0 0 L * * *', last_check: NOW - 2 * 3_600_000 }), NOW)).toBe('aged');
    expect(isStale(check({ last_check: NOW - 30 * 86_400_000 }), NOW)).toBe(false);
  });

  it('leaves paused and never-reported monitors to their own states', () => {
    const old = NOW - 30 * 86_400_000;
    expect(freshness(check({ enabled: false, cron: '*/30 * * * * *', last_check: old }), NOW)).toBe('current');
    expect(freshness(check({ last_check: 0 }), NOW)).toBe('current');
    expect(freshness(check({ last_check: Number.NaN }), NOW)).toBe('current');
  });
});
