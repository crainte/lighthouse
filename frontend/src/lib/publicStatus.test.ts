import { describe, expect, it } from 'vitest';
import type { Incident } from './api';
import { summarizePublicStatus, publicStatusLabel, incidentStateLabel, UPTIME_DEFINITION } from './publicStatus';

const incident = (overrides: Partial<Incident> = {}): Incident => ({
  id: 'incident-1', title: 'DNS service disruption',
  state: 'investigating', started_at: 123, resolved_at: null,
  duration_ms: 10000, global: false, origin_check: 'dns', checks: [{ check_id: 'dns', source: 'origin' }],
  acknowledged: true, ...overrides,
});

describe('public status summary', () => {
  it('never calls an empty global-only deployment healthy or an outage', () => {
    const waiting = summarizePublicStatus([], [], [], true);
    expect(waiting).toEqual({
      tone: 'unknown',
      title: 'Waiting for regional reports',
      detail: expect.stringContaining('no regional coordinators are reporting'),
      activeIncidentCount: 0,
    });
    // Regular coordinators with no checks have a distinct, generic no-data state.
    expect(summarizePublicStatus([], []).title).toBe('No status data available');
  });

  it('reports healthy services only when every observation is healthy', () => {
    expect(summarizePublicStatus([{ status: 'up' }, { status: 'up' }], []).tone).toBe('operational');
    expect(summarizePublicStatus([{ status: 'up' }, { status: 'unknown' }], []).tone).toBe('unknown');
    expect(summarizePublicStatus([], []).tone).toBe('unknown');
  });

  it('ignores deliberately disabled monitors, including stale failures and unknowns', () => {
    const status = summarizePublicStatus([
      { status: 'up', enabled: true },
      { status: 'unknown', enabled: false },
      { status: 'down', enabled: false },
    ], []);
    expect(status.tone).toBe('operational');
    expect(status.title).toBe('All systems operational');
  });

  it('does not invent an all-clear when every visible monitor is disabled', () => {
    const status = summarizePublicStatus([{ status: 'unknown', enabled: false }], []);
    expect(status.tone).toBe('unknown');
    expect(status.title).toBe('No status data available');
  });

  it('distinguishes degraded service from partial and complete outages', () => {
    expect(summarizePublicStatus([{ status: 'up' }, { status: 'degraded' }], []).tone).toBe('degraded');
    expect(summarizePublicStatus([{ status: 'up' }, { status: 'down' }], []).title).toBe('Partial service outage');
    expect(summarizePublicStatus([{ status: 'down' }, { status: 'down' }], []).title).toBe('Major service outage');
  });

  it('includes server-published sections hidden behind their own pages', () => {
    expect(summarizePublicStatus([{ status: 'up' }], [], [{ status: 'down' }]).tone).toBe('outage');
    expect(summarizePublicStatus([{ status: 'up' }], [], [{ status: 'degraded' }]).tone).toBe('degraded');
    expect(summarizePublicStatus([{ status: 'up' }], [], [{ status: 'unknown' }]).tone).toBe('unknown');
  });

  it('ignores a section whose members are all paused', () => {
    const status = summarizePublicStatus([{ status: 'up' }], [], [
      { status: 'unknown', checks: 3, paused: 3 },
      { status: 'down', checks: 4, paused: 0 },
    ]);
    expect(status.tone).toBe('outage');
    expect(summarizePublicStatus([{ status: 'up' }], [], [{ status: 'unknown', checks: 3, paused: 3 }]).tone).toBe('operational');
  });

  it('gives actual open incidents priority and does not fabricate an ETA', () => {
    const summary = summarizePublicStatus([{ status: 'up' }], [incident()]);
    expect(summary.title).toBe('Active incident');
    expect(summary.tone).toBe('incident');
    expect(summary.activeIncidentCount).toBe(1);
    expect(summary.detail).not.toMatch(/ETA|resolved by|estimated recovery/i);
  });

  it('keeps the overall observed outage distinct from the newest published incident', () => {
    const summary = summarizePublicStatus([{ status: 'up' }, { status: 'down' }], [
      incident(), incident({ id: 'incident-2', title: 'Delay sending receipts', started_at: 124 }),
    ]);
    expect(summary).toEqual({
      tone: 'outage', title: 'Partial service outage', detail: '2 active incidents', activeIncidentCount: 2,
    });
    expect(summarizePublicStatus([{ status: 'degraded' }], [incident()]).title).toBe('Degraded service performance');
  });

  it('does not treat a resolved incident as ongoing', () => {
    const summary = summarizePublicStatus([{ status: 'up' }], [
      incident({ state: 'resolved', resolved_at: 145 }),
    ]);
    expect(summary.tone).toBe('operational');
    expect(summary.activeIncidentCount).toBe(0);
  });
});

describe('public vocabulary', () => {
  it('uses one word per monitor state', () => {
    expect(publicStatusLabel({ status: 'up' })).toBe('Operational');
    expect(publicStatusLabel({ status: 'degraded' })).toBe('Degraded');
    expect(publicStatusLabel({ status: 'down' })).toBe('Down');
    expect(publicStatusLabel({ status: 'unknown' })).toBe('Unknown');
    expect(publicStatusLabel({ status: 'up', enabled: false })).toBe('Paused');
  });

  it('writes incident states out in sentence case for every reader', () => {
    expect(incidentStateLabel('investigating')).toBe('Investigating');
    expect(incidentStateLabel('resolved')).toBe('Resolved');
  });

  it('defines uptime as time, not attempts', () => {
    expect(UPTIME_DEFINITION).toMatch(/share of this window the monitor was up/);
  });
});

describe('stale observations in the verdict', () => {
  const NOW = Date.UTC(2027, 0, 15, 12);
  const live = { status: 'up' as const, cron: '*/30 * * * * *', last_check: NOW - 10_000 };
  const quiet = { status: 'up' as const, cron: '*/30 * * * * *', last_check: NOW - 3_600_000 };

  it('only claims last-known health when every monitor has gone quiet', () => {
    const s = summarizePublicStatus([quiet, quiet], [], [], false, NOW);
    expect(s.tone).toBe('stale');
    expect(s.title).toBe('Last known: operational');
    expect(s.detail).toMatch(/can’t be confirmed/);
    expect(s.detail).toMatch(/isn’t automatically an outage/);
  });

  it('keeps the verdict but names quiet monitors when only some are', () => {
    const s = summarizePublicStatus([live, quiet], [], [], false, NOW);
    expect(s.tone).toBe('operational');
    expect(s.detail).toMatch(/1 monitor hasn’t reported on schedule/);
  });

  it('never calls a monitor quiet without a readable schedule, or without a clock', () => {
    const noCron = { status: 'up' as const, last_check: NOW - 30 * 86_400_000 };
    expect(summarizePublicStatus([noCron], [], [], false, NOW).tone).toBe('operational');
    expect(summarizePublicStatus([quiet], []).tone).toBe('operational');
  });

  it('does not describe stale failures as current outages', () => {
    expect(summarizePublicStatus([quiet], [incident()], [], false, NOW).tone).toBe('incident');
    for (const status of ['down', 'degraded'] as const) {
      const staleFailure = { ...quiet, status };
      const summary = summarizePublicStatus([staleFailure], [], [], false, NOW);
      expect(summary.tone).toBe('unknown');
      expect(summary.detail).toMatch(/previously reported failure may be out of date/);
      expect(summarizePublicStatus([live, staleFailure], [], [], false, NOW).tone).toBe('unknown');
      expect(summarizePublicStatus([staleFailure], [incident()], [], false, NOW).tone).toBe('incident');
    }
    expect(summarizePublicStatus([{ ...quiet, status: 'unknown' }], [], [], false, NOW).tone).toBe('unknown');
    expect(summarizePublicStatus([{ ...live, status: 'down' }, quiet], [], [], false, NOW).title).toBe('Partial service outage');
  });

  it('does not treat untimestamped hidden-section failures as current', () => {
    const summary = summarizePublicStatus([live], [], [{ name: 'Hidden', status: 'down', checks: 3 }], false, NOW);
    expect(summary.tone).toBe('unknown');
    expect(summary.detail).toMatch(/previously reported failure may be out of date/);
    // A current visible failure still takes precedence.
    expect(summarizePublicStatus([{ ...live, status: 'down' }], [], [{ name: 'Hidden', status: 'down', checks: 3 }], false, NOW).tone).toBe('outage');
  });

  it('does not confirm health from an unseen untimestamped healthy section', () => {
    const section = { name: 'Hidden', status: 'up' as const, checks: 3, paused: 0 };
    const summary = summarizePublicStatus([], [], [section], false, NOW);
    expect(summary.tone).toBe('stale');
    expect(summary.title).toBe('Last known: operational');
    expect(summary.detail).toMatch(/no observation timestamps.*can’t be confirmed/);
    expect(summarizePublicStatus([live], [], [section], false, NOW).tone).toBe('stale');
    expect(summarizePublicStatus([{ ...live, status: 'down' }], [], [section], false, NOW).tone).toBe('outage');
    expect(summarizePublicStatus([{ ...live, status: 'degraded' }], [], [section], false, NOW).tone).toBe('degraded');
    expect(summarizePublicStatus([], [incident()], [section], false, NOW).tone).toBe('incident');
    // Preserve the existing behavior when a clock is not supplied.
    expect(summarizePublicStatus([], [], [section]).tone).toBe('operational');
  });

  it('counts a rollup as evidence only for monitors this page does not show', () => {
    const inGroup = { ...quiet, group: 'Core' };
    // Every member is on the page and quiet: the rollup adds nothing.
    expect(summarizePublicStatus([inGroup, inGroup], [], [{ name: 'Core', status: 'up', checks: 2, paused: 0 }], false, NOW).tone).toBe('stale');
    // Unseen members have no timestamp: their health is last known, not confirmed.
    expect(summarizePublicStatus([inGroup], [], [{ name: 'Core', status: 'up', checks: 3, paused: 0 }], false, NOW).tone).toBe('stale');
    expect(summarizePublicStatus([quiet], [], [{ name: 'Edge', status: 'up', checks: 3, paused: 0 }], false, NOW).tone).toBe('stale');
  });
});
