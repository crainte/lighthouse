import { afterEach, describe, expect, it } from 'vitest';
import { cleanup, render, screen } from '@testing-library/svelte';
import PublicStatusHero from './PublicStatusHero.svelte';
import type { Check, Incident } from '../lib/api';

afterEach(() => cleanup());
const check = (name: string, status: Check['status']): Check => ({
  check_id: name, name, status, last_check: Date.now(),
  latency_ms: 20, uptime_24h: 1,
});
const incident: Incident = {
  id: 'inc-1', title: 'DNS service disruption', state: 'investigating',
  started_at: Date.now() - 900_000, resolved_at: null, duration_ms: 900_000,
  global: false, origin_check: 'dns', checks: [{ check_id: 'dns', source: 'origin' }],
  acknowledged: true,
};

describe('public status lighthouse hero', () => {
  it('keeps the lighthouse and neutral waiting message when global has no regions', () => {
    render(PublicStatusHero, { props: { checks: [], incidents: [], waitingForRegions: true } });
    const region = screen.getByRole('region', { name: 'Current service status' });
    expect(region).toHaveClass('awaiting');
    expect(region).toHaveAttribute('data-health', 'unknown');
    expect(region).toHaveTextContent('Waiting for regional reports');
    expect(region).not.toHaveTextContent('All systems operational');
  });

  it('renders the calm scene and an honest all-clear from healthy observations', () => {
    render(PublicStatusHero, { props: { checks: [check('dns', 'up')], incidents: [] } });
    const region = screen.getByRole('region', { name: 'Current service status' });
    expect(region).toHaveAttribute('data-health', 'operational');
    expect(region).toHaveTextContent('All systems operational');
    expect(region).toHaveTextContent('Newest observation among monitors shown:');
  });

  it('does not use a disabled monitor as the latest service observation', () => {
    const now = Date.now();
    render(PublicStatusHero, { props: {
      checks: [
        { ...check('dns', 'up'), enabled: true, last_check: now - 330_000 },
        { ...check('paused', 'unknown'), enabled: false, last_check: now - 1_000 },
      ],
      incidents: [],
    } });
    const region = screen.getByRole('region', { name: 'Current service status' });
    expect(region).toHaveTextContent('Newest observation among monitors shown: 5m ago');
    expect(region).not.toHaveTextContent('just now');
  });

  it('does not claim all-clear when the incident feed is unavailable', () => {
    render(PublicStatusHero, { props: { checks: [check('dns', 'up')], incidents: [], incidentFeed: 'unavailable' } });
    const region = screen.getByRole('region', { name: 'Current service status' });
    expect(region).toHaveTextContent('Monitors look normal');
    expect(region).toHaveTextContent('an ongoing incident can’t be ruled out');
    expect(region).not.toHaveTextContent(/no active incidents|all systems operational/i);
    // Neutral, never the green operational treatment.
    expect(region).toHaveAttribute('data-health', 'unconfirmed');
    expect(region.querySelector('.public-state-banner')).not.toHaveClass('operational');
  });

  it('keeps the operational treatment while incidents are still loading', () => {
    render(PublicStatusHero, { props: { checks: [check('dns', 'up')], incidents: [], incidentFeed: 'loading' } });
    const region = screen.getByRole('region', { name: 'Current service status' });
    expect(region).toHaveTextContent('Monitors reporting normal operation');
    expect(region).toHaveTextContent('Checking for published incidents.');
    expect(region).toHaveAttribute('data-health', 'operational');
  });

  it('does not imply no incidents when incident history is capped', () => {
    render(PublicStatusHero, { props: { checks: [check('dns', 'up')], incidents: [], incidentHistoryCapped: true } });
    const region = screen.getByRole('region', { name: 'Current service status' });
    expect(region).toHaveAttribute('data-health', 'unconfirmed');
    expect(region).toHaveTextContent('Incident history is incomplete');
    expect(region).not.toHaveTextContent(/no active incidents|all systems operational/i);
  });

  it('makes capped history clear even when an incident is visible', () => {
    render(PublicStatusHero, { props: { checks: [check('dns', 'up')], incidents: [incident], incidentHistoryCapped: true } });
    expect(screen.getByRole('region', { name: 'Current service status' })).toHaveTextContent('additional ongoing incidents may be missing');
  });

  it('changes to an incident treatment when the public API reports one', () => {
    render(PublicStatusHero, { props: { checks: [check('dns', 'up')], incidents: [incident] } });
    const region = screen.getByRole('region', { name: 'Current service status' });
    expect(region).toHaveClass('storm');
    expect(region).toHaveAttribute('data-health', 'incident');
    expect(region).toHaveClass('has-incident');
    expect(region).toHaveTextContent('Active incident');
    expect(region).not.toHaveTextContent(incident.title);
  });

  it('never reports healthy when a paged section is down or observations are unknown', () => {
    render(PublicStatusHero, {
      props: {
        checks: [check('dns', 'up')],
        incidents: [],
        sections: [{ name: 'remote', status: 'down', checks: 1, down: 1, degraded: 0 }],
      },
    });
    const region = screen.getByRole('region', { name: 'Current service status' });
    expect(region).toHaveAttribute('data-health', 'unknown');
    expect(region).toHaveTextContent('previously reported failure may be out of date');
    expect(region).not.toHaveTextContent('All systems operational');
  });
});
