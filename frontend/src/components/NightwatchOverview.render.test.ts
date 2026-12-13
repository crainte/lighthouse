import { fireEvent, render, screen, waitFor } from '@testing-library/svelte';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import NightwatchOverview from './NightwatchOverview.svelte';
import { fetchAgents, fetchUptimeStrips } from '../lib/api';
import { fetchCluster, fetchRegionTree } from '../lib/admin';
import type { Check } from '../lib/api';

beforeEach(() => {
  vi.stubGlobal('matchMedia', vi.fn(() => ({ matches: true, addEventListener: vi.fn(), removeEventListener: vi.fn() })));
});

vi.mock('../lib/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../lib/api')>()),
  fetchAgents: vi.fn(() => new Promise(() => {})),
  fetchUptimeStrips: vi.fn(() => new Promise(() => {})),
}));
vi.mock('../lib/admin', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../lib/admin')>()),
  fetchCluster: vi.fn(() => new Promise(() => {})),
  fetchRegionTree: vi.fn(() => new Promise(() => {})),
}));

const check = (name: string, status: Check['status'] = 'up'): Check => ({ check_id: name, name, status, type: 'http', latency_ms: 12, last_check: 1, uptime_24h: 1 });
const callbacks = () => ({ onOpenCheck: vi.fn(), onOpenIncident: vi.fn(), onPanel: vi.fn(), onAddCheck: vi.fn(), onRetry: vi.fn(), onExpired: vi.fn() });
const props = (overrides = {}) => ({ checks: [], totalChecks: 0, hasMore: false, incidents: [], groups: [], alerts: [], fleet: [], maintenance: [], loading: false, error: null, wsStatus: 'open', nodeMode: 'coordinator' as const, ...callbacks(), ...overrides });

describe('NightwatchOverview', () => {
  it('does not claim operational health while loading', () => {
    const { container } = render(NightwatchOverview, { props: props({ loading: true }) });
    expect(screen.getByRole('heading', { name: 'Establishing visibility' })).toBeInTheDocument();
    expect(screen.getByText('Loading current monitor states…')).toBeInTheDocument();
    expect(screen.queryByText('All systems operational')).not.toBeInTheDocument();
    expect(container.querySelector('.landscape.unknown')).not.toBeNull();
  });

  it('puts monitor health before regional infrastructure and links to monitors', async () => {
    const onPanel = vi.fn();
    render(NightwatchOverview, { props: props({ checks: [check('API')], totalChecks: 1, onPanel, fleet: [{ kind: 'region', name: 'eu-west', status: 'up', healthy: 1, total: 1 }] }) });
    const monitors = screen.getByRole('region', { name: 'Monitor health' });
    const regions = screen.getByRole('region', { name: 'Regions' });
    expect(monitors.compareDocumentPosition(regions) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    await fireEvent.click(screen.getByRole('button', { name: /View all monitors/ }));
    expect(onPanel).toHaveBeenCalledWith('checks');
  });

  it('invites the first monitor when none exist', async () => {
    const onAddCheck = vi.fn();
    render(NightwatchOverview, { props: props({ onAddCheck }) });
    expect(screen.getByRole('heading', { name: 'Your watch starts here' })).toBeInTheDocument();
    await fireEvent.click(screen.getAllByRole('button', { name: /Add your first monitor/ })[0]);
    expect(onAddCheck).toHaveBeenCalledOnce();
  });

  it('does not claim passing monitors when live updates disconnect', () => {
    render(NightwatchOverview, { props: props({ checks: [check('API')], totalChecks: 1, wsStatus: 'closed' }) });
    expect(screen.getByRole('heading', { name: 'Visibility interrupted' })).toBeInTheDocument();
    expect(screen.queryByText('All systems operational')).not.toBeInTheDocument();
  });

  it('keeps the light on and shows a warning light when a monitor is down', () => {
    const { container } = render(NightwatchOverview, { props: props({ checks: [check('API'), check('Cache', 'down')], totalChecks: 2 }) });
    expect(screen.getByRole('heading', { name: 'Partial service disruption' })).toBeInTheDocument();
    expect(container.querySelector('.landscape.down')).not.toBeNull();
    const scene = container.querySelector('.photo-landscape.down .photo-scene');
    expect(scene?.querySelector('image')).not.toBeNull();
    expect(scene?.querySelector('.photo-warning')).not.toBeNull();
    expect(scene?.getAttribute('viewBox')).toBe('0 0 2172 724');
  });

  it('describes an unknown-only monitor without claiming degradation', () => {
    const { container } = render(NightwatchOverview, { props: props({ checks: [check('API', 'unknown')], totalChecks: 1 }) });
    expect(screen.getByRole('heading', { name: 'Monitor status unknown' })).toBeInTheDocument();
    expect(screen.getByText('One monitor’s status could not be confirmed.')).toBeInTheDocument();
    expect(container.querySelector('.landscape.unknown')).not.toBeNull();
  });

  it('keeps unknown monitors visible in a mixed operational fleet', () => {
    const { container } = render(NightwatchOverview, { props: props({ checks: [check('API'), check('Queue', 'unknown')], totalChecks: 2 }) });
    expect(screen.getByRole('heading', { name: 'Monitor status unknown' })).toBeInTheDocument();
    expect(container.querySelector('.landscape.unknown')).not.toBeNull();
  });

  it('uses an amber atmosphere for degraded monitors', () => {
    const { container } = render(NightwatchOverview, { props: props({ checks: [check('API'), check('Queue', 'degraded')], totalChecks: 2 }) });
    expect(screen.getByRole('heading', { name: 'Degraded performance' })).toBeInTheDocument();
    expect(container.querySelector('.landscape.degraded')).not.toBeNull();
  });

  it('does not claim nothing needs attention while agent data is still loading', () => {
    render(NightwatchOverview, { props: props({ checks: [check('API')], totalChecks: 1 }) });
    expect(screen.getByText('Checking agent and assignment health…')).toBeInTheDocument();
    expect(screen.queryByText(/Nothing needs attention/)).not.toBeInTheDocument();
  });

  it('does not claim nothing needs attention when agent data fails', async () => {
    vi.mocked(fetchAgents).mockRejectedValueOnce(new Error('offline'));
    vi.mocked(fetchCluster).mockRejectedValueOnce(new Error('offline'));
    vi.mocked(fetchRegionTree).mockRejectedValueOnce(new Error('offline'));
    render(NightwatchOverview, { props: props({ checks: [check('API')], totalChecks: 1 }) });
    await waitFor(() => expect(screen.getByText('Agent health could not be confirmed')).toBeInTheDocument());
    expect(screen.queryByText(/Nothing needs attention/)).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: /Retry agent data/ })).toBeInTheDocument();
  });

  it('reports agent connectivity without inferring embedded identity', async () => {
    const agent = { agent_id: 'local', zone: 'unknown', region: 'unknown', last_seen: Date.now(), checks_reporting: 1, results_24h: 1, status: 'up' as const, retired: false, assigned_checks: 0, poll_rtt_ms: 0, version: null, coordinator: null, kinds: null };
    vi.mocked(fetchAgents).mockResolvedValueOnce({ agents: [agent, { ...agent, agent_id: 'remote', status: 'down' }], checks_with_no_live_agent: [], checks_no_agent_can_run: [], checks_with_no_live_agent_total: 0, checks_no_agent_can_run_total: 0 });
    vi.mocked(fetchCluster).mockRejectedValueOnce(new Error('offline'));
    vi.mocked(fetchRegionTree).mockRejectedValueOnce(new Error('offline'));
    render(NightwatchOverview, { props: props() });
    expect(await screen.findByText('1 / 2 online')).toBeInTheDocument();
    expect(screen.queryByText('Embedded agent')).not.toBeInTheDocument();
    expect(screen.getByText('One agent stopped reporting')).toBeInTheDocument();
  });

  it('shows region flags and separates service health from reporting coverage', async () => {
    const onPanel = vi.fn();
    render(NightwatchOverview, { props: props({ onPanel, fleet: [
      { kind: 'region', name: 'us-east', status: 'up', healthy: 1, total: 2 },
      { kind: 'region', name: 'eu-west', status: 'up', healthy: 2, total: 2 },
    ] }) });
    const region = screen.getByRole('region', { name: 'Regions' });
    const rows = region.querySelectorAll('.station');
    expect(rows[0]).toHaveTextContent('us-east');
    expect(rows[0]).toHaveTextContent('🇺🇸');
    expect(rows[0]).toHaveTextContent('Services');
    expect(rows[0]).toHaveTextContent('Unknown');
    expect(rows[0]).toHaveTextContent('Agents reporting');
    expect(rows[0]).toHaveTextContent('1 of 2');
    expect(rows[1]).toHaveTextContent('eu-west');
    expect(rows[1].querySelector('.station-flag')).toHaveTextContent('🇪🇺');
    await fireEvent.click(screen.getByRole('button', { name: /View regions/ }));
    expect(onPanel).toHaveBeenCalledWith('region-tree');
  });

  it('does not call a region operational when some monitor states are unknown', async () => {
    const policy = { degraded_when: 'any', down_when: 'all' } as const;
    vi.mocked(fetchRegionTree).mockResolvedValueOnce({ checks: ['up', 'unknown'].map((state, i) => ({
      check_id: i ? 'Queue' : 'API', name: i ? 'Queue' : 'API', state: state as 'up' | 'unknown', effective_policy: policy,
      regions: [{ region: 'eu-west', state: state as 'up' | 'unknown', effective_policy: policy, zones: [] }],
    })) });
    vi.mocked(fetchAgents).mockResolvedValueOnce({ agents: [], checks_with_no_live_agent: [], checks_no_agent_can_run: [], checks_with_no_live_agent_total: 0, checks_no_agent_can_run_total: 0 });
    vi.mocked(fetchCluster).mockRejectedValueOnce(new Error('offline'));
    render(NightwatchOverview, { props: props({ checks: [check('API'), check('Queue', 'unknown')], totalChecks: 2 }) });
    await waitFor(() => expect(screen.getByRole('region', { name: 'Regions' })).toHaveTextContent('Some unknown'));
    expect(screen.getByRole('region', { name: 'Regions' })).not.toHaveTextContent('Operational');
  });

  it('flags partial regional data even when the request succeeds', async () => {
    const policy = { degraded_when: 'any', down_when: 'all' } as const;
    vi.mocked(fetchRegionTree).mockResolvedValueOnce({ checks: [{ check_id: 'API', name: 'API', state: 'up', effective_policy: policy, regions: [{ region: 'eu-west', state: 'up', effective_policy: policy, zones: [] }] }], unavailable_regions: ['eu-west'] });
    vi.mocked(fetchAgents).mockResolvedValueOnce({ agents: [], checks_with_no_live_agent: [], checks_no_agent_can_run: [], checks_with_no_live_agent_total: 0, checks_no_agent_can_run_total: 0 });
    vi.mocked(fetchCluster).mockRejectedValueOnce(new Error('offline'));
    render(NightwatchOverview, { props: props({ checks: [check('API')], totalChecks: 1 }) });
    const panel = screen.getByRole('region', { name: 'Regions' });
    await waitFor(() => expect(panel).toHaveTextContent('Some regional details could not be refreshed: eu-west'));
    expect(panel).toHaveTextContent('Regional detail unavailable');
    expect(panel).not.toHaveTextContent('Region health refreshed every minute');
  });

  it('explains when regional health cannot be refreshed', async () => {
    vi.mocked(fetchAgents).mockRejectedValueOnce(new Error('offline'));
    vi.mocked(fetchCluster).mockRejectedValueOnce(new Error('offline'));
    vi.mocked(fetchRegionTree).mockRejectedValueOnce(new Error('offline'));
    render(NightwatchOverview, { props: props() });
    await waitFor(() => expect(screen.getByText(/Regional health could not be refreshed/)).toBeInTheDocument());
    expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument();
  });

  it('distinguishes failed uptime history from data gaps', async () => {
    vi.mocked(fetchUptimeStrips).mockRejectedValueOnce(new Error('offline'));
    render(NightwatchOverview, { props: props({ checks: [check('API')], totalChecks: 1 }) });
    await waitFor(() => expect(screen.getByText(/Uptime history could not be refreshed/)).toBeInTheDocument());
    expect(screen.getByRole('button', { name: 'Retry history' })).toBeInTheDocument();
  });

  it('clears a conflicting search and focuses monitors when reviewing affected monitors', async () => {
    const scrollIntoView = vi.fn();
    HTMLElement.prototype.scrollIntoView = scrollIntoView;
    render(NightwatchOverview, { props: props({ checks: [check('API', 'down')], totalChecks: 1 }) });
    await fireEvent.input(screen.getByRole('searchbox', { name: 'Filter monitors' }), { target: { value: 'unrelated' } });
    await fireEvent.click(screen.getByRole('button', { name: /Review affected monitors/ }));
    expect(screen.getByRole('searchbox', { name: 'Filter monitors' })).toHaveValue('');
    expect(screen.getByRole('button', { name: /^API, Down/ })).toBeInTheDocument();
    expect(screen.getByRole('region', { name: 'Monitor health' })).toHaveFocus();
    expect(scrollIntoView).toHaveBeenCalled();
  });

  it('does not hide attention items beyond the first five', () => {
    const checks = Array.from({ length: 7 }, (_, i) => check(`Monitor ${i}`, 'down'));
    render(NightwatchOverview, { props: props({ checks, totalChecks: checks.length }) });
    const attention = screen.getByRole('region', { name: 'Needs attention' });
    expect(attention.querySelectorAll('.attention-item')).toHaveLength(7);
  });

  it('filters and opens visible monitor rows', async () => {
    const onOpenCheck = vi.fn();
    render(NightwatchOverview, { props: props({ checks: [check('API'), check('Cache', 'down')], totalChecks: 2, onOpenCheck }) });
    await fireEvent.click(screen.getByRole('button', { name: 'Needs attention' }));
    expect(screen.queryByRole('button', { name: /^API,/ })).not.toBeInTheDocument();
    await fireEvent.click(screen.getByRole('button', { name: /^Cache, Down/ }));
    expect(onOpenCheck).toHaveBeenCalledWith('Cache');
  });
});
