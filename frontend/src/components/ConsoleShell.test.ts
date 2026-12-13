import { createRawSnippet } from 'svelte';
import { fireEvent, render, screen, waitFor } from '@testing-library/svelte';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { fetchCluster } from '../lib/admin/cluster';
import { AdminError } from '../lib/admin/client';
import type { ClusterResponse } from '../lib/admin/cluster';
import ConsoleShell from './ConsoleShell.svelte';

vi.mock('../lib/admin/cluster', () => ({ fetchCluster: vi.fn() }));

beforeEach(() => {
  vi.mocked(fetchCluster).mockReset().mockImplementation(() => new Promise(() => {}));
});
afterEach(() => vi.useRealTimers());

const cluster = (nodeId: string) => ({ self: { node_id: nodeId } }) as ClusterResponse;

const props = (incidentCount: number, incidentsUnacknowledged: number) => ({
  panels: [
    { id: 'checks', label: 'Checks', group: 'Monitor' },
    { id: 'incidents', label: 'Incidents', group: 'Monitor' },
  ],
  active: 'checks',
  title: 'Checks',
  incidentCount,
  incidentsUnacknowledged,
  wsStatus: 'open',
  nodeMode: 'coordinator',
  authenticated: true,
  overview: false,
  onSelect: vi.fn(),
  onHome: vi.fn(),
  onSignOut: vi.fn(),
  onExpired: vi.fn(),
  children: createRawSnippet(() => ({ render: () => '<p>Panel content</p>' })),
});

describe('ConsoleShell hardening', () => {
  it('loads a real node ID without substituting the mode or repeating it in the topbar', async () => {
    vi.mocked(fetchCluster).mockResolvedValue(cluster('regional-node'));
    const { container } = render(ConsoleShell, { props: props(0, 0) });
    await waitFor(() => expect(container.querySelector('.nav-footer .node-id')).toHaveTextContent('regional-node'));
    expect(container.querySelector('.topbar')).not.toHaveTextContent('regional-node');
    expect(container.querySelector('.drawer-identity')).toHaveTextContent('regional-node');
    expect(container.querySelector('.nav-footer .node-context')).toHaveTextContent('Coordinator');
  });

  it('shows loading, then an actionable network error, and recovers on one retry', async () => {
    vi.mocked(fetchCluster).mockRejectedValueOnce(new TypeError('Failed to fetch'));
    const { container } = render(ConsoleShell, { props: props(0, 0) });
    expect(container.querySelector('.nav-footer')).toHaveTextContent('Loading node identity…');
    const retry = await screen.findByRole('button', { name: 'Retry node lookup' });
    expect(container.querySelector('.nav-footer')).toHaveTextContent('Node identity unavailable.');
    expect(container.querySelector('.nav-footer .mono-text')).not.toBeInTheDocument();
    vi.mocked(fetchCluster).mockResolvedValueOnce(cluster('recovered-node'));
    await fireEvent.click(retry);
    await waitFor(() => expect(container.querySelector('.nav-footer')).toHaveTextContent('recovered-node'));
    expect(fetchCluster).toHaveBeenCalledTimes(2);
    expect(screen.queryByRole('button', { name: 'Retry node lookup' })).not.toBeInTheDocument();
  });

  it.each(['', '   ', undefined, 42])('rejects an unusable node ID: %s', async (nodeId) => {
    vi.mocked(fetchCluster).mockResolvedValue(cluster(nodeId as string));
    render(ConsoleShell, { props: props(0, 0) });
    expect(await screen.findByRole('button', { name: 'Retry node lookup' })).toBeInTheDocument();
  });

  it('distinguishes denied access from expired sessions without automatically discarding the panel', async () => {
    vi.mocked(fetchCluster).mockRejectedValueOnce(new AdminError('Forbidden', 403));
    const state = props(0, 0);
    const { container } = render(ConsoleShell, { props: state });
    const retry = await screen.findByRole('button', { name: 'Retry node lookup' });
    expect(container.querySelector('.nav-footer')).toHaveTextContent('Node identity access denied.');
    vi.mocked(fetchCluster).mockRejectedValueOnce(new AdminError('Unauthorized', 401));
    await fireEvent.click(retry);
    const signIn = await screen.findByRole('button', { name: 'Sign in again' });
    expect(state.onExpired).not.toHaveBeenCalled();
    await fireEvent.click(signIn);
    expect(state.onExpired).toHaveBeenCalledOnce();
    expect(state.onSignOut).not.toHaveBeenCalled();
  });

  it('bounds a stalled lookup and ignores a late response after aborting it', async () => {
    vi.useFakeTimers();
    let finish: (value: ClusterResponse) => void = () => {};
    vi.mocked(fetchCluster).mockImplementationOnce(() => new Promise((resolve) => { finish = resolve; }));
    const { container } = render(ConsoleShell, { props: props(0, 0) });
    const signal = vi.mocked(fetchCluster).mock.calls[0][0]!;
    await vi.advanceTimersByTimeAsync(10_000);
    expect(signal.aborted).toBe(true);
    expect(container.querySelector('.nav-footer')).toHaveTextContent('Node identity timed out.');
    expect(screen.getByRole('button', { name: 'Retry node lookup' })).toBeInTheDocument();
    finish(cluster('too-late'));
    await vi.advanceTimersByTimeAsync(0);
    expect(container).not.toHaveTextContent('too-late');
    expect(container.querySelector('.nav-footer')).toHaveTextContent('Node identity timed out.');
  });

  it('aborts an unmounted lookup', () => {
    const { unmount } = render(ConsoleShell, { props: props(0, 0) });
    const signal = vi.mocked(fetchCluster).mock.calls[0][0]!;
    unmount();
    expect(signal.aborted).toBe(true);
  });

  it('clears identity at sign-out and ignores a response from the previous session', async () => {
    let finish: (value: ClusterResponse) => void = () => {};
    vi.mocked(fetchCluster).mockImplementationOnce(() => new Promise((resolve) => { finish = resolve; }));
    const state = props(0, 0);
    const { container, rerender } = render(ConsoleShell, { props: state });
    const signal = vi.mocked(fetchCluster).mock.calls[0][0]!;
    await rerender({ ...state, authenticated: false });
    expect(signal.aborted).toBe(true);
    finish(cluster('stale-node'));
    await rerender({ ...state, authenticated: true, nodeMode: 'global' });
    expect(container).not.toHaveTextContent('stale-node');
    expect(container.querySelector('.nav-footer')).toHaveTextContent('Loading node identity…');
    expect(container.querySelector('.nav-footer .node-context')).toHaveTextContent('Global');
  });

  it('moves focus to the main landmark without changing the hash route', async () => {
    const { container } = render(ConsoleShell, { props: props(0, 0) });
    const main = screen.getByRole('main');
    main.scrollIntoView = vi.fn();
    const originalHash = location.hash;
    const skip = screen.getByRole('link', { name: 'Skip to main content' });
    expect(container.querySelector('a')).toBe(skip);
    await fireEvent.click(skip);
    expect(main).toHaveFocus();
    expect(main.scrollIntoView).toHaveBeenCalledOnce();
    expect(location.hash).toBe(originalHash);
  });
});

describe('ConsoleShell incident copy', () => {
  it('does not imply an outstanding incident when there are none', () => {
    render(ConsoleShell, { props: props(0, 0) });
    expect(screen.getByRole('button', { name: 'Incidents' })).toBeInTheDocument();
    expect(screen.queryByText(/unacknowledged|All acknowledged|0 open/)).not.toBeInTheDocument();
  });

  it.each([[1, 1], [3, 1], [12, 12]])('names both the %i open and %i unacknowledged counts', (open, unacknowledged) => {
    const { container } = render(ConsoleShell, { props: props(open, unacknowledged) });
    expect(screen.getByRole('button', { name: `Incidents At least ${open} open At least ${unacknowledged} unacknowledged` })).toBeInTheDocument();
    // Both desktop and dialog markup carry visible text, not colour-only state.
    expect(container.querySelectorAll('.incident-summary')).toHaveLength(2);
    for (const summary of container.querySelectorAll('.incident-summary')) {
      expect(summary).toHaveTextContent(`At least ${unacknowledged} unacknowledged`);
      expect(summary).toHaveClass('bad');
      expect(summary).not.toHaveAttribute('aria-hidden');
    }
  });

  it('keeps acknowledged incidents visibly open and keeps navigation working', async () => {
    const state = props(3, 0);
    const { container } = render(ConsoleShell, { props: state });
    const button = screen.getByRole('button', { name: 'Incidents At least 3 open' });
    expect(container.querySelector('.count-badge')).toHaveClass('quiet');
    expect(container.querySelector('.incident-summary')).not.toBeInTheDocument();
    expect(container).not.toHaveTextContent('All acknowledged');
    await fireEvent.click(button);
    expect(state.onSelect).toHaveBeenCalledWith('incidents');
  });

  it('updates the copy when acknowledgement arrives without changing the open total', async () => {
    const state = props(1, 1);
    const { rerender } = render(ConsoleShell, { props: state });
    await rerender({ ...state, incidentsUnacknowledged: 0 });
    expect(screen.getByRole('button', { name: 'Incidents At least 1 open' })).toBeInTheDocument();
    expect(screen.queryByText(/unacknowledged|All acknowledged/)).not.toBeInTheDocument();
  });
});
