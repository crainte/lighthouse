import { fireEvent, render, screen, waitFor } from '@testing-library/svelte';
import { describe, expect, it, vi } from 'vitest';
import RegionTreeAdmin from './RegionTreeAdmin.svelte';
import type { RegionTreeResponse } from '../lib/admin';

const mocks = vi.hoisted(() => ({
  fetchRegionTree: vi.fn(),
  listRollupPolicies: vi.fn(),
  upsertRollupPolicy: vi.fn(),
}));

vi.mock('../lib/admin', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../lib/admin')>()),
  fetchRegionTree: mocks.fetchRegionTree,
  listRollupPolicies: mocks.listRollupPolicies,
  upsertRollupPolicy: mocks.upsertRollupPolicy,
}));

const policy = { degraded_when: 'any', down_when: 'majority' } as const;
const tree: RegionTreeResponse = {
  checks: [
    {
      check_id: 'api',
      name: 'API',
      state: 'up',
      effective_policy: policy,
      regions: [
        {
          region: 'us',
          state: 'up',
          effective_policy: policy,
          zones: [
            {
              zone: 'us-east-1a',
              state: 'up',
              effective_policy: policy,
              agents: [
                { id: 'agent-us-1', state: 'up', staleness_ms: 5000 },
                { id: 'agent-with-a-very-long-name', state: 'down', staleness_ms: 9000 },
              ],
            },
          ],
        },
      ],
    },
  ],
};

async function setup(nodeMode: 'coordinator' | 'global' = 'coordinator') {
  mocks.fetchRegionTree.mockResolvedValue(tree);
  mocks.listRollupPolicies.mockResolvedValue([]);
  mocks.upsertRollupPolicy.mockImplementation(async (value) => value);
  const view = render(RegionTreeAdmin, { props: { onexpired: vi.fn(), nodeMode } });
  await screen.findByRole('region', { name: 'Global' });
  return view;
}

describe('RegionTreeAdmin location tree', () => {
  it('groups policy locations and includes region context for zones, without agent rows', async () => {
    await setup();
    expect(screen.getByRole('region', { name: 'Regions' })).toHaveTextContent('us');
    expect(screen.getByRole('region', { name: 'Zones' })).toHaveTextContent('us / us-east-1a');
    expect(screen.queryByText('agent-us-1')).not.toBeInTheDocument();
    expect(screen.queryByRole('tree')).not.toBeInTheDocument();
  });

  it('opens a policy inline and can filter to overrides', async () => {
    await setup();
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    expect(screen.getByText(/No saved override for Global; its built-in global default/)).toBeInTheDocument();
    expect(screen.getAllByText(/Built-in default: down when/)).toHaveLength(4);
    await fireEvent.click(screen.getByRole('checkbox', { name: 'Show overrides only' }));
    expect(screen.getByText(/No saved location overrides/)).toBeInTheDocument();
  });

  it('keeps a draft open when filtering is cancelled', async () => {
    await setup();
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(false);
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    await fireEvent.change(screen.getByLabelText('Down when'), { target: { value: 'all' } });
    const filter = screen.getByRole('checkbox', { name: 'Show overrides only' });
    await fireEvent.click(filter);
    expect(filter).not.toBeChecked();
    expect(screen.getByLabelText('Down when')).toHaveValue('all');
    confirm.mockRestore();
  });

  it('keeps overrides for locations without live checks visible when filtered', async () => {
    mocks.listRollupPolicies.mockResolvedValueOnce([{ node_id: 'zone:old-region/old-zone', node_type: 'zone', policy }]);
    await setup();
    await fireEvent.click(screen.getByRole('checkbox', { name: 'Show overrides only' }));
    expect(screen.getByRole('region', { name: 'Zones' })).toHaveTextContent('old-region / old-zone');
    expect(screen.getByText('no live checks')).toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Regions' })).not.toBeInTheDocument();
  });

  it('reports a failed refresh while retaining the last tree', async () => {
    await setup();
    mocks.fetchRegionTree.mockRejectedValueOnce(new Error('Offline'));
    await fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Offline');
    expect(screen.getByRole('region', { name: 'Global' })).toBeInTheDocument();
  });

  it('keeps impact unavailable during a retry and rejects overlapping refreshes', async () => {
    const complete = structuredClone(tree);
    complete.checks[0].effective_policy_source = 'built_in_default';
    complete.checks[0].children_complete = true;
    mocks.fetchRegionTree.mockResolvedValueOnce(complete);
    await setup();
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    expect(screen.getByRole('region', { name: 'Check impact preview' })).toHaveTextContent('0 projected location-state changes among 1 evaluated checks');

    mocks.fetchRegionTree.mockRejectedValueOnce(new Error('Offline'));
    await fireEvent.click(screen.getByRole('button', { name: 'Refresh snapshot' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Offline');
    expect(screen.getByRole('region', { name: 'Check impact preview' })).toHaveTextContent('No checks can be evaluated');

    let resolveTree!: (value: RegionTreeResponse) => void;
    mocks.fetchRegionTree.mockImplementationOnce(() => new Promise<RegionTreeResponse>((resolve) => { resolveTree = resolve; }));
    const before = mocks.fetchRegionTree.mock.calls.length;
    const retry = screen.getByRole('button', { name: 'Retry refresh' });
    // Dispatch both clicks before Svelte can render the loading state.
    retry.click();
    retry.click();
    expect(mocks.fetchRegionTree).toHaveBeenCalledTimes(before + 1);
    await waitFor(() => expect(screen.getByText('Loading region tree…')).toBeInTheDocument());
    expect(screen.queryByRole('region', { name: 'Check impact preview' })).not.toBeInTheDocument();
    resolveTree(complete);
    await waitFor(() => expect(screen.getByRole('region', { name: 'Check impact preview' })).toHaveTextContent('0 projected location-state changes among 1 evaluated checks'));
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('distinguishes a successful save from a failed health refresh', async () => {
    await setup();
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    await fireEvent.change(screen.getByLabelText('Down when'), { target: { value: 'all' } });
    mocks.fetchRegionTree.mockRejectedValueOnce(new Error('Offline'));
    await fireEvent.click(screen.getByRole('button', { name: 'Create override' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Override saved, but current health could not be refreshed');
    expect(screen.getByText('Override created for Global.')).toBeInTheDocument();
  });

  it('keeps an unsaved draft when the operator declines to discard it', async () => {
    await setup();
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(false);
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    await fireEvent.change(screen.getByLabelText('Down when'), { target: { value: 'all' } });
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    expect(confirm).toHaveBeenCalled();
    expect(screen.getByLabelText('Down when')).toHaveValue('all');
    confirm.mockRestore();
  });

  it('explains unknown as missing observations, not an outage', async () => {
    const withUnknown = structuredClone(tree);
    withUnknown.checks[0].regions[0].zones[0].state = 'unknown';
    mocks.fetchRegionTree.mockResolvedValueOnce(withUnknown);
    mocks.listRollupPolicies.mockResolvedValue([]);
    render(RegionTreeAdmin, { props: { onexpired: vi.fn() } });
    await screen.findByRole('region', { name: 'Global' });
    expect(screen.getByText(/Unknown means no known observation/)).toBeInTheDocument();
    const unknown = screen.getByText('1 unknown');
    expect(unknown).toHaveAttribute('title', expect.stringMatching(/may be unplaced here/));
  });

  it('previews 50 observations only when policy source and child details are known', async () => {
    const zonePolicy = { degraded_when: 'all', down_when: 'all' } as const;
    const makeCheck = (name: string, source: 'built_in_default' | 'check_override' | undefined, complete: boolean) => ({
      check_id: name, name, state: 'up' as const, effective_policy: policy,
      regions: [{ region: 'us', state: 'up' as const, effective_policy: policy, zones: [{
        zone: 'us-east-1a', state: 'up' as const, effective_policy: zonePolicy,
        effective_policy_source: source, children_complete: complete,
        agents: Array.from({ length: 50 }, (_, i) => ({ id: `a-${i}`, state: (i < 10 ? 'down' : 'up') as 'down' | 'up', staleness_ms: 0 })),
      }] }],
    });
    mocks.fetchRegionTree.mockResolvedValueOnce({ checks: [makeCheck('Location check', 'built_in_default', true), makeCheck('Own policy', 'check_override', true), makeCheck('Old server', undefined, true), makeCheck('Incomplete', 'built_in_default', false)] });
    await setup();
    await fireEvent.click(screen.getByRole('button', { name: /us \/ us-east-1a.*Edit policy/ }));
    expect(screen.getByText(/2 use the location policy · 1 use a check-specific policy · 2 cannot be evaluated/)).toBeInTheDocument();
    await fireEvent.change(screen.getByLabelText('Degraded when'), { target: { value: 'any' } });
    expect(screen.getByRole('region', { name: 'Check impact preview' }).querySelector('.impact-summary')).toHaveTextContent('1 projected location-state change among 1 evaluated checks');
    expect(screen.getByRole('heading', { name: 'Check states at us / us-east-1a' })).toBeInTheDocument();
    expect(screen.getByText(/state at this location only, not its overall state or alert/)).toBeInTheDocument();
    expect(screen.getAllByText(/40 up · 0 degraded · 10 down · 0 unknown/)).toHaveLength(3);
    expect(screen.getByText('Uses check-specific policy')).toBeInTheDocument();
    expect(screen.getAllByText('Impact unavailable')).toHaveLength(2);
    await fireEvent.input(screen.getByLabelText('Search check impact'), { target: { value: 'Own policy' } });
    expect(screen.queryByText('Location check')).not.toBeInTheDocument();
    expect(screen.getByText('Own policy')).toBeInTheDocument();
  });

  it('does not predict global aggregation or root fallback with no known children', async () => {
    const global = { ...tree.checks[0], effective_policy_source: 'global_aggregate' as const, children_complete: false };
    const fallback = { ...tree.checks[0], check_id: 'fallback', name: 'Fallback', effective_policy_source: 'built_in_default' as const, children_complete: true, regions: [] };
    mocks.fetchRegionTree.mockResolvedValueOnce({ checks: [global, fallback] });
    await setup('global');
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    expect(screen.getByText(/No checks can be evaluated/)).toBeInTheDocument();
    expect(screen.getAllByText('Impact unavailable')).toHaveLength(2);
    expect(screen.getByText(/global node's fixed aggregate of regional reports/)).toHaveTextContent("does not change the global node's aggregation rule");
    for (const state of ['up', 'degraded', 'down']) {
      await fireEvent.input(screen.getByLabelText(`Example ${state} region count`), { target: { value: '0' } });
    }
    expect(screen.getByText('Check default status')).toBeInTheDocument();
    expect(screen.getByText(/each coordinator uses the check's configured default status/)).toBeInTheDocument();
  });

  it.each([
    ['an empty response', { checks: [] }],
    ['an older response without provenance', tree],
  ])('explains global policy scope with %s', async (_label, response) => {
    mocks.fetchRegionTree.mockResolvedValueOnce(response);
    await setup('global');
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    expect(screen.getByText(/global node's fixed aggregate of regional reports/)).toHaveTextContent("applies to each regional coordinator's own check root");
  });

  it('does not show the global-node explanation in coordinator mode', async () => {
    await setup();
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    expect(screen.queryByText(/global node's fixed aggregate of regional reports/)).not.toBeInTheDocument();
  });

  it('distinguishes a coordinator root fallback from an unknown zone example', async () => {
    await setup();
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    for (const state of ['up', 'degraded', 'down']) {
      await fireEvent.input(screen.getByLabelText(`Example ${state} region count`), { target: { value: '0' } });
    }
    expect(screen.getByText('Check default status')).toBeInTheDocument();
    expect(screen.getByText(/each coordinator's check root uses that check's configured default status/)).toBeInTheDocument();
    await fireEvent.click(screen.getByRole('button', { name: /us \/ us-east-1a.*Edit policy/ }));
    for (const state of ['up', 'degraded', 'down']) {
      await fireEvent.input(screen.getByLabelText(`Example ${state} agent count`), { target: { value: '0' } });
    }
    expect(screen.getByText('Example result').nextElementSibling).toHaveTextContent('unknown');
    expect(screen.getByText(/With no known observations, this location is unknown/)).toBeInTheDocument();
  });

  it('explains quorum capping against the known example observations', async () => {
    await setup();
    await fireEvent.click(screen.getByRole('button', { name: /us \/ us-east-1a.*Edit policy/ }));
    await fireEvent.change(screen.getByLabelText('Down when'), { target: { value: 'quorum' } });
    await fireEvent.input(screen.getByLabelText('Down quorum'), { target: { value: '100' } });
    expect(screen.getByText(/A quorum is capped at the number of known observations/)).toBeInTheDocument();
    await fireEvent.input(screen.getByLabelText('Example up agent count'), { target: { value: '0' } });
    await fireEvent.input(screen.getByLabelText('Example degraded agent count'), { target: { value: '0' } });
    await fireEvent.input(screen.getByLabelText('Example down agent count'), { target: { value: '50' } });
    expect(screen.getByText('Example result').nextElementSibling).toHaveTextContent('down');
  });

  it('timestamps the received snapshot and retains its time when refresh fails', async () => {
    const { container } = await setup();
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    const time = container.querySelector('time');
    expect(time).toHaveAttribute('datetime');
    const received = time!.getAttribute('datetime');
    expect(screen.getByText(/observations may be older/)).toBeInTheDocument();
    mocks.fetchRegionTree.mockRejectedValueOnce(new Error('Offline'));
    await fireEvent.click(screen.getByRole('button', { name: 'Refresh snapshot' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Offline');
    expect(container.querySelector('time')).toHaveAttribute('datetime', received);
  });

  it('protects a dirty draft when refreshing the nearby snapshot', async () => {
    await setup();
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    await fireEvent.change(screen.getByLabelText('Down when'), { target: { value: 'all' } });
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(false);
    const calls = mocks.fetchRegionTree.mock.calls.length;
    await fireEvent.click(screen.getByRole('button', { name: 'Refresh snapshot' }));
    expect(confirm).toHaveBeenCalledWith('Discard unsaved policy changes and refresh?');
    expect(mocks.fetchRegionTree).toHaveBeenCalledTimes(calls);
    expect(screen.getByLabelText('Down when')).toHaveValue('all');
    confirm.mockRestore();
  });

  it('requires a change from the default and confirms creation', async () => {
    await setup();
    await fireEvent.click(screen.getAllByRole('button', { name: /Edit policy/ })[0]);
    const create = screen.getByRole('button', { name: 'Create override' });
    expect(create).toBeDisabled();
    expect(screen.getByText(/Change a threshold to create an override/)).toBeInTheDocument();
    await fireEvent.change(screen.getByLabelText('Down when'), { target: { value: 'all' } });
    expect(create).toBeEnabled();
    await fireEvent.click(create);
    await waitFor(() => expect(mocks.upsertRollupPolicy).toHaveBeenCalledWith({
      node_id: 'global', node_type: 'global', policy: { degraded_when: 'any', down_when: 'all' },
    }));
    expect(screen.getByText('Override created for Global.')).toBeInTheDocument();
  });

});
