<script lang="ts">
  import type {
    RegionTreeResponse,
    RegionTreeState,
    NodeMode,
    RollupNodeType,
    RollupPolicy,
    StoredRollupPolicy,
    Threshold,
  } from '../lib/admin';
  import {
    AdminError,
    deleteRollupPolicy,
    fetchRegionTree,
    listRollupPolicies,
    upsertRollupPolicy,
  } from '../lib/admin';
  import {
    CHILD_NOUN,
    NODE_DEFAULTS,
    policyLabel,
    policyProblem,
    rollup,
    satisfied,
    samePolicy,
    thresholdPhrase,
  } from '../lib/rollup';
  import NumberField from './NumberField.svelte';

  let { onexpired, nodeMode = 'coordinator' }: { onexpired: () => void; nodeMode?: NodeMode } = $props();

  type ThresholdKind = 'any' | 'majority' | 'all' | 'quorum';
  type ThresholdDraft = { kind: ThresholdKind; quorum: number };
  type PolicyDraft = { degraded_when: ThresholdDraft; down_when: ThresholdDraft };

  const THRESHOLDS: ThresholdKind[] = ['any', 'majority', 'all', 'quorum'];
  const DEFAULTS = NODE_DEFAULTS;
  const CHILD = CHILD_NOUN;

  /** This node's state under one specific check, plus the child states that produced it. */
  type NodeCheck = {
    check_id: string;
    /** Mutable display name, for labels — never the identity. */
    name: string;
    state: RegionTreeState;
    children: RegionTreeState[];
    /** `null` when the owning region did not answer the global node. */
    effective: RollupPolicy | null;
    source: 'check_override' | 'location_override' | 'built_in_default' | 'global_aggregate' | null;
    complete: boolean;
  };
  type AgentRow = { id: string; staleness_ms: number; perCheck: RegionTreeState[] };
  type PolicyNode = {
    node_id: string;
    node_type: RollupNodeType;
    label: string;
    perCheck: NodeCheck[];
    agents: AgentRow[];
    children: PolicyNode[];
    /** An override survives for a location no live check reaches. Keep it
     * visible, or an operator could not delete policy after moving the fleet. */
    stale: boolean;
  };

  let tree = $state<RegionTreeResponse | null>(null);
  let policies = $state<StoredRollupPolicy[]>([]);
  let selectedId = $state<string | null>(null);
  let previewQuery = $state('');
  let previewPage = $state(0);
  const PREVIEW_PAGE_SIZE = 25;
  const SIM_STATES: RegionTreeState[] = ['up', 'degraded', 'down', 'unknown'];
  // Unknown is an absence of observations, not a DOWN verdict. The backend
  // may also return unknown for checks with no placement at this location.
  const UNKNOWN_HINT = 'No known observation for this check at this location. It may be unplaced here, not yet reporting, or temporarily unavailable—not necessarily down.';
  const TIER_ORDER: RollupNodeType[] = ['zone', 'region', 'global'];
  let simCounts = $state<Record<RegionTreeState, number | undefined>>({ up: 3, degraded: 1, down: 1, unknown: 0 });
  let draft = $state<PolicyDraft>(toDraft(DEFAULTS.global));
  let overridesOnly = $state(false);
  let loading = $state(true);
  let saving = $state(false);
  let expired = $state(false);
  let error = $state<string | null>(null);
  let refreshError = $state<string | null>(null);
  let snapshotReceivedAt = $state<Date | null>(null);
  let note = $state<string | null>(null);

  // ---------------------------------------------------------------------------
  // Building one canonical tree.
  //
  // The region/zone skeleton comes from agent credentials, not from beliefs, so
  // it is the same for every check. Policy is likewise stored per node, not per
  // check. Rendering the skeleton once and hanging per-check STATE off each node
  // matches how the data is actually shaped; the old check-rooted tree repeated
  // the entire topology per check, implying a granularity that does not exist.
  // ---------------------------------------------------------------------------

  function blank(
    node_id: string,
    node_type: RollupNodeType,
    label: string,
  ): PolicyNode {
    return { node_id, node_type, label, perCheck: [], agents: [], children: [], stale: false };
  }

  // Metadata is optional for older regional coordinators relayed by a global node.
  function metadata(node: object): { effective_policy_source?: NodeCheck['source']; children_complete?: boolean } {
    return node;
  }

  function buildTree(source: RegionTreeResponse, stored: StoredRollupPolicy[]): PolicyNode {
    const root = blank('global', 'global', 'Global');
    const regions = new Map<string, PolicyNode>();

    for (const check of source.checks) {
      root.perCheck.push({
        check_id: check.check_id,
        name: check.name ?? check.check_id,
        state: check.state,
        children: check.regions.map((r) => r.state),
        effective: check.effective_policy,
        source: metadata(check).effective_policy_source ?? null,
        complete: metadata(check).children_complete === true && !source.unavailable_regions?.length,
      });

      for (const region of check.regions) {
        let rn = regions.get(region.region);
        if (!rn) {
          rn = blank(`region:${region.region}`, 'region', region.region);
          regions.set(region.region, rn);
        }
        rn.perCheck.push({
          check_id: check.check_id,
          name: check.name ?? check.check_id,
          state: region.state,
          children: region.zones.map((z) => z.state),
          effective: region.effective_policy,
          source: metadata(region).effective_policy_source ?? null,
          complete: metadata(region).children_complete === true,
        });

        for (const zone of region.zones) {
          const zoneId = `zone:${region.region}/${zone.zone}`;
          let zn = rn.children.find((z) => z.node_id === zoneId);
          if (!zn) {
            zn = blank(zoneId, 'zone', zone.zone);
            rn.children.push(zn);
          }
          zn.perCheck.push({
            check_id: check.check_id,
            name: check.name ?? check.check_id,
            state: zone.state,
            children: zone.agents.map((a) => a.state),
            effective: zone.effective_policy,
            source: metadata(zone).effective_policy_source ?? null,
            complete: metadata(zone).children_complete === true,
          });

          for (const agent of zone.agents) {
            let row = zn.agents.find((a) => a.id === agent.id);
            if (!row) {
              row = { id: agent.id, staleness_ms: agent.staleness_ms, perCheck: [] };
              zn.agents.push(row);
            }
            // The freshest contact is the honest "last heard from this agent".
            row.staleness_ms = Math.min(row.staleness_ms, agent.staleness_ms);
            row.perCheck.push(agent.state);
          }
        }
      }
    }

    // Overrides pointing at locations no live check reaches still need to be
    // inspectable and deletable, so graft them on as stale nodes.
    for (const policy of stored) {
      if (policy.node_type === 'region') {
        const name = policy.node_id.slice('region:'.length);
        if (!regions.has(name)) {
          const node = blank(policy.node_id, 'region', name);
          node.stale = true;
          regions.set(name, node);
        }
      } else if (policy.node_type === 'zone') {
        const [regionName, zoneName] = policy.node_id.slice('zone:'.length).split('/');
        let rn = regions.get(regionName);
        if (!rn) {
          rn = blank(`region:${regionName}`, 'region', regionName);
          rn.stale = true;
          regions.set(regionName, rn);
        }
        if (!rn.children.some((z) => z.node_id === policy.node_id)) {
          const node = blank(policy.node_id, 'zone', zoneName);
          node.stale = true;
          rn.children.push(node);
        }
      }
    }

    root.children = [...regions.values()].sort((a, b) => a.label.localeCompare(b.label));
    for (const region of root.children) {
      region.children.sort((a, b) => a.label.localeCompare(b.label));
      for (const zone of region.children) zone.agents.sort((a, b) => a.id.localeCompare(b.id));
    }
    return root;
  }

  let root = $derived(tree ? buildTree(tree, policies) : null);
  let selected = $derived.by(() => {
    if (!root) return null;
    return [root, ...root.children, ...root.children.flatMap((region) => region.children)].find((node) => node.node_id === selectedId) ?? null;
  });

  function locationLabel(node: PolicyNode): string {
    return node.node_type === 'zone' ? node.node_id.slice('zone:'.length).replace('/', ' / ') : node.label;
  }

  function setOverridesOnly(value: boolean) {
    if (saving) return;
    if (value && selected && !storedFor && dirty && !window.confirm('Discard unsaved policy changes?')) return;
    if (value && selected && !storedFor) selectedId = null;
    overridesOnly = value;
  }
  let storedFor = $derived.by(() => {
    const node = selected;
    return node ? (policies.find((p) => p.node_id === node.node_id) ?? null) : null;
  });

  /** A node's own policy: its stored override, else the built-in default. */
  function nodePolicy(node: PolicyNode): RollupPolicy {
    return policies.find((p) => p.node_id === node.node_id)?.policy ?? DEFAULTS[node.node_type];
  }

  // ---------------------------------------------------------------------------
  // Draft plumbing
  // ---------------------------------------------------------------------------

  function thresholdDraft(value: Threshold): ThresholdDraft {
    return typeof value === 'string' ? { kind: value, quorum: 2 } : { kind: 'quorum', quorum: value.quorum };
  }

  function toDraft(policy: RollupPolicy): PolicyDraft {
    return {
      degraded_when: thresholdDraft(policy.degraded_when),
      down_when: thresholdDraft(policy.down_when),
    };
  }

  function thresholdValue(value: ThresholdDraft): Threshold {
    return value.kind === 'quorum' ? { quorum: value.quorum } : value.kind;
  }

  let draftPolicy = $derived<RollupPolicy>({
    degraded_when: thresholdValue(draft.degraded_when),
    down_when: thresholdValue(draft.down_when),
  });
  let problem = $derived(policyProblem(draftPolicy));
  let dirty = $derived.by(() => {
    const node = selected;
    if (!node) return false;
    return !samePolicy(draftPolicy, storedFor?.policy ?? DEFAULTS[node.node_type]);
  });

  function select(node: PolicyNode) {
    if (saving || (dirty && !window.confirm('Discard unsaved policy changes?'))) return;
    if (selectedId === node.node_id) {
      selectedId = null;
      return;
    }
    selectedId = node.node_id;
    simCounts = { up: 3, degraded: 1, down: 1, unknown: 0 };
    previewQuery = '';
    previewPage = 0;
    draft = toDraft(nodePolicy(node));
    error = null;
    note = null;
  }

  // ---------------------------------------------------------------------------
  // Prose. Thresholds render terse in the tree and are spelled out only here.
  // ---------------------------------------------------------------------------


  // Only calculate an impact where provenance and a complete, non-empty known
  // observation set are explicit. Global aggregates and old servers cannot be
  // projected safely; all-unknown roots may use a check-specific fallback.
  const impact = $derived.by(() => (selected?.perCheck ?? []).map((check) => {
    const observations: Record<RegionTreeState, number> = { up: 0, degraded: 0, down: 0, unknown: 0 };
    for (const state of check.children) observations[state]++;
    const known = observations.up + observations.degraded + observations.down;
    const ownPolicy = check.source === 'check_override';
    const locationPolicy = check.source === 'location_override' || check.source === 'built_in_default';
    const policyMatches = !!selected && !!check.effective && samePolicy(check.effective, nodePolicy(selected));
    const eligible = !loading && !refreshError && !saving && !problem && locationPolicy && policyMatches && check.complete && known > 0;
    const next = eligible ? rollup(draftPolicy, check.children) : null;
    return { ...check, observations, known, ownPolicy, locationPolicy, next, changed: next !== null && next !== check.state };
  }));
  const impactChanged = $derived(impact.filter((item) => item.changed).length);
  const impactUsesLocation = $derived(impact.filter((item) => !loading && !refreshError && !saving && item.locationPolicy).length);
  const impactOwn = $derived(impact.filter((item) => !loading && !refreshError && !saving && item.ownPolicy).length);
  const impactUnavailable = $derived(impact.filter((item) => loading || refreshError || saving || (!item.ownPolicy && item.next === null)).length);
  const impactMatches = $derived(impact.filter((item) => `${item.name} ${item.check_id}`.toLowerCase().includes(previewQuery.trim().toLowerCase())).sort((a, b) => Number(b.changed) - Number(a.changed) || a.name.localeCompare(b.name)));
  const impactPages = $derived(Math.max(1, Math.ceil(impactMatches.length / PREVIEW_PAGE_SIZE)));
  const impactPage = $derived(Math.min(previewPage, impactPages - 1));
  const impactRows = $derived(impactMatches.slice(impactPage * PREVIEW_PAGE_SIZE, (impactPage + 1) * PREVIEW_PAGE_SIZE));
  const showsGlobalAggregate = $derived(selected?.node_type === 'global' && nodeMode === 'global');

  const tierNodes = $derived.by(() => {
    const out: Record<RollupNodeType, PolicyNode[]> = { global: [], region: [], zone: [] };
    const walk = (node: PolicyNode) => { out[node.node_type].push(node); node.children.forEach(walk); };
    if (root) walk(root);
    return out;
  });
  const agentCount = $derived.by(() => {
    const ids = new Set<string>();
    const walk = (node: PolicyNode) => { node.agents.forEach((a) => ids.add(a.id)); node.children.forEach(walk); };
    if (root) walk(root);
    return ids.size;
  });
  const detailMissing = $derived(tierNodes.region.length > 0 && tierNodes.zone.length === 0);
  function rollupCounts(policy: RollupPolicy, counts: Record<RegionTreeState, number>): RegionTreeState {
    const known = counts.up + counts.degraded + counts.down;
    if (!known) return 'unknown';
    if (satisfied(policy.down_when, counts.down, known)) return 'down';
    return satisfied(policy.degraded_when, counts.down + counts.degraded, known) ? 'degraded' : 'up';
  }

  const simValid = $derived(SIM_STATES.every((state) => Number.isInteger(simCounts[state]) && simCounts[state]! >= 0 && simCounts[state]! <= 1000000));
  const simResult = $derived(simValid ? rollupCounts(draftPolicy, simCounts as Record<RegionTreeState, number>) : null);
  const simKnown = $derived(simValid ? simCounts.up! + simCounts.degraded! + simCounts.down! : null);

  function tierTitle(tier: RollupNodeType): string {
    return tier === 'global' ? (root?.perCheck.some((check) => check.source === 'global_aggregate') ? 'Coordinator check root' : 'Global check state') : tier === 'region' ? 'Region state' : 'Zone state';
  }

  function counts(states: RegionTreeState[]) {
    const c: Record<RegionTreeState, number> = { up: 0, degraded: 0, down: 0, unknown: 0 };
    for (const s of states) c[s]++;
    return (['down', 'degraded', 'up', 'unknown'] as RegionTreeState[])
      .filter((s) => c[s] > 0)
      .map((s) => ({ state: s, n: c[s] }));
  }

  function tone(state: RegionTreeState): string {
    return state === 'up' ? 'green' : state === 'degraded' ? 'amber' : state === 'down' ? 'red' : 'grey';
  }

  // ---------------------------------------------------------------------------
  // I/O
  // ---------------------------------------------------------------------------

  function fail(e: unknown): string {
    if (e instanceof AdminError && e.unauthorized) {
      expired = true;
      onexpired();
    }
    return e instanceof Error ? e.message : String(e);
  }

  let refreshInFlight = false;
  async function refresh() {
    if (refreshInFlight || saving || (tree && dirty && !window.confirm('Discard unsaved policy changes and refresh?'))) return;
    if (tree && dirty) selectedId = null;
    refreshInFlight = true;
    loading = true;
    try {
      const [nextTree, nextPolicies] = await Promise.all([fetchRegionTree(), listRollupPolicies()]);
      tree = nextTree;
      policies = nextPolicies;
      snapshotReceivedAt = new Date();
      refreshError = null;
    } catch (e) {
      refreshError = fail(e);
    } finally {
      loading = false;
      refreshInFlight = false;
    }
  }

  async function save() {
    if (!selected || loading || saving || !dirty || samePolicy(draftPolicy, DEFAULTS[selected.node_type])) return;
    if (problem) {
      error = problem;
      return;
    }
    const wasCreated = !storedFor;
    const name = locationLabel(selected);
    saving = true;
    error = null;
    note = null;
    try {
      const saved = await upsertRollupPolicy({
        node_id: selected.node_id,
        node_type: selected.node_type,
        policy: draftPolicy,
      });
      policies = [...policies.filter((p) => p.node_id !== saved.node_id), saved];
      note = wasCreated ? `Override created for ${name}.` : `Override saved for ${name}.`;
      try {
        tree = await fetchRegionTree();
        snapshotReceivedAt = new Date();
        refreshError = null;
      } catch (e) {
        refreshError = `Override saved, but current health could not be refreshed: ${fail(e)}`;
      }
    } catch (e) {
      error = fail(e);
    } finally {
      saving = false;
    }
  }

  async function remove() {
    if (!selected || !storedFor || loading || saving) return;
    const node = selected;
    if (!window.confirm(`Delete the override for ${node.label}? This restores its built-in default.`)) return;
    saving = true;
    error = null;
    note = null;
    try {
      await deleteRollupPolicy(node.node_id, node.node_type);
      policies = policies.filter((p) => p.node_id !== node.node_id);
      overridesOnly = false;
      draft = toDraft(DEFAULTS[node.node_type]);
      note = 'Override deleted; this node is back on the built-in default.';
      try {
        tree = await fetchRegionTree();
        snapshotReceivedAt = new Date();
        refreshError = null;
      } catch (e) {
        refreshError = `Override deleted, but current health could not be refreshed: ${fail(e)}`;
      }
    } catch (e) {
      error = fail(e);
    } finally {
      saving = false;
    }
  }

  refresh();
</script>

{#if expired}
  <div class="admin-panel">
    <p class="admin-error">{error ?? 'Session expired.'}</p>
    <p class="admin-muted">Your session expired. Sign in again to view the region tree.</p>
    <button class="btn" onclick={onexpired}>Sign in again</button>
  </div>
{:else if loading}
  <div class="admin-panel"><p class="admin-muted">Loading region tree…</p></div>
{:else if refreshError && !tree}
  <div class="admin-panel">
    <p class="admin-error">Could not load policies and health: {refreshError}</p>
    <button class="btn" onclick={refresh}>Retry</button>
  </div>
{:else if root}
  {#if refreshError}<div class="admin-panel" role="alert"><p class="admin-error">{refreshError} Showing last available data.</p><button class="btn" onclick={refresh} disabled={saving}>Retry refresh</button></div>{/if}
  {#if tree?.unavailable_regions?.length}<p class="admin-error">Region detail not read from {tree.unavailable_regions.join(', ')}: those regions did not answer, so their zones, agents and stored policies are missing. Location counts and check states may be incomplete.</p>{/if}
  {#snippet explanation()}
  <section class="rollup-pipeline" aria-labelledby="rollup-pipeline-title">
    <div class="section-heading"><div><h3 id="rollup-pipeline-title">Escalation path</h3><p>Every check moves through the same chain. Unknown children are excluded from the calculation, so the result reflects only known observations.</p></div></div>
    <div class="pipeline-track">
      <div class="pipeline-stage source-stage"><span class="stage-index">01</span><strong>Agent observations</strong><p>Each assigned agent reports up, down, degraded, or unknown.</p><div class="stage-meter">{#if detailMissing}<span>—</span><small>agent detail not supplied</small>{:else}<span>{agentCount}</span><small>{agentCount === 1 ? 'agent' : 'agents'} in rollup data</small>{/if}</div></div>
      {#each TIER_ORDER as tier, i (tier)}
        <div class="pipeline-stage">
          <span class="stage-index">0{i + 2}</span><strong>{tierTitle(tier)}</strong>
          <p>Built-in default: down when {thresholdPhrase(DEFAULTS[tier].down_when, CHILD[tier])} is down. Overrides may differ.</p>
          <div class="stage-meter">{#if tier === 'zone' && detailMissing}<span>—</span><small>zone detail not supplied</small>{:else}<span>{tierNodes[tier].length}</span><small>{tier === 'global' ? 'aggregate' : tierNodes[tier].length === 1 ? tier : `${tier}s`} · {policies.filter((p) => p.node_type === tier).length} {policies.filter((p) => p.node_type === tier).length === 1 ? 'override' : 'overrides'}</small>{/if}</div>
        </div>
      {/each}
    </div>
  </section>
  {/snippet}

  <div class="section-heading"><div><h3>Location policies</h3><p>Choose a location to adjust its thresholds. Overrides apply to checks rolled up through that location; individual checks may use a different effective policy.</p><p class="unknown-hint">Unknown means no known observation at that location—not necessarily an outage.</p></div><button class="btn" onclick={refresh} disabled={saving}>Refresh</button></div>

  <div class="admin-panel tree">
    <div class="list-tools"><label><input type="checkbox" checked={overridesOnly} disabled={saving} onchange={(event) => { setOverridesOnly(event.currentTarget.checked); event.currentTarget.checked = overridesOnly; }} /> Show overrides only</label></div>
    <div class="legend">
      <span>Location</span>
      <span>Degraded / down</span>
      <span>State per check at location</span>
    </div>
    {#each ['global', 'region', 'zone'] as tier (tier)}
      {@const nodes = tierNodes[tier as RollupNodeType].filter((node) => !overridesOnly || policies.some((p) => p.node_id === node.node_id))}
      {#if nodes.length}
      <section class="location-group" aria-label={tier === 'global' ? 'Global' : tier === 'region' ? 'Regions' : 'Zones'}>
        <h4>{tier === 'global' ? 'Global' : tier === 'region' ? 'Regions' : 'Zones'}</h4>
        {#each nodes as node (node.node_id)}
        {@const row = { node }}
        <div class="row-wrap">
          <div class="row node" class:selected={row.node.node_id === selectedId}>
            <div class="node-cell">
              <button class="node-content pick" aria-expanded={row.node.node_id === selectedId} onclick={() => select(row.node)}>
                <span class="node-primary">
                  <span class="node-name">{locationLabel(row.node)}</span>
                  {#if policies.some((p) => p.node_id === row.node.node_id)}
                    <span class="tree-badge override">override</span>
                  {:else}
                    <span class="tree-badge stale">default</span>
                  {/if}
                  {#if row.node.stale}<span class="tree-badge stale">no live checks</span>{/if}
                </span>
                <span class="policy-affordance">{row.node.node_id === selectedId ? 'Close policy' : 'Edit policy'}<svg class:policy-open={row.node.node_id === selectedId} width="14" height="14" viewBox="0 0 24 24" aria-hidden="true"><path d="m6 9 6 6 6-6" /></svg></span>
              </button>
            </div>
            <span class="policy">{policyLabel(nodePolicy(row.node))}</span>
            <span class="states">
              {#each counts(row.node.perCheck.map((c) => c.state)) as c (c.state)}
                <span class="opill {tone(c.state)}" title={c.state === 'unknown' ? UNKNOWN_HINT : undefined}><span class="pdot"></span>{c.n} {c.state}</span>
              {/each}
              {#if row.node.perCheck.length === 0}<span class="admin-muted">no checks</span>{/if}
            </span>
          </div>

          {#if selected && row.node.node_id === selectedId}
            <div class="editor">
              <div class="editor-node-cell">
                <div class="editor-main">
              {#if showsGlobalAggregate}<p class="admin-muted">The displayed Global check states are the global node's fixed aggregate of regional reports. This Global policy applies to each regional coordinator's own check root; it does not change the global node's aggregation rule. The aggregate's state cannot be projected here.</p>{/if}
              <p class="admin-muted default-note">Built-in default: down when {thresholdPhrase(DEFAULTS[selected.node_type].down_when, CHILD[selected.node_type])} is down; degraded when {thresholdPhrase(DEFAULTS[selected.node_type].degraded_when, CHILD[selected.node_type])} is down or degraded (unless already down).</p>
              <div class="editor-grid">
                <label class="field">
                  <span class="field-label">Degraded when</span>
                  <div class="threshold">
                    <select bind:value={draft.degraded_when.kind} disabled={saving}>
                      {#each THRESHOLDS as kind (kind)}<option value={kind}>{kind}</option>{/each}
                    </select>
                    {#if draft.degraded_when.kind === 'quorum'}
                      <NumberField
                        min={1}
                        disabled={saving}
                        ariaLabel="Degraded quorum"
                        bind:value={
                          () => draft.degraded_when.quorum,
                          (v) => (draft.degraded_when.quorum = v ?? 1)
                        }
                      />
                    {/if}
                  </div>
                </label>
                <label class="field">
                  <span class="field-label">Down when</span>
                  <div class="threshold">
                    <select bind:value={draft.down_when.kind} disabled={saving}>
                      {#each THRESHOLDS as kind (kind)}<option value={kind}>{kind}</option>{/each}
                    </select>
                    {#if draft.down_when.kind === 'quorum'}
                      <NumberField
                        min={1}
                        disabled={saving}
                        ariaLabel="Down quorum"
                        bind:value={
                          () => draft.down_when.quorum,
                          (v) => (draft.down_when.quorum = v ?? 1)
                        }
                      />
                    {/if}
                  </div>
                </label>
              </div>

              <ul class="prose">
                <li>
                  <strong>{selected.label}</strong> is
                  <span class="w red">down</span> when
                  {thresholdPhrase(draftPolicy.down_when, CHILD[selected.node_type])} is down.
                </li>
                <li>
                  Otherwise it is <span class="w amber">degraded</span> when
                  {thresholdPhrase(draftPolicy.degraded_when, CHILD[selected.node_type])} is down or
                  degraded.
                </li>
                <li>Otherwise it is <span class="w green">up</span>.</li>
                <li class="aside">
                  Down is tested first, so a node meeting both rules reads as down.
                  {CHILD[selected.node_type]}s reporting <em>unknown</em> are left out of the count
                  entirely, so the result reflects only known observations.
                  {#if selected.node_type === 'global'}With no known observations, each coordinator's check root uses that check's configured default status, which may be unknown.{:else}With no known observations, this location is unknown.{/if}
                  {#if draftPolicy.down_when && typeof draftPolicy.down_when !== 'string' || draftPolicy.degraded_when && typeof draftPolicy.degraded_when !== 'string'}A quorum is capped at the number of known observations: if fewer observations are known than the configured quorum, all known observations must meet the threshold.{/if}
                </li>
              </ul>

              {#if problem}<p class="admin-error feedback">{problem}</p>{/if}

              <section class="impact" aria-label="Check impact preview">
                <h4>Check states at {locationLabel(selected)}</h4>
                <p class="admin-muted">Each transition estimates the check's state at this location only, not its overall state or alert. It uses the received rollup snapshot and the values above, including unsaved changes. Observation counts are rollup inputs, not agent inventory; results can change as agents report.</p>
                {#if snapshotReceivedAt}<p class="admin-muted">Snapshot received <time datetime={snapshotReceivedAt.toISOString()}>{snapshotReceivedAt.toLocaleString()}</time>; observations may be older.</p>{/if}
                <button class="btn" onclick={refresh} disabled={saving}>Refresh snapshot</button>
                {#if impact.length}
                  {#if impact.some((item) => item.next !== null)}<p class="impact-summary"><strong>{impactChanged}</strong> projected location-state {impactChanged === 1 ? 'change' : 'changes'} among {impact.filter((item) => item.next !== null).length} evaluated checks</p>{:else}<p class="impact-summary">No checks can be evaluated with the available data.</p>{/if}
                  <p class="admin-muted">{impactUsesLocation} use the location policy · {impactOwn} use a check-specific policy · {impactUnavailable} cannot be evaluated. Unavailable checks may also be included in the location-policy count.</p>
                  {#if refreshError}<p class="admin-error">Data refresh failed. Impact cannot be evaluated until the data is refreshed.</p>{:else if problem}<p class="admin-error">Correct the policy before evaluating its impact.</p>{/if}
                  <div class="preview-controls"><input type="search" aria-label="Search check impact" placeholder="Find a check by name or ID" bind:value={previewQuery} oninput={() => (previewPage = 0)} /><span>{impactMatches.length} matches</span></div>
                  {#each impactRows as item (item.check_id)}
                    <div class="impact-row">
                      <strong class="pcheck">{item.name}</strong>
                      <span class="impact-result"><span class="opill {tone(item.state)}">{item.state}</span>
                        {#if item.next !== null}<span aria-hidden="true">→</span><span class="opill {tone(item.next)}">{item.next}</span>{:else if item.ownPolicy && !refreshError && !saving}<span>Uses check-specific policy</span>{:else}<span>Impact unavailable</span>{/if}
                      </span>
                      {#if item.complete}<span class="pcount">{item.observations.up} up · {item.observations.degraded} degraded · {item.observations.down} down · {item.observations.unknown} unknown</span>{:else}<span class="pcount">Observation details unavailable</span>{/if}
                    </div>
                  {/each}
                  {#if impactMatches.length === 0}<p class="admin-muted">No checks match this search.</p>{/if}
                  <div class="preview-controls"><button class="btn" disabled={impactPage === 0} onclick={() => (previewPage = impactPage - 1)}>Previous</button><span>Page {impactPage + 1} of {impactPages}</span><button class="btn" disabled={impactPage + 1 >= impactPages} onclick={() => (previewPage = impactPage + 1)}>Next</button></div>
                  {#if impactUnavailable}<p class="admin-muted">Some checks lack policy-source or complete observation data, have no known observations, have inconsistent policy data, or use global aggregation. Their impact is not estimated.</p>{/if}
                {:else}<p class="admin-muted">No checks are reported at this location.</p>{/if}
              </section>
              <section class="rollup-lab" aria-label="Test these thresholds">
                <div class="lab-copy">
                  <span class="lab-kicker">Interactive example</span>
                  <h3>Test these thresholds</h3>
                  <p>Enter example counts to test the values above, including unsaved changes. These are not live check states.</p>
                </div>
                <div class="lab-stage">
                  <div class="lab-counts">
                    {#each SIM_STATES as state (state)}
                      <label><span>{state}</span><input type="number" min="0" max="1000000" step="1" aria-label={`Example ${state} ${CHILD[selected.node_type]} count`} bind:value={simCounts[state]} /></label>
                    {/each}
                  </div>
                  {#if simValid}<p class="admin-muted">{simKnown} known {CHILD[selected.node_type]} observations; unknown observations are excluded.</p>{:else}<p class="admin-error">Enter whole numbers from 0 to 1,000,000.</p>{/if}
                  <div class="lab-result {tone(simResult ?? 'unknown')}" aria-live="polite"><span>Example result</span><strong>{simResult === 'unknown' && selected.node_type === 'global' ? 'Check default status' : simResult ?? 'Unavailable'}</strong></div>
                  {#if simValid && simKnown === 0 && selected.node_type === 'global'}<p class="admin-muted">With no known observations, each coordinator uses the check's configured default status. The example cannot determine that status.</p>{/if}
                </div>
              </section>

              {#if samePolicy(draftPolicy, DEFAULTS[selected.node_type])}<p class="admin-muted feedback">These values match the built-in default. {storedFor ? 'Delete the override to use the default.' : 'Change a threshold to create an override.'}</p>{/if}
              <div class="editor-foot">
                <p class="admin-muted">
                  {storedFor
                    ? `Saved override for ${selected.label}.${dirty ? ' The editor contains unsaved changes.' : ''} Individual checks may use a different effective policy.`
                    : `No saved override for ${selected.label}; its built-in ${selected.node_type} default is ${policyLabel(DEFAULTS[selected.node_type])}.${dirty ? ' The editor contains unsaved changes.' : ''} Individual checks may use a different effective policy.`}
                </p>
                <div class="actions">
                  {#if storedFor}
                    <button class="btn danger" disabled={saving} onclick={remove}>Delete override</button>
                  {/if}
                  <button class="btn primary" disabled={saving || !!problem || !dirty || samePolicy(draftPolicy, DEFAULTS[selected.node_type])} onclick={save}>
                    {saving ? 'Saving…' : storedFor ? 'Save override' : 'Create override'}
                  </button>
                </div>
              </div>

              {#if error}<p class="admin-error feedback">{error}</p>{/if}
              {#if note}<p class="saved-note feedback" role="status">{note}</p>{/if}
                </div>
              </div>
            </div>
          {/if}
        </div>
        {/each}
      </section>
      {/if}
    {/each}
    {#if overridesOnly && policies.length === 0}<p class="admin-muted list-empty">No saved location overrides. Locations use their built-in defaults; individual checks may use a different effective policy.</p>{/if}
  </div>
  <details class="rollup-help">
    <summary>How alert rollup works</summary>
    {@render explanation()}
  </details>
{/if}

<style>
  .impact { margin-top: 24px; padding-top: 20px; border-top: 1px solid var(--ad-line); }
  .impact h4 { margin: 0 0 8px; font-size: 16px; }
  .impact-summary { margin: 14px 0 4px; }
  .impact-row { display: grid; grid-template-columns: minmax(8rem, 1fr) minmax(9rem, 1fr) minmax(12rem, 1.4fr); gap: 12px; align-items: center; padding: 12px 0; border-top: 1px solid var(--ad-line); font-size: 13px; }
  .impact-result { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
  .preview-controls input { flex: 1 1 220px; min-width: 0; }
  .rollup-help { margin-top: 24px; }
  .rollup-help summary { cursor: pointer; color: var(--ad-cyan); padding: 12px 0; font-weight: 600; }
  .rollup-help summary:focus-visible { outline: 2px solid var(--ad-cyan); outline-offset: 2px; }
  .rollup-pipeline { margin-bottom: 20px; }
  .pipeline-track { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 0; overflow: hidden; border: 1px solid var(--ad-line); border-radius: 9px; background: var(--ad-line); }
  .pipeline-stage { position: relative; display: grid; align-content: start; gap: 12px; min-width: 0; min-height: 210px; padding: 22px; color: var(--ad-text); text-align: left; background: var(--ad-panel); border: 0; border-left: 1px solid var(--ad-line); font: inherit; }
  .pipeline-stage:first-child { border-left: 0; }
  .pipeline-stage:not(:last-child)::after { content: ''; position: absolute; z-index: 1; top: 50%; right: -8px; width: 14px; height: 14px; background: inherit; border-top: 1px solid var(--ad-line); border-right: 1px solid var(--ad-line); transform: translateY(-50%) rotate(45deg); }
  .stage-index, .lab-kicker { color: var(--ad-cyan); font-size: 11px; font-weight: 500; }
  .pipeline-stage strong { font-size: 15px; font-weight: 550; }
  .pipeline-stage p { margin: 0; color: var(--ad-dim); font-size: 12px; line-height: 1.6; }
  .stage-meter { display: flex; align-items: baseline; gap: 8px; margin-top: auto; }
  .stage-meter span { font-size: 26px; }
  .stage-meter small { color: var(--ad-dim); font-size: 11px; }
  .rollup-lab { display: grid; grid-template-columns: minmax(240px, .75fr) minmax(0, 1.25fr); gap: 0; margin: 20px 0 32px; overflow: hidden; border: 1px solid var(--ad-line); border-radius: 9px; background: var(--ad-panel); }
  .lab-copy { padding: 28px; border-right: 1px solid var(--ad-line); }
  .lab-copy h3 { margin: 12px 0 10px; font-size: 22px; font-weight: 550; }
  .lab-copy > p { color: var(--ad-dim); font-size: 13px; line-height: 1.65; }
  .lab-policy { display: grid; gap: 8px; margin-top: 24px; padding-top: 20px; border-top: 1px solid var(--ad-line); }
  .lab-policy span { color: var(--ad-dim); font-size: 11px; }
  .lab-policy strong { margin-bottom: 10px; font-size: 13px; font-weight: 500; line-height: 1.5; }
  .lab-stage { display: grid; align-content: center; gap: 24px; padding: 32px; background: radial-gradient(circle at 70% 50%, rgba(86, 212, 228, .055), transparent 55%), #0b1520; }
  .lab-counts { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 12px; }
  .lab-counts label { display: grid; gap: 6px; color: var(--ad-dim); font-size: 12px; text-transform: capitalize; }
  .lab-counts input { width: 100%; min-width: 0; }
  .lab-result { display: flex; align-items: center; justify-content: space-between; gap: 16px; padding: 22px 24px; border: 1px solid currentColor; border-radius: 8px; background: color-mix(in srgb, currentColor 8%, transparent); }
  .lab-result span { color: var(--ad-dim); font-size: 12px; }
  .lab-result strong { font-size: 30px; font-weight: 500; text-transform: capitalize; }
  .lab-result.green { color: var(--ad-green); } .lab-result.amber { color: var(--ad-amber); } .lab-result.red { color: var(--ad-red); } .lab-result.grey { color: var(--ad-dim); }
  @media (max-width: 1050px) { .pipeline-track { grid-template-columns: repeat(2, minmax(0, 1fr)); } .pipeline-stage:nth-child(3) { border-left: 0; } .pipeline-stage { border-bottom: 1px solid var(--ad-line); } .pipeline-stage::after { display: none; } .rollup-lab { grid-template-columns: 1fr; } .lab-copy { border-right: 0; border-bottom: 1px solid var(--ad-line); } }
  @media (max-width: 600px) { .pipeline-track { grid-template-columns: 1fr; } .pipeline-stage { min-height: 0; border-left: 0; } .lab-copy, .lab-stage { padding: 20px; } .lab-counts { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  .unknown-hint { color: var(--ad-faint); font-size: 12px; }
  .head { display: flex; justify-content: space-between; align-items: flex-start; gap: 1rem; margin: 0 0 .6rem; }
  .lede { max-width: 62ch; margin: .3rem 0 0; }
  .tree {
    --tree-columns: minmax(20rem, 1fr) 11rem 13rem;
    padding: 0;
    overflow-x: auto;
    overflow-y: hidden;
  }

  .legend, .row {
    display: grid;
    grid-template-columns: var(--tree-columns);
    align-items: center;
    column-gap: .65rem;
    min-width: 44rem;
  }
  .legend {
    padding: 12px 16px;
    border-bottom: 1px solid var(--ad-line);
    color: var(--ad-dim);
    font-size: 11px;
    text-transform: none;
    letter-spacing: 0;
  }
  .row { padding: 0 16px; min-height: 56px; border-bottom: 1px solid rgba(255, 255, 255, .035); }
  .row > * { padding-block: 12px; }
  .row { transition: background-color 120ms ease; }
  .row.node:hover, .row.node:focus-within { background: #14283a; }
  .row.node.selected, .row.node.selected:hover, .row.node.selected:focus-within {
    background: #172d40;
    box-shadow: inset 0 0 0 1px var(--ad-cyan);
  }
  .row.node:focus-within .pick { color: var(--ad-cyan); }
  .pick:focus-visible { outline: 2px solid var(--ad-cyan); outline-offset: -2px; }
  @media (prefers-reduced-motion: reduce) { .row { transition: none; } }
  .node-cell { display: flex; align-self: stretch; align-items: stretch; min-width: 0; padding-block: 0; }
  .node-content { display: grid; flex: 1 1 auto; align-content: start; min-width: 0; padding: 14px 0 12px 6px; font-weight: 500; text-align: left; }
  .node-primary { display: flex; align-items: baseline; min-width: 0; gap: 8px; line-height: 20px; }
  .node-name { min-width: 0; overflow-wrap: anywhere; }

  .list-tools { display: flex; justify-content: flex-end; padding: 12px 16px; border-bottom: 1px solid var(--ad-line); color: var(--ad-dim); font-size: 13px; }
  .list-tools label { display: flex; align-items: center; gap: 8px; cursor: pointer; }
  .location-group h4 { margin: 0; padding: 12px 22px; background: var(--ad-panel-2); color: var(--ad-dim); font-size: 12px; font-weight: 600; }
  .list-empty { padding: 16px 22px; }
  .policy-affordance svg { display: block; flex: none; fill: none; stroke: currentColor; stroke-width: 2; stroke-linecap: round; stroke-linejoin: round; }
  .policy-affordance svg.policy-open { transform: rotate(180deg); }
  .policy-affordance { display: flex; align-items: center; gap: 6px; margin-top: 6px; color: var(--ad-cyan); font-size: 11px; font-weight: 400; }

  .pick {
    width: 100%; border: 0; background: none; color: inherit;
    font: inherit; font-weight: 500; cursor: pointer;
  }
  .pick:hover { color: var(--ad-cyan); }
  .tree-badge {
    flex: none; padding: .05rem .3rem; border-radius: 4px;
    font-size: .62rem; text-transform: uppercase; letter-spacing: .06em; vertical-align: middle;
  }
  .tree-badge.override { background: rgba(86, 212, 228, .13); color: var(--ad-cyan); }
  .tree-badge.stale { background: var(--ad-panel-2); color: var(--ad-faint); }

  .policy { color: var(--ad-dim); font: .72rem ui-monospace, SFMono-Regular, Menlo, monospace; white-space: nowrap; }
  .states { display: flex; flex-wrap: wrap; gap: .3rem; }

  .editor {
    min-width: 44rem;
    padding: 0 16px;
    background: var(--ad-panel-2);
    border-bottom: 1px solid var(--ad-line);
  }
  .editor-node-cell { display: flex; align-items: stretch; }
  .editor-main { flex: 1; min-width: 0; padding: 24px 24px 24px 12px; }
  .editor-grid { display: grid; grid-template-columns: repeat(2, minmax(9rem, 14rem)); gap: .75rem; align-items: end; }
  .threshold { display: flex; gap: .4rem; }
  .threshold :global(.num) { max-width: 5rem; }

  .prose { list-style: none; margin: .85rem 0 0; padding: 0; max-width: 68ch; }
  .prose li { color: var(--ad-dim); font-size: .8rem; line-height: 1.5; margin-bottom: .2rem; }
  .prose .aside { color: var(--ad-faint); font-size: .74rem; margin-top: .45rem; }
  .w { font-weight: 600; }
  .w.red { color: var(--ad-red); }
  .w.amber { color: var(--ad-amber); }
  .w.green { color: var(--ad-green); }

  .preview { margin-top: .85rem; border: 1px solid var(--ad-line); border-radius: 7px; overflow: hidden; }
  .preview-head {
    padding: .35rem .6rem; background: var(--ad-panel-2); color: var(--ad-faint);
    font-size: .63rem; text-transform: uppercase; letter-spacing: .08em;
  }
  .preview-controls { display: flex; flex-wrap: wrap; align-items: center; gap: 12px; padding: 12px; font-size: 12px; color: var(--ad-dim); }
  .preview-note { padding: 0 12px; }
  .preview-row {
    display: flex; flex-wrap: wrap; align-items: center; gap: .5rem;
    padding: .35rem .6rem; border-top: 1px solid rgba(255, 255, 255, .035);
  }
  .preview-row.changed { background: rgba(210, 153, 34, .07); }
  .pcheck { min-width: 8rem; font-size: .78rem; }
  .arrow { color: var(--ad-dim); font-size: .78rem; }
  .arrow.muted { color: var(--ad-faint); font-size: .72rem; }
  .pcount { margin-left: auto; color: var(--ad-faint); font-size: .72rem; }

  .editor-foot { display: flex; justify-content: space-between; align-items: center; gap: 1rem; margin-top: .9rem; }
  .actions { display: flex; gap: .45rem; }
  .feedback { margin: .65rem 0 0; }
  .saved-note { color: var(--ad-green); font-size: .82rem; }

  @media (max-width: 1100px) {
    .head { flex-direction: column; align-items: flex-start; }
    .impact-row { grid-template-columns: minmax(0, 1fr); gap: 6px; }
    .legend { display: none; }
    .row { min-width: 0; grid-template-columns: minmax(0, 1fr); gap: 0; padding: 8px 12px; }
    .row > * { padding-block: 4px; }
    .node-cell { min-width: 0; }
    .node-content { padding: 6px 0 6px 6px; }
    .policy, .states { margin-inline-start: 6px; white-space: normal; overflow-wrap: anywhere; }
    .row.node .policy::before { content: 'Degraded / down: '; font-family: var(--font-body, sans-serif); }
    .row .states::before { content: 'Checks:'; color: var(--ad-dim); font-size: 12px; }
    .editor { min-width: 0; padding: 0 12px; }
    .editor-main { padding: 16px 0; }
    .editor-grid select { min-width: 0; max-width: 100%; }
    .node-primary { flex-wrap: wrap; }
    .pcheck { min-width: 0; overflow-wrap: anywhere; }
    .actions { flex-wrap: wrap; }
    .editor-grid { grid-template-columns: 1fr; }
    .editor-foot { flex-direction: column; align-items: flex-start; }
    .pcount { margin-left: 0; width: 100%; }
  }
</style>
