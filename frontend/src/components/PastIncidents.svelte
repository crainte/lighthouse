<script lang="ts">
  import { tick } from 'svelte';
  import type { Incident, IncidentGroup } from '../lib/api';
  import { formatDuration } from '../lib/format';
  import {
    publicCheckLabel,
    checkNameMap,
    incidentStateColor,
    regionFromIncidentId,
  } from '../lib/incident';
  import { dayLabel, daysForRows, groupHistory, type HistoryEntry } from '../lib/incidentHistory';
  import { hashForIncident } from '../lib/router';
  import { incidentStateLabel } from '../lib/publicStatus';

  let {
    incidents,
    checks,
    onOpen,
    groups,
  }: {
    incidents: Incident[];
    /** For resolving a check's mutable name from the id each `IncidentCheck`
     *  carries. */
    checks: { check_id: string; name: string }[];
    /** Follow the incident's public permalink. */
    onOpen: (id: string) => void;
    /** Only a global node's merged answer sets this: the same `incidents`
     *  folded by same-check overlapping windows. Absent on a regional
     *  dashboard, where each incident is already the whole story. */
    groups?: IncidentGroup[];
  } = $props();

  const names = $derived(checkNameMap(checks));
  const byId = $derived(new Map(incidents.map((i) => [i.id, i])));

  type Card = {
    key: string;
    /** The permalink this row opens. */
    id: string;
    title: string;
    state: Incident['state'];
    startedAt: number;
    resolvedAt: number | null;
    global: boolean;
    attribution: IncidentGroup['attributed_to'];
    members: Incident[];
    foldKey: string;
  };

  function mergedChecks(members: Incident[]) {
    const byCheckId = new Map<string, Incident['checks'][number]>();
    for (const m of members) {
      for (const c of m.checks) {
        if (!byCheckId.has(c.check_id)) byCheckId.set(c.check_id, c);
      }
    }
    return [...byCheckId.values()];
  }

  const cards = $derived<Card[]>(
    groups && groups.length > 0
      ? groups.map((g) => {
          const members = g.regions
            .map((r) => byId.get(r.id))
            .filter((i): i is Incident => i !== undefined);
          return {
            key: g.id,
            id: members[0]?.id ?? g.id,
            title: g.title,
            state: g.state,
            startedAt: g.started_at,
            resolvedAt: g.resolved_at,
            global: members.some((m) => m.global),
            attribution: g.attributed_to,
            members,
            // Multi-region and attributed outages carry detail a fold would hide.
            foldKey: members.length > 1 || g.attributed_to ? g.id : foldKeyFor(g.title, members),
          };
        })
      : incidents.map((i) => ({
          key: i.id,
          id: i.id,
          title: i.title,
          state: i.state,
          startedAt: i.started_at,
          resolvedAt: i.resolved_at,
          global: i.global,
          attribution: undefined,
          members: [i],
          foldKey: foldKeyFor(i.title, [i]),
        })),
  );

  function foldKeyFor(title: string, members: Incident[]): string {
    const ids = mergedChecks(members).map((c) => c.check_id).sort();
    return `${title}\u0000${ids.join(',')}`;
  }

  const days = $derived(groupHistory(cards));
  let expanded = $state(false);
  const leading = $derived(daysForRows(days));
  const shownDays = $derived(expanded ? days : days.slice(0, leading));
  const hiddenCount = $derived(days.slice(leading).reduce((n, d) => n + d.count, 0));

  let list = $state<HTMLElement>();
  async function showEarlier() {
    const first = leading;
    expanded = true;
    await tick();
    list?.querySelectorAll<HTMLElement>('.history-day-title')[first]?.focus();
  }

  const timeFmt = new Intl.DateTimeFormat(undefined, { hour: 'numeric', minute: '2-digit' });
  const time = (ts: number) => timeFmt.format(new Date(ts));

  /** Monitors worth naming: skip the one the title already names. */
  function namedMonitors(card: Card) {
    const merged = mergedChecks(card.members);
    if (merged.length === 1 && card.title.includes(publicCheckLabel(names, merged[0].check_id))) return [];
    return merged;
  }

  function duration(card: Card): string {
    return formatDuration((card.resolvedAt ?? Date.now()) - card.startedAt);
  }

  function repeatSummary(entry: Extract<HistoryEntry<Card>, { kind: 'repeat' }>) {
    const items = entry.items;
    const total = items.reduce((n, c) => n + ((c.resolvedAt ?? c.startedAt) - c.startedAt), 0);
    return {
      times: `${items.length} times,`,
      span: `${time(items.at(-1)!.startedAt)}\u2013${time(items[0].startedAt)}`,
      total: formatDuration(total),
    };
  }

  // Real permalinks: modified clicks open a tab, plain ones route in place.
  function follow(event: MouseEvent, id: string) {
    if (event.defaultPrevented || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    onOpen(id);
  }
</script>

{#snippet row(card: Card)}
  {@const monitors = namedMonitors(card)}
  <a class="history-row" href={hashForIncident(card.id)} onclick={(e) => follow(e, card.id)}>
    <span class="history-dot" style:background={incidentStateColor(card.state)} aria-hidden="true"></span>
    <span class="history-main">
      <span class="history-title">
        {card.title}
        {#if card.global}<span class="history-tag">Global</span>{/if}
      </span>
      <span class="history-meta">
        <span>{time(card.startedAt)}</span>
        {#if monitors.length}
          <span class="history-monitors">
            {#each monitors as c (c.check_id)}
              <span class="history-monitor" class:auto={c.source === 'dependency'}>{publicCheckLabel(names, c.check_id)}</span>
            {/each}
          </span>
        {/if}
      </span>
      {#if card.members.length > 1}
        <span class="history-regions">
          {#each card.members as m (m.id)}
            <span class="history-region" class:open={m.state !== 'resolved'}>
              {regionFromIncidentId(m.id) || '—'}: {m.state === 'resolved' ? `recovered ${time(m.resolved_at ?? m.started_at)}` : `since ${time(m.started_at)}`}
            </span>
          {/each}
        </span>
      {/if}
      {#if card.attribution}
        <span class="history-cause">Probably caused by {publicCheckLabel(names, card.attribution.check_id)} ({card.attribution.region})</span>
      {/if}
    </span>
    <span class="history-duration">
      {duration(card)}
      {#if card.resolvedAt == null}<small class="history-state" style:color={incidentStateColor(card.state)}>{incidentStateLabel(card.state)}</small>{/if}
    </span>
  </a>
{/snippet}

{#if incidents.length === 0}
  <p class="dim">No incidents recorded.</p>
{:else}
  <div class="history" bind:this={list}>
    {#each shownDays as day (day.key)}
      <section class="history-day" aria-labelledby={`history-day-${day.key}`}>
        <h3 class="history-day-head">
          <span class="history-day-title" id={`history-day-${day.key}`} tabindex="-1">{dayLabel(day.start)}</span>
          <span class="history-day-count">{day.count} {day.count === 1 ? 'incident' : 'incidents'}</span>
        </h3>
        <ul class="history-list">
          {#each day.entries as entry (entry.kind === 'single' ? entry.item.key : entry.key)}
            <li>
              {#if entry.kind === 'single'}
                {@render row(entry.item)}
              {:else}
                {@const summary = repeatSummary(entry)}
                <details class="history-repeat">
                  <summary class="history-row">
                    <span class="history-dot" style:background={incidentStateColor('resolved')} aria-hidden="true"></span>
                    <span class="history-main">
                      <span class="history-title">{entry.title}</span>
                      <span class="history-meta"><span>{summary.times} <span class="history-span">{summary.span}</span></span></span>
                    </span>
                    <span class="history-duration">{summary.total}<small>in total</small></span>
                    <svg class="history-chevron" width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true"><path d="m4 6 4 4 4-4" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/></svg>
                  </summary>
                  <ul class="history-occurrences">
                    {#each entry.items as card (card.key)}
                      <li>
                        <a class="history-occurrence" href={hashForIncident(card.id)} onclick={(e) => follow(e, card.id)}>
                          <span>{time(card.startedAt)}</span><span>{duration(card)}</span>
                        </a>
                      </li>
                    {/each}
                  </ul>
                </details>
              {/if}
            </li>
          {/each}
        </ul>
      </section>
    {/each}
    {#if !expanded && hiddenCount > 0}
      <button type="button" class="history-more" onclick={showEarlier}>
        Show {hiddenCount} earlier {hiddenCount === 1 ? 'incident' : 'incidents'}
      </button>
    {/if}
  </div>
{/if}

<style>
  /* Days lead, incidents support: a quiet date heading over one flush panel of
     hairline rows, the same vocabulary as the Services list above it. */
  .history {
    display: grid;
    gap: 20px;
  }
  .history-day {
    display: grid;
    gap: 6px;
  }
  .history-day-head {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 12px;
    margin: 0;
    padding-inline: 2px;
    font-size: var(--pt-small);
    font-weight: 600;
    color: #d7e4ec;
  }
  .history-day-title {
    scroll-margin-top: 24px;
  }
  .history-day-title:focus-visible {
    outline: 2px solid #96d1df;
    outline-offset: 3px;
    border-radius: 2px;
  }
  .history-day-count {
    font-size: var(--pt-meta);
    font-weight: 500;
    color: var(--public-dim);
    font-variant-numeric: tabular-nums;
  }
  .history-list {
    list-style: none;
    margin: 0;
    padding: 0;
    background: var(--public-panel);
    border: 1px solid var(--public-line);
    border-radius: 8px;
    overflow: hidden;
  }
  .history-list > li + li {
    border-top: 1px solid #24394c;
  }
  .history-row {
    display: grid;
    grid-template-columns: 9px minmax(0, 1fr) auto;
    align-items: start;
    column-gap: 12px;
    min-height: 44px;
    padding: 11px 16px;
    color: #e8f0f6;
    text-decoration: none;
    cursor: pointer;
  }
  .history-row:hover {
    background: #162d41;
  }
  .history-row:focus-visible,
  .history-occurrence:focus-visible,
  .history-more:focus-visible {
    outline: 2px solid #96d1df;
    outline-offset: -2px;
  }
  .history-dot {
    width: 9px;
    height: 9px;
    margin-top: 6px;
    border-radius: 50%;
  }
  .history-main {
    display: grid;
    gap: 3px;
    min-width: 0;
  }
  .history-title {
    font-size: var(--pt-body);
    font-weight: 560;
    line-height: 1.4;
    overflow-wrap: anywhere;
  }
  .history-tag {
    margin-left: 6px;
    padding: 1px 6px;
    border: 1px solid #39566b;
    border-radius: 999px;
    font-size: var(--pt-meta);
    font-weight: 500;
    color: var(--public-dim);
    vertical-align: 1px;
  }
  .history-meta {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 4px 10px;
    font-size: var(--pt-meta);
    color: var(--public-dim);
    font-variant-numeric: tabular-nums;
  }
  .history-span {
    white-space: nowrap;
  }
  .history-monitors,
  .history-regions {
    display: flex;
    flex-wrap: wrap;
    gap: 4px;
  }
  .history-monitor,
  .history-region {
    padding: 0 6px;
    border: 1px solid #33495c;
    border-radius: 4px;
    font-size: var(--pt-meta);
    color: #b7c9d6;
    overflow-wrap: anywhere;
  }
  /* Attached by dependency rather than by falling over itself. */
  .history-monitor.auto {
    border-style: dashed;
  }
  .history-region.open {
    color: var(--public-danger);
    border-color: currentColor;
  }
  .history-cause {
    font-size: var(--pt-meta);
    color: #b9b4f0;
  }
  .history-duration {
    display: grid;
    justify-items: end;
    gap: 2px;
    font-size: var(--pt-small);
    font-weight: 600;
    color: #e9f4fa;
    font-variant-numeric: tabular-nums;
    white-space: nowrap;
  }
  .history-duration small {
    font-size: var(--pt-meta);
    font-weight: 500;
    color: var(--public-dim);
  }
  /* A monitor's repeat failures on one day: one row, opened for the list. */
  .history-repeat > summary {
    grid-template-columns: 9px minmax(0, 1fr) auto 14px;
    list-style: none;
  }
  .history-repeat > summary::-webkit-details-marker {
    display: none;
  }
  .history-chevron {
    display: block;
    transform-origin: 50% 50%;
    margin-top: 4px;
    color: #9fb6c7;
    transition: transform 0.18s cubic-bezier(0.22, 1, 0.36, 1);
  }
  .history-repeat[open] .history-chevron {
    transform: rotate(180deg);
  }
  .history-occurrences {
    list-style: none;
    margin: 0;
    padding: 0 16px 10px 37px;
    display: grid;
  }
  .history-occurrence {
    display: flex;
    justify-content: space-between;
    gap: 12px;
    min-height: 44px;
    align-items: center;
    padding: 0 8px;
    border-top: 1px solid #1f3346;
    font-size: var(--pt-small);
    color: #c9d9e3;
    text-decoration: none;
    font-variant-numeric: tabular-nums;
  }
  .history-occurrence:hover {
    background: #162d41;
    color: #f0f7fb;
  }
  .history-more {
    justify-self: start;
    min-height: 44px;
    padding: 8px 16px;
    border: 1px solid #3a566c;
    border-radius: 6px;
    background: #12273a;
    color: #e4eff5;
    font: inherit;
    font-size: var(--pt-small);
    font-weight: 600;
    cursor: pointer;
  }
  .history-more:hover {
    background: #1b3549;
    border-color: #55778f;
  }
  @media (max-width: 680px) {
    .history-row {
      padding: 11px 12px;
      column-gap: 10px;
    }
    .history-occurrences {
      padding: 0 12px 10px 31px;
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .history-chevron {
      transition: none;
    }
  }
</style>
