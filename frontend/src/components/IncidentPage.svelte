<script lang="ts">
  import { fetchIncident } from '../lib/api';
  import type { Incident } from '../lib/api';
  import { formatDuration } from '../lib/format';
  import { incidentStateLabel } from '../lib/publicStatus';
  import {
    affectSourceNote,
    publicCheckLabel,
    checkNameMap,
    formatAbsolute,
    incidentStateColor,
  } from '../lib/incident';

  let {
    incidentId,
    checks,
    onBack,
    backLabel = 'All systems',
  }: {
    incidentId: string;
    /** For resolving a check's mutable name from the id each `IncidentCheck`
     *  and `origin_check` carries. */
    checks: { check_id: string; name: string }[];
    onBack: () => void;
    /** Names where onBack actually lands: history, or the status home. */
    backLabel?: string;
  } = $props();

  const names = $derived(checkNameMap(checks));

  let incident = $state<Incident | null>(null);
  let loading = $state(true);
  let failed = $state(false);
  let retry = $state(0);

  $effect(() => {
    const id = incidentId;
    void retry;
    let cancelled = false;
    loading = true;
    failed = false;
    incident = null;
    fetchIncident(id)
      .then((r) => {
        if (!cancelled) incident = r.incident;
      })
      .catch(() => {
        if (!cancelled) failed = true;
      })
      .finally(() => {
        if (!cancelled) loading = false;
      });
    return () => {
      cancelled = true;
    };
  });

  // Newest first: a visitor wants the latest word, not the beginning. The API
  // serves oldest-first, so copy before reversing — the prop is not ours.
  const timeline = $derived([...(incident?.updates ?? [])].reverse());
</script>

<button class="link back" onclick={onBack}><span aria-hidden="true">←</span> {backLabel}</button>

{#if loading}
  <div class="notice" role="status">Loading incident…</div>
{:else if failed || !incident}
  <div class="public-feed-notice">
    <p role="status">This incident couldn’t be loaded. It may no longer be available.</p>
    <button class="btn" onclick={() => (retry += 1)}>Retry incident</button>
  </div>
{:else}
  <!-- The whole border takes the state's hue, so the outcome registers before
       the text is read; the state itself is named beside the title. -->
  <article class="inc" style:--inc-state={incidentStateColor(incident.state)}>
    <header class="inc-head">
      <h1>{incident.title}</h1>
      <div class="inc-badges">
        <span class="state">
          <span class="sdot" aria-hidden="true"></span>
          {incidentStateLabel(incident.state)}
        </span>
        {#if incident.global}<span class="tag">Global</span>{/if}
      </div>
      <p class="inc-sub">
        {#if incident.state === 'resolved'}
          Resolved after {formatDuration(incident.duration_ms)}
        {:else}
          Ongoing · {formatDuration(incident.duration_ms)} so far
        {/if}
        <span class="sep">·</span>
        <time datetime={new Date(incident.started_at).toISOString()}>
          began {formatAbsolute(incident.started_at)}
        </time>
      </p>
    </header>

    <section class="inc-block">
      <h2>Updates <span class="count">{timeline.length}</span></h2>
      {#if timeline.length === 0}
        <p class="muted">No updates posted.</p>
      {:else}
        <ol class="tl">
          {#each timeline as u (u.id)}
            <li>
              <span class="tl-dot" style="background:{incidentStateColor(u.state)}"></span>
              <div class="tl-main">
                <div class="tl-head">
                  <span class="tl-state" style="color:{incidentStateColor(u.state)}">
                    {incidentStateLabel(u.state)}
                  </span>
                  <time class="muted" datetime={new Date(u.created_at).toISOString()}>
                    {formatAbsolute(u.created_at)}
                  </time>
                  {#if u.author === null}
                    <!-- Written by the coordinator, not a person. Say so rather
                         than letting it read as if someone typed it. -->
                    <span class="auto">automatic</span>
                  {/if}
                </div>
                {#if u.body}<p class="tl-text">{u.body}</p>{/if}
              </div>
            </li>
          {/each}
        </ol>
      {/if}
    </section>

    <section class="inc-block">
      <h2>Affected monitors <span class="count">{incident.checks.length}</span></h2>
      {#if incident.checks.length === 0}
        <p class="muted">No monitors attached.</p>
      {:else}
        <ul class="mons">
          {#each incident.checks as c (c.check_id)}
            <li>
              <span dir="auto">{publicCheckLabel(names, c.check_id)}</span>
              {#if c.source === 'dependency'}
                <span class="via" title={affectSourceNote(c.source)}>via dependency</span>
              {/if}
            </li>
          {/each}
        </ul>
      {/if}
    </section>
  </article>
{/if}

<style>
  .back {
    margin-bottom: 1.25rem;
    display: inline-block;
  }
  .inc {
    background: var(--bg-elev);
    border: 1px solid color-mix(in srgb, var(--inc-state) 42%, var(--border));
    border-radius: 12px;
    overflow: hidden;
  }
  .inc-head {
    padding: 1.3rem 1.5rem 1.15rem;
    border-bottom: 1px solid var(--border);
  }
  .inc-badges {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    margin: 0.5rem 0 0.35rem;
  }
  .state {
    display: inline-flex;
    align-items: center;
    gap: 0.4rem;
    color: var(--inc-state);
    font-size: 0.8125rem;
    font-weight: 600;
  }
  .sdot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
    background: var(--inc-state);
  }
  .tag {
    font-size: 0.75rem;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    color: var(--text-dim);
    border: 1px solid var(--border);
    border-radius: 999px;
    padding: 0.05rem 0.45rem;
  }
  .inc-head h1 {
    margin: 0;
    font-size: 1.5rem;
    font-weight: 600;
    line-height: 1.25;
    letter-spacing: -0.015em;
  }
  .inc-sub {
    margin: 0.5rem 0 0;
    font-size: 0.86rem;
    color: var(--text-dim);
  }
  .sep {
    margin: 0 0.35rem;
    opacity: 0.5;
  }
  .inc-block {
    padding: 1.15rem 1.5rem 1.25rem;
    border-bottom: 1px solid var(--border);
  }
  .inc-block:last-child {
    border-bottom: none;
  }
  .inc-block h2 {
    margin: 0 0 0.85rem;
    font-size: 0.75rem;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: var(--text-dim);
  }
  .count {
    color: var(--text);
    margin-left: 0.2rem;
  }
  .muted {
    margin: 0;
    color: var(--text-dim);
    font-size: 0.88rem;
  }
  /* Timeline with a connecting rail: the sequence is the story. */
  .tl {
    list-style: none;
    margin: 0;
    padding: 0;
  }
  .tl li {
    position: relative;
    display: flex;
    gap: 0.85rem;
    padding-bottom: 1.15rem;
  }
  .tl li:last-child {
    padding-bottom: 0;
  }
  .tl li:not(:last-child)::before {
    content: '';
    position: absolute;
    left: 4px;
    top: 1.05rem;
    bottom: 0.1rem;
    width: 1px;
    background: var(--border);
  }
  .tl-dot {
    flex: none;
    width: 9px;
    height: 9px;
    border-radius: 50%;
    margin-top: 0.35rem;
  }
  .tl-main {
    min-width: 0;
  }
  .tl-head {
    display: flex;
    flex-wrap: wrap;
    align-items: baseline;
    gap: 0.55rem;
    font-size: 0.78rem;
  }
  /* Same sentence-case word as the state badge above, so one state never
     reads as two different labels. */
  .tl-state {
    font-weight: 700;
    font-size: 0.8125rem;
  }
  .auto {
    font-size: 0.75rem;
    color: var(--text-dim);
    border: 1px solid var(--border);
    border-radius: 999px;
    padding: 0 0.4rem;
  }
  .tl-text {
    margin: 0.35rem 0 0;
    font-size: 0.93rem;
    line-height: 1.6;
    white-space: pre-wrap;
  }
  .mons {
    list-style: none;
    margin: 0;
    padding: 0;
  }
  .mons li {
    display: flex;
    align-items: baseline;
    gap: 0.6rem;
    padding: 0.4rem 0;
    border-bottom: 1px solid var(--border);
  }
  .mons li:last-child {
    border-bottom: none;
  }
  .via {
    font-size: 0.75rem;
    color: var(--text-dim);
  }
</style>
