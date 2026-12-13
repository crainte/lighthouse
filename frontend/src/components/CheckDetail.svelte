<script lang="ts">
  import { fetchHistory, fetchUptime, fetchLatencyWindow, fetchCheckIncidents } from '../lib/api';
  import type {
    Check,
    Incident,
    HistoryPoint,
    UptimeResponse,
    LatencySparklineResponse,
  } from '../lib/api';
  import {
    statusColor,
    formatLatency,
    formatRelativeTime,
    formatDuration,
    failureReason,
    barColor,
  } from '../lib/format';
  import { incidentStateColor } from '../lib/incident';
  import { freshness } from '../lib/freshness';
  import { incidentStateLabel, publicStatusLabel, UPTIME_DEFINITION } from '../lib/publicStatus';
  import StatusSymbol from './StatusSymbol.svelte';
  import { bandParts, computeProbeRows, probeTone } from '../lib/probeGrid';
  import LatencyChart from './LatencyChart.svelte';
  import { listParts, withTimeout } from '../lib/settle';

  let {
    checkId,
    check,
    refreshKey = 0,
    onback,
    backLabel = 'Back',
    now = Date.now(),
  }: {
    checkId: string;
    /** Live status row, so this page reports the same figures as the list. */
    check?: Check;
    /** Bumped by the parent on a live state change for this check or on a
     *  websocket reconnect, to force a refetch of this page's own data. */
    refreshKey?: number;
    onback: () => void;
    /** Names where onback actually lands: history, or the status home. */
    backLabel?: string;
    /** Wall clock from the page, for the same staleness rule as the list. */
    now?: number;
  } = $props();
  // Ties each footnoted figure to its note for assistive tech.
  const noteId = $props.id();

  const fresh = $derived(check ? freshness(check, now) : 'current');
  const stale = $derived(fresh === 'stale');
  const chipStatus = $derived(!check || check.enabled === false || stale ? 'unknown' : check.status);

  const HOUR_MS = 3_600_000;

  // Same windows as the status page, so moving between them keeps its meaning.
  const RANGES = [
    { label: '24h', hours: 24 },
    { label: '7d', hours: 24 * 7 },
    { label: '30d', hours: 24 * 30 },
    { label: '90d', hours: 24 * 90 },
  ] as const;
  const STRIP_SEGMENTS = 90;
  let hours = $state(24);

  let uptime = $state<UptimeResponse | null>(null);
  let series = $state<LatencySparklineResponse | null>(null);
  /** Every failing attempt in the window, however far back it sits. */
  let failures = $state<HistoryPoint[]>([]);
  /** Newest attempts, for the probe grid at the bottom. */
  let history = $state<HistoryPoint[]>([]);
  /** Every incident this check was attached to, however it got there. The
   *  per-check endpoint rather than the page's list: that one is capped at the
   *  newest 50 site-wide, which is not this check's history. */
  let incidents = $state<Incident[]>([]);
  let loading = $state(true);
  /** Parts whose latest request failed or timed out. Each part loads on its
   *  own, so one slow endpoint costs only its own panel. */
  type Part = 'uptime' | 'latency' | 'failures' | 'probes' | 'incidents';
  let missing = $state<Part[]>([]);
  let retry = $state(0);
  let retrying = $state(false);
  // The check/window the current data belongs to, so a refresh (live change,
  // reconnect, retry) can tell itself apart from a genuine (re)load.
  let loadedId: string | null = null;
  let loadedWindow = -1;

  const PART_LABELS: Record<Part, string> = {
    uptime: 'uptime',
    latency: 'response times',
    failures: 'failure details',
    probes: 'recent probes',
    incidents: 'incidents',
  };

  $effect(() => {
    const id = checkId;
    const window = hours;
    // Depend on refreshKey and retry so a live state change, reconnect or
    // retry refetches. Those keep the page up and only move numbers; a change
    // of check or window is a real (re)load and shows the spinner.
    void refreshKey;
    void retry;
    const isRefresh = id === loadedId && window === loadedWindow;
    loadedId = id;
    loadedWindow = window;
    let cancelled = false;
    if (!isRefresh) loading = true;
    const to = Date.now();
    const from = to - window * HOUR_MS;
    // Failures are fetched by status rather than taken from the newest rows: a
    // busy check buries them thousands of results deep.
    const requests = [
      withTimeout(fetchUptime(id, Math.max(1, Math.round(window / 24)), STRIP_SEGMENTS)),
      withTimeout(fetchLatencyWindow(id, from, to, 120)),
      withTimeout(fetchHistory(id, 500, from, to, 'down')),
      withTimeout(fetchHistory(id, PROBES)),
      withTimeout(fetchCheckIncidents(id)),
    ] as const;
    Promise.allSettled(requests).then(([u, s, bad, recent, inc]) => {
      if (cancelled) return;
      const failed: Part[] = [];
      // A failed refresh keeps the figures already on screen; a failed (re)load
      // must not show the previous check's or window's numbers.
      if (u.status === 'fulfilled') uptime = u.value;
      else { failed.push('uptime'); if (!isRefresh) uptime = null; }
      if (s.status === 'fulfilled') series = s.value;
      else { failed.push('latency'); if (!isRefresh) series = null; }
      if (bad.status === 'fulfilled') failures = bad.value.history;
      else { failed.push('failures'); if (!isRefresh) failures = []; }
      if (recent.status === 'fulfilled') history = recent.value.history;
      else { failed.push('probes'); if (!isRefresh) history = []; }
      if (inc.status === 'fulfilled') incidents = inc.value.incidents;
      else { failed.push('incidents'); if (!isRefresh) incidents = []; }
      missing = failed;
      loading = false;
      retrying = false;
    });
    return () => {
      cancelled = true;
    };
  });

  function retryMissing() {
    retrying = true;
    retry += 1;
  }

  const nothingLoaded = $derived(
    missing.length === 5 && !uptime && !series && !history.length && !incidents.length,
  );
  const missingText = $derived(listParts(missing.map((p) => PART_LABELS[p])));

  const rangeLabel = $derived(RANGES.find((r) => r.hours === hours)?.label ?? `${hours}h`);
  /** Attempt counts come from the latency series; without it they are unknown,
   *  not zero. */
  const attemptsKnown = $derived(series !== null);
  const attempts = $derived(series?.overall.attempts ?? 0);
  const failed = $derived(attempts - (series?.overall.up ?? 0));

  /** Squares per row. Fixed rather than "however many fit", so a block of
   *  probes is either whole rows or nothing — a wrapping flex row left a
   *  12-square tail hanging off the bottom. */
  const COLS = 60;
  /** Ceiling per agent, so one chatty agent cannot push the panel metres long. */
  const MAX_PER_AGENT = COLS * 4;
  /** Flat history to slice up. The endpoint serves the newest N across every
   *  agent, so a big fleet gets shorter rows rather than some agents none. */
  const PROBES = COLS * 12;

  /** One labelled block per agent, so ten of them turn one region's outage into
   *  scattered noise instead of a readable page. lib/probeGrid.ts also backs
   *  DayDetailModal's identically-shaped grid over one bucket's exact window. */
  const probeRows = $derived(computeProbeRows(history, COLS, MAX_PER_AGENT));
  const probeCount = $derived(probeRows.reduce((n, r) => n + r.probes.length, 0));

  const stampFmt = new Intl.DateTimeFormat(undefined, {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });

  /** Hovered square, positioned from the square's own box rather than the
   *  pointer: the squares are 11px with gaps, and a pointer-following tooltip
   *  jitters across them. Cleared on the grid's own mouseleave, so crossing a
   *  gap doesn't flicker it. */
  let hovered = $state<{ p: HistoryPoint; x: number; y: number } | null>(null);

  function hoverSquare(e: MouseEvent, p: HistoryPoint) {
    const r = (e.currentTarget as HTMLElement).getBoundingClientRect();
    hovered = { p, x: r.left + r.width / 2, y: r.top };
  }

  function setHours(next: number) {
    if (next === hours) return;
    hours = next;
  }
</script>

<div class="detail-head">
  <button class="link" onclick={onback}><span aria-hidden="true">←</span> {backLabel}</button>
  <div class="title-line">
    <h2 class="mono">{check?.name ?? 'Monitor name unavailable'}</h2>
    {#if check?.type}<span class="kind-pill">{check.type}</span>{/if}
    {#if check}
      <span class="status-chip" style="color:{statusColor(chipStatus)}">
        <span class="chip-dot" style="background:{statusColor(chipStatus)}"></span>
        {stale ? `Last checked ${formatRelativeTime(check.last_check, now)}`
          : fresh === 'aged' ? `${publicStatusLabel(check)} · checked ${formatRelativeTime(check.last_check, now)}`
          : publicStatusLabel(check)}
      </span>
    {/if}
  </div>
  {#if check?.cron || check?.group}
    <p class="probe-line">
      {#if check.cron}<span class="mono">{check.cron}</span>{/if}
      {#if check.group}<span class="dim">{check.cron ? '· ' : ''}{check.group}</span>{/if}
    </p>
  {/if}
</div>

<div class="section-bar">
  <div class="range-switch" role="group" aria-label="Uptime and latency range">
    {#each RANGES as r (r.hours)}
      <button class="range-btn" class:active={hours === r.hours} aria-pressed={hours === r.hours} onclick={() => setHours(r.hours)}>
        {r.label}
      </button>
    {/each}
  </div>
</div>

{#if loading}
  <div class="notice" role="status">Loading history…</div>
{:else if nothingLoaded}
  <div class="public-feed-notice">
    <p role="status">This monitor’s history couldn’t be loaded. Check your connection, then try again.</p>
    <button class="btn" onclick={retryMissing} disabled={retrying}>
      {retrying ? 'Retrying…' : 'Retry'}
    </button>
  </div>
{:else}
  {#if missing.length}
    <div class="public-feed-notice">
      <p role="status">Some of this monitor’s history couldn’t be loaded: {missingText}.</p>
      <button class="btn" onclick={retryMissing} disabled={retrying}>
        {retrying ? 'Retrying…' : 'Retry'}
      </button>
    </div>
  {/if}
  <div class="card">
    <div class="figures">
      <div class="figure" aria-describedby="{noteId}-1">
        <span class="fig-value">
          {uptime?.overall_uptime != null ? `${(uptime.overall_uptime * 100).toFixed(2)}%` : '—'}
        </span>
        <span class="fig-label">uptime ({rangeLabel})<sup class="fn-mark" aria-hidden="true">1</sup></span>
      </div>
      <div class="figure" aria-describedby="{noteId}-2">
        <span class="fig-value">{attemptsKnown ? attempts : '—'}</span>
        <span class="fig-label">attempts<sup class="fn-mark" aria-hidden="true">2</sup></span>
      </div>
      <div class="figure">
        <span class="fig-value" class:bad={failed > 0}>{attemptsKnown ? failed : '—'}</span>
        <span class="fig-label">failed</span>
      </div>
      {#if series}
        {@const band = bandParts(series.overall.min_ms, series.overall.avg_ms, series.overall.max_ms)}
        <div class="figure" aria-describedby="{noteId}-3">
          <span class="fig-value">
            {#if band}
              {#each band as v, i (i)}
                {#if i > 0}<span class="fig-sep">/</span>{/if}{v}
              {/each}<span class="fig-unit">ms</span>
            {:else}
              —
            {/if}
          </span>
          <span class="fig-label">min / avg / max<sup class="fn-mark" aria-hidden="true">3</sup></span>
        </div>
      {/if}
      <div class="figure">
        <span class="fig-value">{formatLatency(check?.latency_ms ?? null)}</span>
        <span class="fig-label">latest</span>
      </div>
    </div>

    {#if uptime}
      <div class="detail-strip">
        <div class="ubars" role="presentation">
          {#each uptime.buckets as b (b.start)}
            <span class="ubar {barColor(b)}" role="presentation"></span>
          {/each}
        </div>
        <div class="strip-labels">
          <span>{rangeLabel} ago</span>
          <span>Now</span>
        </div>
      </div>
    {/if}

    {#if series && series.points.length > 1}
      <LatencyChart points={series.points} label="latency over the selected window" />
    {/if}

    <!-- Footnotes, as in print: the figures stay uncluttered and the
         definitions wait at the foot of the measurements. -->
    <ol class="figure-notes">
      <li id="{noteId}-1"><span class="fn-num" aria-hidden="true">1</span>{UPTIME_DEFINITION}</li>
      <li id="{noteId}-2"><span class="fn-num" aria-hidden="true">2</span>Attempts are individual checks of this monitor in the window, so they can differ from uptime.</li>
      {#if series}
        <li id="{noteId}-3"><span class="fn-num" aria-hidden="true">3</span>Min / avg / max is response time across successful attempts.</li>
      {/if}
    </ol>

    {#if incidents.length}
      <div class="detail-panel">
        <div class="panel-title">Incidents</div>
        <div class="inc-list">
          {#each incidents as i (i.id)}
            <!-- The home page's incident-history row, so an incident reads the
                 same wherever it is listed. -->
            <a class="inc-row" href={`#/incident/${encodeURIComponent(i.id)}`}>
              <span class="inc-dot" style:background={incidentStateColor(i.state)} aria-hidden="true"></span>
              <span class="inc-main">
                <span class="inc-name">{i.title}</span>
                <span class="inc-when">
                  {formatRelativeTime(i.started_at)} ·
                  <span class="inc-state" style:color={i.state === 'resolved' ? null : incidentStateColor(i.state)}>{incidentStateLabel(i.state)}</span>
                </span>
              </span>
              <span class="inc-dur">{formatDuration(i.duration_ms)}</span>
            </a>
          {/each}
        </div>
      </div>
    {/if}

    <div class="detail-panel">
      <div class="panel-title" class:ok={attemptsKnown && failed === 0 && attempts > 0}>
        {#if !attemptsKnown}
          Attempt results unavailable
        {:else if attempts === 0}
          No results yet
        {:else if failed === 0}
          No failures
        {:else}
          {failed} failed {failed === 1 ? 'attempt' : 'attempts'}
        {/if}
      </div>
      {#if !attemptsKnown}
        <p class="dim">Results for this window couldn’t be loaded, so this page can’t say whether any attempts failed.</p>
      {:else if failures.length}
        <div class="fail-list">
          {#each failures.slice(0, 50) as f (`${f.timestamp}-${f.agent_id}`)}
            <div class="fail-row">
              <span class="dim">{formatRelativeTime(f.timestamp)}</span>
              <span class="agent-pill">{f.agent_id}</span>
              <span class="fail-why" title={failureReason(f) ?? ''}>
                {failureReason(f) ?? 'failed'}
              </span>
            </div>
          {/each}
        </div>
        {#if failures.length > 50}
          <p class="panel-note">…and {failures.length - 50} more.</p>
        {/if}
      {:else if failed > 0 && missing.includes('failures')}
        <p class="dim">Details of these failures couldn’t be loaded.</p>
      {:else if failed > 0}
        <p class="dim">Details are outside the retained window.</p>
      {:else if attempts === 0}
        <p class="dim">No probe attempts were recorded in this window.</p>
      {:else}
        <p class="all-clear"><span class="tick"><StatusSymbol kind="ok" /></span> Every attempt in this window passed.</p>
      {/if}
    </div>

    <details class="public-technical">
      <summary>
        <svg class="tech-chevron" width="12" height="12" viewBox="0 0 16 16" fill="none" aria-hidden="true"><path d="m6 3 5 5-5 5" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round"/></svg>
        Technical details — per-agent results and recent probes
      </summary>
    {#if series && series.agents.length}
      <div class="detail-panel">
        <div class="panel-title">By agent</div>
        <div class="agent-grid">
          <div class="agent-head">
            <span>Agent</span><span>Attempts</span><span>Failed</span><span>min / avg / max</span>
          </div>
          {#each series.agents as a (a.agent_id)}
            {@const ab = bandParts(a.min_ms, a.avg_ms, a.max_ms)}
            <div class="agent-row">
              <span class="agent-pill">{a.agent_id}</span>
              <span class="mono">{a.attempts}</span>
              <span class="mono" class:bad={a.attempts - a.up > 0}>{a.attempts - a.up}</span>
              <span class="mono band">
                {#if ab}
                  {#each ab as v, i (i)}
                    {#if i > 0}<span class="fig-sep">/</span>{/if}<span class="band-v">{v}</span>
                  {/each}
                {:else}
                  <span class="dim">—</span>
                {/if}
              </span>
            </div>
          {/each}
        </div>
      </div>
    {/if}

    <div class="detail-panel">
      <div class="panel-title">Recent probes</div>
      {#if probeRows.length}
        <!-- Hover lives on each square but is cleared on the container: a
             per-square mouseleave fires in the gutters and blinks the tooltip. -->
        <div class="sq-rows" role="presentation" onmouseleave={() => (hovered = null)}>
          {#each probeRows as row (row.agent_id)}
            <div class="sq-block">
              <span class="agent-pill">{row.agent_id}</span>
              <div class="sq-grid" style="grid-template-columns: repeat({COLS}, 1fr)">
                {#each row.probes as h (`${h.timestamp}-${h.agent_id}`)}
                  <span
                    class="sq"
                    class:hovered={hovered?.p === h}
                    style="background:{statusColor(h.status)}"
                    role="presentation"
                    onmouseenter={(e) => hoverSquare(e, h)}
                  ></span>
                {/each}
              </div>
            </div>
          {/each}
        </div>
        <p class="panel-note">
          One square per probe, oldest to newest, {COLS} to a row — {probeCount}
          {probeCount === 1 ? 'probe' : 'probes'} across {probeRows.length}
          {probeRows.length === 1 ? 'agent' : 'agents'}, not a fixed span of time. Each agent
          shows its own probes, so a column is not one moment across rows. Hover for the
          timestamp and latency.
        </p>
      {:else if missing.includes('probes')}
        <p class="dim">Recent probes couldn’t be loaded.</p>
      {:else}
        <p class="dim">No attempts recorded.</p>
      {/if}
    </div>
    </details>
  </div>
{/if}

{#if hovered}
  {@const p = hovered.p}
  <!-- Same tooltip as the uptime strip's, so a square and a bar read alike. -->
  <div class="bar-tooltip" style="left:{hovered.x}px; top:{hovered.y}px">
    <div class="tt-date">{stampFmt.format(new Date(p.timestamp))}</div>
    <div class="tt-status {probeTone(p.status)}">{p.status}</div>
    <!-- No agent here: the block this square sits in is already labelled with it. -->
    <div class="tt-detail">{formatLatency(p.latency_ms)}</div>
    {#if failureReason(p)}
      <div class="tt-detail">{failureReason(p)}</div>
    {/if}
  </div>
{/if}

<style>
  .probe-line {
    margin: 0.35rem 0 0;
    font-size: 0.82rem;
    color: var(--text-dim, #7d8590);
    word-break: break-all;
  }
  /* The cron expression is code, so it reads as code. */
  .probe-line .mono {
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  }
  .status-chip {
    display: inline-flex;
    align-items: center;
    gap: 0.3rem;
    font-size: 0.75rem;
    font-weight: 600;
  }
  .chip-dot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
  }

  .detail-strip {
    margin: 1.2rem 0 0.6rem;
  }

  /* Sections inside the card, matching the day-detail panels. */
  .detail-panel {
    margin-top: 1.4rem;
    padding-top: 1.1rem;
    border-top: 1px solid var(--border, #1f262b);
  }
  .panel-title {
    font-size: 0.72rem;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--text-dim, #7d8590);
    margin-bottom: 0.7rem;
  }
  .panel-title.ok {
    color: var(--up, #3fb950);
  }
  .panel-note {
    margin: 0.6rem 0 0;
    font-size: 0.72rem;
    color: var(--text-dim, #7d8590);
  }
  .all-clear {
    display: flex;
    align-items: center;
    gap: 0.4rem;
    margin: 0;
    font-size: 0.82rem;
    color: var(--up, #3fb950);
  }
  .tick {
    font-size: 1rem;
  }

  .fail-list {
    max-height: 280px;
    overflow-y: auto;
    scrollbar-width: thin;
    scrollbar-color: #1f262b transparent;
  }
  .fail-row {
    display: grid;
    grid-template-columns: 7rem auto 1fr;
    gap: 0.6rem;
    align-items: baseline;
    padding: 0.28rem 0 0.28rem 0.5rem;
    margin-bottom: 2px;
    font-size: 0.8rem;
    border-left: 2px solid var(--down, #f85149);
    background: rgba(248, 81, 73, 0.05);
  }
  .fail-why {
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    color: var(--down, #f85149);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .agent-grid {
    display: flex;
    flex-direction: column;
  }
  .agent-head,
  .agent-row {
    display: grid;
    grid-template-columns: 1fr 5rem 4.5rem 8rem;
    gap: 0.5rem;
    align-items: center;
    font-size: 0.8rem;
    padding: 0.35rem 0;
  }
  .agent-head {
    font-size: 0.68rem;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--text-dim, #7d8590);
    border-bottom: 1px solid var(--border, #1f262b);
  }
  .agent-row {
    border-bottom: 1px solid rgba(48, 54, 61, 0.5);
  }
  .agent-row:last-child {
    border-bottom: none;
  }
  .agent-row .bad {
    color: var(--down, #f85149);
    font-weight: 600;
  }
  /* This check's incidents. Each is a link to its public permalink, which is
     where the update timeline lives — the row only carries enough to pick one. */
  .inc-list {
    display: flex;
    flex-direction: column;
  }
  .inc-row {
    display: grid;
    grid-template-columns: 9px minmax(0, 1fr) auto;
    align-items: start;
    column-gap: 12px;
    min-height: 44px;
    padding: 10px 0;
    color: inherit;
    text-decoration: none;
    border-bottom: 1px solid #24394c;
  }
  .inc-row:last-child {
    border-bottom: none;
  }
  .inc-row:hover .inc-name {
    text-decoration: underline;
    text-underline-offset: 3px;
  }
  .inc-row:focus-visible {
    outline: 2px solid #96d1df;
    outline-offset: 2px;
    border-radius: 2px;
  }
  .inc-dot {
    width: 9px;
    height: 9px;
    margin-top: 6px;
    border-radius: 50%;
  }
  .inc-main {
    display: grid;
    gap: 3px;
    min-width: 0;
  }
  /* The title wraps rather than truncating: the end of an incident title is
     often what tells two apart. */
  .inc-name {
    font-size: 0.875rem;
    font-weight: 560;
    line-height: 1.4;
    overflow-wrap: anywhere;
    text-wrap: pretty;
  }
  .inc-when {
    font-size: 0.75rem;
    color: var(--text-dim);
  }
  .inc-state {
    font-weight: 600;
  }
  .inc-dur {
    font-size: 0.8125rem;
    font-weight: 600;
    font-variant-numeric: tabular-nums;
    white-space: nowrap;
  }
  .public-technical summary {
    display: flex;
    align-items: center;
    gap: 0.45rem;
    list-style: none;
  }
  .public-technical summary::-webkit-details-marker {
    display: none;
  }
  .tech-chevron {
    flex: none;
    display: block;
    overflow: visible;
    transform-origin: 50% 50%;
    transition: transform 0.18s cubic-bezier(0.22, 1, 0.36, 1);
  }
  .public-technical[open] .tech-chevron {
    transform: rotate(90deg);
  }
  @media (prefers-reduced-motion: reduce) {
    .tech-chevron { transition: none; }
  }
  .fn-mark {
    margin-left: 0.2em;
    /* Readable at the 12px floor: the mark is how a reader finds the note. */
    font-size: 0.75rem;
    font-weight: 600;
    vertical-align: 0.4em;
    line-height: 0;
    color: #8dd8e9;
    font-variant-numeric: lining-nums;
  }
  .figure-notes {
    list-style: none;
    margin: 1.1rem 0 0;
    padding: 0.7rem 0 0;
    /* A short rule, as over a printed footnote: it marks the notes as the
       foot of the figures, not a new section. */
    background: linear-gradient(var(--border), var(--border)) top left / 3rem 1px no-repeat;
    display: grid;
    gap: 0.3rem;
    max-width: 72ch;
  }
  .figure-notes li {
    display: grid;
    grid-template-columns: 1.1em 1fr;
    font-size: 0.75rem;
    line-height: 1.5;
    color: var(--text-dim);
  }
  .fn-num {
    font-weight: 600;
    font-variant-numeric: tabular-nums;
  }
  /* One labelled block of squares per agent. */
  .sq-rows {
    display: flex;
    flex-direction: column;
    gap: 0.7rem;
  }
  .sq-block {
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    gap: 0.3rem;
  }
  /* A fixed column count with `1fr` tracks, not wrapping flex: every row is
     exactly as wide as the block, so the squares narrow on a small viewport
     rather than reflowing into a short final row. The count comes from `COLS`
     inline, so there is one source of truth for it. */
  .sq-grid {
    display: grid;
    gap: 3px;
    width: 100%;
  }
  .sq {
    /* Square whatever the track width works out to — the Kener proportion,
       held by geometry rather than a hardcoded 11px. */
    aspect-ratio: 1;
    min-width: 0;
    border-radius: 2px;
    cursor: default;
  }
  /* Driven by state, not `:hover`, so the highlight matches whichever square
     the tooltip is describing. */
  .sq.hovered {
    filter: brightness(1.4);
    outline: 1px solid var(--text, #e6edf3);
    outline-offset: 1px;
  }
</style>
