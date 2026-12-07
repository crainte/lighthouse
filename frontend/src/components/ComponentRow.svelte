<script lang="ts">
  import type { Check, Incident, UptimeResponse, UptimeBucket, LatencyPoint } from '../lib/api';
  import {
    formatUptime,
    formatLatency,
    barColor,
    statusColor,
    dayStatusText,
    failureReason,
    formatRelativeTime,
  } from '../lib/format';
  import { freshness } from '../lib/freshness';
  import { publicStatusLabel } from '../lib/publicStatus';
  import LatencyChart from './LatencyChart.svelte';

  let {
    check,
    uptime,
    sparkline,
    incident,
    onselect,
    onbarclick,
    now = Date.now(),
  }: {
    check: Check;
    uptime: UptimeResponse | undefined;
    sparkline: LatencyPoint[] | null;
    /** The open incident this monitor is caught in, if any. Informational: the
     *  monitor name opens the check's detail page, where the incident
     *  is a link to its updates. */
    incident?: Incident | null;
    onselect: (id: string) => void;
    onbarclick?: (id: string, b: UptimeBucket) => void;
    /** Wall clock, ticked by the page, so a monitor that stops reporting is
     *  noticed without a reload. */
    now?: number;
  } = $props();

  const placeholders = Array.from({ length: 90 }, (_, i) => i);
  const paused = $derived(check.enabled === false);
  // Its last status is no longer current: say when it was last seen instead
  // of presenting an old "Operational" as live.
  const fresh = $derived(freshness(check, now));
  const stale = $derived(fresh === 'stale');
  // No readable schedule: never called stale, but an old observation still
  // says how old it is, in place of a latency figure from that time.
  const aged = $derived(fresh === 'aged');
  const rowStatus = $derived(paused || stale ? 'unknown' : check.status);
  const buckets = $derived(uptime?.buckets ?? []);
  // Roving tab stop: the strip is one Tab stop, arrows move between segments.
  // Starts on the newest segment.
  let focusIndex = $state<number | null>(null);
  const tabIndex = $derived(Math.min(focusIndex ?? buckets.length - 1, buckets.length - 1));

  const statusLabel = $derived(publicStatusLabel(check));

  // Why the latest attempt failed, shown under the header when there is one.
  const reason = $derived(paused ? null : failureReason(check));

  const dateFmt = new Intl.DateTimeFormat(undefined, {
    month: 'short',
    day: 'numeric',
    year: 'numeric',
  });

  const timeFmt = new Intl.DateTimeFormat(undefined, {
    hour: '2-digit',
    minute: '2-digit',
  });


  const dateTimeFmt = new Intl.DateTimeFormat(undefined, {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
  });

  const DAY_MS = 86_400_000;

  function segLabel(b: UptimeBucket): string {
    const width = b.end - b.start;
    if (width >= DAY_MS) return dateFmt.format(new Date(b.start));
    // Sub-day segment: show the span it covers.
    const start = new Date(b.start);
    const end = new Date(b.end);
    return `${dateTimeFmt.format(start)} – ${start.toDateString() === end.toDateString() ? timeFmt.format(end) : dateTimeFmt.format(end)}`;
  }

  // Hovered-bar tooltip state for the 90-day uptime strip (follows the pointer).
  // `hint` adds a how-to line: arrow keys on keyboard focus, lift-to-open while
  // scrubbing by touch.
  let tip = $state<{ b: UptimeBucket; x: number; y: number; hint?: 'keys' | 'scrub' } | null>(null);
  const hintId = $props.id();

  // Touch scrub. At phone widths a segment is ~2.5px wide, too narrow to aim a
  // finger at, so a press can slide along the strip with the tooltip showing
  // which window is under it, and lifting opens that window. Sliding far off
  // the strip cancels; a vertical swipe is left to the browser (touch-action:
  // pan-y) and scrolls the page.
  let scrub: { id: number; strip: HTMLElement } | null = null;
  let scrubbed: UptimeBucket | null = null;
  let suppressClickUntil = 0;
  const SCRUB_CANCEL_PX = 48;

  function scrubTip(e: PointerEvent, strip: HTMLElement) {
    const rect = strip.getBoundingClientRect();
    // Clamp to the strip so a slide past either end holds the end segment.
    const x = Math.max(rect.left, Math.min(rect.right - 0.5, e.clientX));
    const b = bucketAt({ clientX: x } as MouseEvent, strip);
    scrubbed = b;
    // Sit above the strip, not under the finger, and centre on the segment.
    tip = b ? { b, x: tipX(x), y: rect.top - 28, hint: 'scrub' } : null;
  }

  function scrubStart(e: PointerEvent) {
    if (e.pointerType === 'mouse' || !e.isPrimary) return;
    const strip = e.currentTarget as HTMLElement;
    scrub = { id: e.pointerId, strip };
    strip.setPointerCapture?.(e.pointerId);
    scrubTip(e, strip);
  }

  function scrubMove(e: PointerEvent) {
    if (!scrub || e.pointerId !== scrub.id) return;
    const rect = scrub.strip.getBoundingClientRect();
    if (e.clientY < rect.top - SCRUB_CANCEL_PX || e.clientY > rect.bottom + SCRUB_CANCEL_PX) {
      scrubEnd(e, false);
      return;
    }
    scrubTip(e, scrub.strip);
  }

  function scrubEnd(e: PointerEvent, open: boolean) {
    if (!scrub || e.pointerId !== scrub.id) return;
    scrub.strip.releasePointerCapture?.(e.pointerId);
    scrub = null;
    const b = scrubbed;
    scrubbed = null;
    tip = null;
    // The compatibility click that follows a touch would land on whatever is
    // now under the finger — the dialog's backdrop, closing it at once. The
    // scrub already chose, so touchend cancels that click.
    suppressClickUntil = performance.now() + 600;
    endedScrub = true;
    if (open && b) onbarclick?.(check.check_id, b);
  }

  let endedScrub = false;
  function scrubTouchEnd(e: TouchEvent) {
    if (!endedScrub) return;
    endedScrub = false;
    if (e.cancelable) e.preventDefault();
  }

  // Which bucket sits under the pointer, from its x offset in the strip.
  // Bars are equal-width flex items, so a simple ratio maps cleanly.
  function bucketAt(e: MouseEvent, strip = e.currentTarget as HTMLElement): UptimeBucket | null {
    if (!buckets.length) return null;
    const rect = strip.getBoundingClientRect();
    const ratio = (e.clientX - rect.left) / rect.width;
    const i = Math.floor(ratio * buckets.length);
    return buckets[Math.max(0, Math.min(buckets.length - 1, i))] ?? null;
  }

  // The tooltip centres on x. It is sized to its content (see .bar-tooltip),
  // then shifted just far enough to stay inside the viewport, using its measured
  // width: a fixed-position box with `left` set otherwise shrinks to the space
  // right of that point and wraps the date long before it reaches the edge.
  const TIP_MARGIN = 8;
  let tipWidth = $state(0);
  function tipLeft(x: number): number {
    const half = (tipWidth || 208) / 2 + TIP_MARGIN;
    return Math.max(half, Math.min(window.innerWidth - half, x));
  }
  function tipX(x: number): number {
    return x;
  }

  function onStripMove(e: MouseEvent) {
    const b = bucketAt(e);
    tip = b ? { b, x: tipX(e.clientX), y: e.clientY } : null;
  }

  function previewSegment(e: PointerEvent) {
    if (e.pointerType !== 'mouse') return;
    onStripMove(e);
  }

  // Clicks in the 1-2px gaps between segments land on the strip itself; map
  // them to the nearest segment so a sweep never falls through.
  function stripGapClicked(e: MouseEvent) {
    if (e.target !== e.currentTarget || performance.now() < suppressClickUntil) return;
    const b = bucketAt(e);
    if (b) openSegment(b);
  }

  function openSegment(b: UptimeBucket) {
    if (performance.now() < suppressClickUntil) return;
    tip = null;
    onbarclick?.(check.check_id, b);
  }

  function focusSegment(e: FocusEvent, i: number) {
    focusIndex = i;
    const rect = (e.currentTarget as HTMLElement).getBoundingClientRect();
    tip = { b: buckets[i], x: tipX(rect.left + rect.width / 2), y: rect.top, hint: 'keys' };
  }

  function segmentKey(e: KeyboardEvent, i: number) {
    const last = buckets.length - 1;
    const next = e.key === 'ArrowRight' ? i + 1 : e.key === 'ArrowLeft' ? i - 1
      : e.key === 'Home' ? 0 : e.key === 'End' ? last : null;
    if (next === null) return;
    e.preventDefault();
    const target = Math.max(0, Math.min(last, next));
    const strip = (e.currentTarget as HTMLElement).parentElement;
    (strip?.children[target] as HTMLElement | undefined)?.focus();
  }

</script>

  <div class="public-service-row" data-status={rowStatus} class:stale>
    <button type="button" class="public-service-detail" onclick={() => onselect(check.check_id)}>
      <span class="public-service-name">
        <span class="public-service-dot" style:background={statusColor(rowStatus)} aria-hidden="true"></span>
        <span><strong>{check.name}</strong><small>{check.group ?? check.type?.toUpperCase() ?? 'Service monitor'}</small></span>
      </span>
      <span class="public-service-stats">
        <strong>{paused ? '—' : formatUptime(uptime?.overall_uptime ?? null)}</strong>
        <small>{paused
          ? 'Paused · Monitoring disabled'
          : stale
            ? `Last checked ${formatRelativeTime(check.last_check, now)}`
            : aged
              ? `${statusLabel} · checked ${formatRelativeTime(check.last_check, now)}`
              : `${statusLabel} · ${formatLatency(check.latency_ms).replace(" ", "\u00a0")}`}</small>
      </span>
      <svg class="public-service-chevron" width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true"><path d="m6 3 5 5-5 5" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/></svg>
    </button>
    <div class="public-service-history">
      {#if buckets.length && onbarclick}
        <!-- Each segment is its own button that opens that window's details.
             Hover is tracked on the strip, not per segment, so the gaps between
             segments don't make the tooltip flicker. -->
        <!-- The strip's click only catches the gaps between segments; every
             segment is itself a keyboard-reachable button. -->
        <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_noninteractive_element_interactions -->
        <div class="ubars" role="group" aria-label={`Uptime history for ${check.name}`}
          aria-describedby={hintId}
          onpointerdown={scrubStart}
          onpointermove={(e) => (scrub ? scrubMove(e) : previewSegment(e))}
          onpointerup={(e) => scrubEnd(e, true)}
          onpointercancel={(e) => scrubEnd(e, false)}
          ontouchend={scrubTouchEnd}
          onpointerleave={(e) => { if (e.pointerType === 'mouse') tip = null; }}
          onclick={stripGapClicked}>
          {#each buckets as b, i (b.start)}
            <button type="button" class="ubar {barColor(b)}" class:hovered={tip?.b === b}
              tabindex={i === tabIndex ? 0 : -1} aria-haspopup="dialog"
              aria-label={`${segLabel(b)}: ${dayStatusText(b)}`}
              onclick={() => openSegment(b)} onfocus={(e) => focusSegment(e, i)} onblur={() => (tip = null)}
              onkeydown={(e) => segmentKey(e, i)}></button>
          {/each}
        </div>
        <span id={hintId} class="visually-hidden">Left and right arrow keys move between time windows. Enter opens a window's details.</span>
      {:else}
        <span class="ubars" aria-hidden="true">
          {#if buckets.length}
            {#each buckets as b (b.start)}<span class="ubar {barColor(b)}"></span>{/each}
          {:else}
            {#each placeholders as i (i)}<span class="ubar nodata"></span>{/each}
          {/if}
        </span>
      {/if}
      {#if reason}<small class="public-service-reason" title={reason}>{reason}</small>{/if}
      {#if incident}<small class="public-service-incident">Incident: {incident.title}</small>{/if}
    </div>
    {#if check.latency_graph && sparkline && sparkline.length > 1}
      <div class="public-service-latency">
        <LatencyChart points={sparkline} label={`Latency history for ${check.name}`} />
      </div>
    {/if}
  </div>

{#if tip}
  <div class="bar-tooltip" bind:offsetWidth={tipWidth} style="left:{tipLeft(tip.x)}px; top:{tip.y}px">
    <div class="tt-date">{segLabel(tip.b)}</div>
    <div class="tt-status {barColor(tip.b)}">{dayStatusText(tip.b)}</div>
    {#if tip.b.total > 0}
      <div class="tt-detail">{tip.b.up}/{tip.b.total} checks passed</div>
    {/if}
    {#if tip.hint === 'keys'}
      <div class="tt-hint" aria-hidden="true">← → move · Enter opens details</div>
    {:else if tip.hint === 'scrub'}
      <div class="tt-hint" aria-hidden="true">Lift to open · slide away to cancel</div>
    {/if}
  </div>
{/if}
