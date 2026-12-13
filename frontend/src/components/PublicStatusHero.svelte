<script lang="ts">
  import type { Check, Incident, SectionRollup } from '../lib/api';
  import { formatRelativeTime } from '../lib/format';
  import { summarizePublicStatus } from '../lib/publicStatus';
  import { sceneForSeason } from '../lib/seasonalScene';
  import { seasonForDate } from '../lib/seasonalAtmosphere';
  import StatusSymbol from './StatusSymbol.svelte';

  let {
    checks, incidents, sections = [], waitingForRegions = false, incidentFeed = 'ready', incidentHistoryCapped = false,
    scene = sceneForSeason(seasonForDate(new Date())),
    now = Date.now(),
  }: {
    checks: Check[];
    incidents: Incident[];
    sections?: SectionRollup[];
    waitingForRegions?: boolean;
    incidentFeed?: 'loading' | 'ready' | 'unavailable';
    incidentHistoryCapped?: boolean;
    /** Seasonal artwork. Public pages always follow the date (auto). */
    scene?: string;
    /** Page clock, so monitors that stop reporting stop counting as healthy. */
    now?: number;
  } = $props();
  const summary = $derived(summarizePublicStatus(checks, incidents, sections, waitingForRegions, now));
  const observedAt = $derived(checks.reduce((latest, check) =>
    check.enabled !== false && Number.isFinite(check.last_check) ? Math.max(latest, check.last_check) : latest, 0));
  const observationsOnly = $derived(summary.tone === 'operational' && (incidentFeed !== 'ready' || incidentHistoryCapped));
  // Monitors look fine but published incidents are unknown: the operator may
  // have posted an outage the probes can't see. Neutral, never green — and
  // never implying an incident exists either.
  const unconfirmed = $derived(observationsOnly && (incidentFeed === 'unavailable' || incidentHistoryCapped));
  const tone = $derived(unconfirmed ? 'unconfirmed' : summary.tone);
  const title = $derived(unconfirmed ? 'Monitors look normal'
    : observationsOnly ? 'Monitors reporting normal operation' : summary.title);
  const detail = $derived(incidentHistoryCapped
    ? `${observationsOnly ? 'Monitor observations look normal.' : summary.detail} Incident history is incomplete, so additional ongoing incidents may be missing.`
    : summary.tone === 'stale' && incidentFeed === 'unavailable'
    ? `${summary.detail} Incident updates couldn’t be loaded either.`
    : !observationsOnly ? summary.detail : unconfirmed
    ? 'Incident updates couldn’t be loaded, so an ongoing incident can’t be ruled out.'
    : 'Checking for published incidents.');
  const symbol = $derived(waitingForRegions ? 'pending'
    : tone === 'operational' ? 'ok'
    : tone === 'unknown' || tone === 'unconfirmed' || tone === 'stale' ? 'unknown' : 'alert');
</script>

<section
  class="public-status-hero"
  class:storm={summary.tone === 'outage' || summary.tone === 'degraded' || summary.tone === 'incident'}
  class:awaiting={waitingForRegions}
  class:has-incident={!waitingForRegions && incidents.some((incident) => incident.state !== 'resolved')}
  data-health={tone}
  style:--scene={'url("' + scene + '")'}
  aria-label="Current service status"
>
  <div class="public-hero-scene" aria-hidden="true"></div>
  <div class="public-hero-content">
    <div class="public-state-banner {tone}" role="status">
      <div class="public-state-symbol" aria-hidden="true">
        <StatusSymbol kind={symbol} />
      </div>
      <div class="public-state-copy">
        <div class="public-state-heading">
          <h1>{title}</h1>
        </div>
        <p>{detail}</p>
        {#if observedAt > 0}<p class="public-state-time">Newest observation among monitors shown: {formatRelativeTime(observedAt, now)}</p>{/if}
      </div>
    </div>
  </div>
</section>
