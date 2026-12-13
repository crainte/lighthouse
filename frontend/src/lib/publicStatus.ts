import type { Check, Incident, IncidentState, SectionRollup } from './api';
import { freshness } from './freshness';

export type PublicStatusTone = 'operational' | 'degraded' | 'outage' | 'incident' | 'unknown' | 'stale';
export interface PublicStatusSummary {
  tone: PublicStatusTone;
  title: string;
  detail: string;
  activeIncidentCount: number;
}

/** A published incident takes precedence over a healthy check list.
 * Unknown observations never become an invented "all clear".
 * The headline describes service health without substituting an incident title.
 * The caller must supply its actual public incident list and check page.
 * With `now`, a monitor whose schedule says it should have reported and hasn't
 * no longer counts as confirmed healthy: its last status is only last known.
 */
export function summarizePublicStatus(
  checks: Array<Pick<Check, 'status' | 'enabled'> & Partial<Pick<Check, 'last_check' | 'cron' | 'group'>>>,
  incidents: Incident[],
  sections: Array<Pick<SectionRollup, 'status'> & { name?: string; paused?: number; checks?: number }> = [],
  waitingForRegions = false,
  now?: number,
): PublicStatusSummary {
  // No region has published an observation. Even a healthy global control
  // plane cannot assert that monitored services are operational in this state.
  if (waitingForRegions) {
    return {
      tone: 'unknown',
      title: 'Waiting for regional reports',
      detail: 'The global control plane is online, but no regional coordinators are reporting yet. Service health is not available until a region connects.',
      activeIncidentCount: 0,
    };
  }
  const activeIncidentCount = incidents.filter((incident) => incident.state !== 'resolved').length;
  // Public pagination can put entire sections behind a tile. Consult the
  // coordinator's published rollup rather than claiming all-clear from only
  // the visible page of monitors.
  const activeChecks = checks.filter((check) => check.enabled !== false);
  // A section whose members are all paused publishes no live health; its
  // Unknown rollup must not be read as a missing observation.
  const liveSections = sections.filter(
    (section) => !(section.paused && section.paused === (section.checks ?? 0) && (section.checks ?? 0) > 0),
  );
  const isQuiet = (check: typeof activeChecks[number]) => now !== undefined &&
    freshness({ enabled: check.enabled, last_check: check.last_check ?? Number.NaN, cron: check.cron }, now) === 'stale';
  const quietChecks = activeChecks.filter(isQuiet);
  const currentChecks = activeChecks.filter((check) => !isQuiet(check));
  // Section rollups have no observation timestamps. When a clock is supplied,
  // they cannot independently confirm current health; visible checks can.
  const sectionsDown = now === undefined && liveSections.some((section) => section.status === 'down');
  const sectionsDegraded = now === undefined && liveSections.some((section) => section.status === 'degraded');
  const sectionsUnknown = liveSections.some((section) => section.status === 'unknown');
  const unseenSections = liveSections.filter((section) =>
    (section.checks ?? 0) > checks.filter((check) => section.name !== undefined && check.group === section.name).length,
  );
  const unconfirmedSectionFailure = now !== undefined && unseenSections.some((section) => section.status === 'down' || section.status === 'degraded');
  const unconfirmedSectionHealth = now !== undefined && unseenSections.some((section) => section.status === 'up');
  const states = [...currentChecks.map((check) => check.status), ...(now === undefined ? liveSections.map((section) => section.status) : [])];
  const down = currentChecks.filter((check) => check.status === 'down').length;
  const degraded = currentChecks.filter((check) => check.status === 'degraded').length;
  const incidentLabel = activeIncidentCount === 1 ? '1 active incident' : `${activeIncidentCount} active incidents`;
  if (down || sectionsDown) {
    const observedImpact = sectionsDown ? 'At least one service section is down.' : `${down} ${down === 1 ? 'monitor is' : 'monitors are'} down.`;
    return {
      tone: 'outage',
      title: quietChecks.length === 0 && states.every((status) => status === 'down') ? 'Major service outage' : 'Partial service outage',
      detail: activeIncidentCount ? incidentLabel : `${observedImpact} An incident update may not have been published yet.`,
      activeIncidentCount,
    };
  }
  if (degraded || sectionsDegraded) {
    const observedImpact = sectionsDegraded ? 'At least one service section is degraded.' : `${degraded} ${degraded === 1 ? 'monitor is' : 'monitors are'} degraded.`;
    return {
      tone: 'degraded', title: 'Degraded service performance',
      detail: activeIncidentCount ? incidentLabel : observedImpact,
      activeIncidentCount,
    };
  }
  if (activeIncidentCount) return {
    tone: 'incident', title: activeIncidentCount === 1 ? 'Active incident' : incidentLabel,
    detail: 'See the latest published update below.', activeIncidentCount,
  };
  if (activeChecks.length === 0 && liveSections.length === 0) return {
    tone: 'unknown', title: 'No status data available',
    detail: 'No monitor observations are available on this page yet.', activeIncidentCount,
  };
  const unknown = currentChecks.filter((check) => check.status === 'unknown').length;
  const quietFailures = quietChecks.filter((check) => check.status === 'down' || check.status === 'degraded').length;
  const quietUnknown = quietChecks.filter((check) => check.status === 'unknown').length;
  if (unknown || sectionsUnknown || quietFailures || quietUnknown || unconfirmedSectionFailure) return {
    tone: 'unknown', title: 'Some service status is unknown',
    detail: quietFailures || unconfirmedSectionFailure
      ? 'A previously reported failure may be out of date, so current service health can’t be confirmed. Check incident updates for more information.'
      : sectionsUnknown ? 'At least one service section has unknown status. This is not automatically an outage.' : `${unknown + quietUnknown} ${unknown + quietUnknown === 1 ? 'monitor has' : 'monitors have'} no known observation. This is not automatically an outage.`,
    activeIncidentCount,
  };
  if (unconfirmedSectionHealth) return {
    tone: 'stale', title: 'Last known: operational',
    detail: 'Some service sections have no observation timestamps, so current health can’t be confirmed.',
    activeIncidentCount,
  };
  const quiet = quietChecks.length;
  // A rollup only adds evidence when it covers monitors this page doesn't show.
  if (quiet && quiet === activeChecks.length && unseenSections.length === 0) return {
    tone: 'stale', title: 'Last known: operational',
    detail: 'No monitor has reported on schedule recently, so current health can’t be confirmed. This isn’t automatically an outage.',
    activeIncidentCount,
  };
  if (quiet) return {
    tone: 'operational', title: 'All systems operational',
    detail: `No active incidents · ${quiet} ${quiet === 1 ? 'monitor hasn’t' : 'monitors haven’t'} reported on schedule; the rest are operational.`,
    activeIncidentCount,
  };
  return {
    tone: 'operational', title: 'All systems operational',
    detail: 'No active incidents · All active monitors are reporting operational.', activeIncidentCount,
  };
}

/** One public word for a monitor's current state, wherever it is shown. */
export function publicStatusLabel(check: Pick<Check, 'status' | 'enabled'>): string {
  if (check.enabled === false) return 'Paused';
  switch (check.status) {
    case 'up': return 'Operational';
    case 'degraded': return 'Degraded';
    case 'down': return 'Down';
    default: return 'Unknown';
  }
}

/** Display text for an incident state. Written out rather than CSS-capitalised
 *  so screen readers get the same word sighted visitors see. */
export function incidentStateLabel(state: IncidentState): string {
  return state.charAt(0).toUpperCase() + state.slice(1);
}

/** What every public uptime figure means. Matches the backend: the share of
 *  time spent up out of the time the status was known — not a count of
 *  successful attempts, which is why the two can differ. */
export const UPTIME_DEFINITION =
  'Uptime is the share of this window the monitor was up, out of the time its status was known.';
