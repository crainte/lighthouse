<script lang="ts">
  import { fetchIncident, type Incident } from '../lib/api';
  import { formatRelativeTime } from '../lib/format';
  import { hashForIncident } from '../lib/router';
  import { checkNameMap, publicCheckLabel } from '../lib/incident';
  import { incidentStateLabel } from '../lib/publicStatus';

  let {
    incident,
    otherIncidents = [],
    checks,
    onOpen,
  }: {
    incident: Incident;
    otherIncidents?: Incident[];
    checks: { check_id: string; name: string }[];
    onOpen: (id: string) => void;
  } = $props();

  let detail = $state<Incident | null>(null);
  let loading = $state(true);
  let error = $state(false);

  // Fetch the public narrative, not just the summary row. A websocket-updated
  // incident object also triggers refetching updated messages.
  $effect(() => {
    const current = incident;
    let cancelled = false;
    detail = null;
    loading = true;
    error = false;
    fetchIncident(current.id)
      .then((response) => { if (!cancelled) detail = response.incident; })
      .catch(() => { if (!cancelled) error = true; })
      .finally(() => { if (!cancelled) loading = false; });
    return () => { cancelled = true; };
  });

  const latest = $derived(detail?.updates?.at(-1));

  function followIncident(event: MouseEvent, id: string) {
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    onOpen(id);
  }
  const names = $derived(checkNameMap(checks));
</script>

<section class="public-incident-panel" aria-label="Active incident updates">
  <header class="public-incident-head">
    <h2 dir="auto">{incident.title}</h2>
    <p>Started {formatRelativeTime(incident.started_at)} · <span class="public-incident-state">{incidentStateLabel(incident.state)}</span></p>
  </header>

  {#if incident.checks.length}
    <div class="public-affected">
      <strong>Affected monitors</strong>
      <div>{#each incident.checks as check (check.check_id)}<span dir="auto">{publicCheckLabel(names, check.check_id)}</span>{/each}</div>
    </div>
  {:else}
    <p class="public-muted">Affected monitors have not been specified for this incident.</p>
  {/if}

  <div class="public-incident-update">
    <div class="public-update-heading">
      <h3>Latest update</h3>
      {#if latest}
        <time datetime={new Date(latest.created_at).toISOString()}>{formatRelativeTime(latest.created_at)}</time>
      {/if}
    </div>
    {#if loading}
      <p>Loading published updates…</p>
    {:else if error}
      <p>Incident updates are temporarily unavailable. Open the incident to retry.</p>
    {:else if !latest}
      <p>No incident updates have been published yet.</p>
    {:else}
      <p class="public-update-body" dir="auto">{latest.body || 'Automatic state change'}</p>
      {#if latest.author === null && latest.body}<small>Automatic update</small>{/if}
    {/if}
    <a class="public-text-link" href={hashForIncident(incident.id)} onclick={(event) => followIncident(event, incident.id)}>
      Full incident <span aria-hidden="true">→</span>
    </a>
  </div>

  {#if otherIncidents.length}
    <div class="public-other-incidents">
      <h3>Other active incidents</h3>
      <ul>
        {#each otherIncidents as other (other.id)}
          <li>
            <a class="public-text-link" href={hashForIncident(other.id)} onclick={(event) => followIncident(event, other.id)}>{other.title}</a>
            <span class="public-incident-state">{incidentStateLabel(other.state)}</span>
          </li>
        {/each}
      </ul>
    </div>
  {/if}
</section>
