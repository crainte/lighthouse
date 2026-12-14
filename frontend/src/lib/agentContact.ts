import type { Agent } from './api';
import { formatRelativeTime } from './format';

export function agentContactLabel(agent: Agent): string {
  switch (agent.embedded_contact) {
    case 'pending': return 'Awaiting first assignment refresh';
    case 'failed': return 'Assignment refresh failed';
    case 'stale': return 'Assignment contact stale';
    default: return agent.retired ? 'Retired' : agent.status === 'up' ? 'Reporting' : 'Silent';
  }
}

export function agentLastSeen(agent: Agent): string {
  return agent.last_seen === null ? 'No successful contact yet' : formatRelativeTime(agent.last_seen);
}

export function agentLastSeenTitle(agent: Agent): string | undefined {
  return agent.last_seen === null ? undefined : new Date(agent.last_seen).toLocaleString();
}
