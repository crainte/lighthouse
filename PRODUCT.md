# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

Design first for individuals and small teams who self-host Lighthouse in standalone mode to monitor a handful of services. They need to set up checks, notice when services stop working, and communicate outages without maintaining a separate status-page tool.

Service users are the audience for the public status page. They need to know whether the service they use is affected and find the latest published incident update without understanding the monitoring setup or signing in.

## Product Purpose

Lighthouse monitors service availability and gives operators a way to publish status and incident updates. The public status page is the product priority: it succeeds when a visitor can tell what is affected and what has been communicated about it. Lightkeeper, the embedded management UI, supports that job by letting operators set up monitoring, investigate failures, and manage incidents.

## Positioning

Start with one self-hosted process and no mandatory external service. Grow into distributed probes, regional evaluation, and a global rollup without replacing the monitoring and status product. The same Rust binary runs a standalone node, an agent, a regional coordinator, or a global coordinator; regional storage is embedded DuckDB.

## Operating Context

- Standalone runs a coordinator and a local agent together. Operators create checks in Lightkeeper or through the admin API.
- Larger deployments place agents in zones and regions. Regional coordinators evaluate results and own raw data; the global tier aggregates regional state and routes drill-downs to the owning region.
- The unauthenticated public status view shows service status, history, and published incidents. Operator views provide the diagnostic detail and controls behind that public view.

## Capabilities and Constraints

- Active service probes, inbound heartbeat checks, and OpenMetrics checks; optional Lua evaluation and rules for where checks run.
- Uptime history and latency, regional health rollups, alerts, maintenance windows, incident management, and notifications.
- A failed probe, an alert, and a published incident are not interchangeable. Lighthouse supports delayed publication; operator diagnostics are not automatically public updates.
- Lighthouse is pre-1.0. Do not promise in-place database migrations or stable wire formats.

## Brand Commitments

- **Lighthouse** is the monitoring product. **Lightkeeper** is its embedded web UI.

## Evidence on Hand

- [README.md](README.md) documents current capabilities, deployment modes, and limitations.
- [SCALING.md](SCALING.md) records measured capacity and known bottlenecks; use it rather than generalizing scale claims.
- [The frontend](frontend/src/) contains the implemented public status views and Lightkeeper console, plus [existing lighthouse artwork](frontend/src/assets/).

## Product Principles

1. Put public outage communication first. Make affected services and published updates easy to find without exposing the operator’s workbench.
2. Keep standalone useful on its own. Monitoring a handful of services should not require learning the regional topology.
3. Reveal regional detail when it helps explain a failure. Keep the path from an overall state to regional and probe evidence available without making every user navigate it.
4. Be explicit about what is known. Distinguish observed availability, planned maintenance, and public incident updates rather than implying they mean the same thing.
