<script lang="ts">
  import type { Snippet } from 'svelte';
  import ConsoleIcon from './ConsoleIcon.svelte';
  import { sceneForSeason } from '../lib/seasonalScene';
  import type { Season } from '../lib/seasonalAtmosphere';
  import { AdminError } from '../lib/admin/client';
  import { fetchCluster } from '../lib/admin/cluster';

  type NavPanel = { id: string; label: string; group: string };

  let {
    panels,
    active,
    title,
    incidentCount,
    incidentsUnacknowledged,
    wsStatus,
    nodeMode,
    authenticated,
    overview,
    season = null,
    onSelect,
    onHome,
    onSignOut,
    onExpired,
    children,
  }: {
    panels: readonly NavPanel[];
    active: string;
    title: string;
    incidentCount: number;
    incidentsUnacknowledged: number;
    wsStatus: string;
    nodeMode: string;
    authenticated: boolean;
    overview: boolean;
    season?: Season | null;
    onSelect: (id: string) => void;
    onHome: () => void;
    onSignOut: () => void;
    onExpired: () => void;
    children: Snippet;
  } = $props();

  let menu = $state<HTMLDialogElement | null>(null);
  let nodeId = $state<string | null>(null);
  let nodeStatus = $state<'loading' | 'ready' | 'error'>('loading');
  let nodeError = $state<'unavailable' | 'timeout' | 'unauthorized' | 'forbidden'>('unavailable');
  let identityAttempt = $state(0);
  let content = $state<HTMLElement | null>(null);
  const nodeErrorMessages = {
    unavailable: 'Node identity unavailable.',
    timeout: 'Node identity timed out.',
    unauthorized: 'Session expired.',
    forbidden: 'Node identity access denied.',
  };

  $effect(() => {
    // Session/mode changes invalidate identity; retry is explicit, never a loop.
    const attempt = identityAttempt;
    nodeId = null;
    nodeStatus = 'loading';
    if (!authenticated || !nodeMode) return;
    const controller = new AbortController();
    let disposed = false;
    const timeout = setTimeout(() => {
      nodeError = 'timeout';
      nodeStatus = 'error';
      controller.abort();
    }, 10_000);
    fetchCluster(controller.signal)
      .then((cluster) => {
        if (disposed || controller.signal.aborted || attempt !== identityAttempt) return;
        const id = cluster?.self?.node_id;
        if (typeof id !== 'string' || !id.trim()) throw new Error('Missing node identity');
        nodeId = id;
        nodeStatus = 'ready';
      })
      .catch((error: unknown) => {
        if (disposed || controller.signal.aborted) return;
        nodeError = error instanceof AdminError && error.status === 401 ? 'unauthorized'
          : error instanceof AdminError && error.status === 403 ? 'forbidden' : 'unavailable';
        nodeStatus = 'error';
      })
      .finally(() => clearTimeout(timeout));
    return () => {
      disposed = true;
      clearTimeout(timeout);
      controller.abort();
    };
  });
  let menuButton = $state<HTMLButtonElement | null>(null);
  let restoreMenuFocus = true;

  const liveLabel = $derived(
    wsStatus === 'open' ? 'Live updates connected' : wsStatus === 'connecting' ? 'Connecting to live updates' : 'Live updates disconnected',
  );
  const liveTone = $derived(wsStatus === 'open' ? 'good' : wsStatus === 'connecting' ? 'warn' : 'bad');
  const modeLabel = $derived(nodeMode === 'global' ? 'Global' : 'Coordinator');
  const sidebarScene = $derived(sceneForSeason(season));

  function skipToContent(event: MouseEvent) {
    // #main alone would replace the app's hash route.
    event.preventDefault();
    content?.focus({ preventScroll: true });
    content?.scrollIntoView({ block: 'start', behavior: 'instant' });
  }

  function recoverNodeIdentity() {
    if (nodeError === 'unauthorized') {
      if (menu?.open) restoreMenuFocus = false;
      closeMenu();
      onExpired();
    } else {
      identityAttempt += 1;
    }
  }

  function choose(id: string) {
    menu?.close();
    onSelect(id);
  }

  function openMenu() {
    menu?.showModal();
  }

  function closeMenu() {
    if (menu?.open) menu.close();
  }

  function menuClosed() {
    if (restoreMenuFocus) menuButton?.focus();
    restoreMenuFocus = true;
  }

  function startsGroup(index: number) {
    const group = panels[index].group;
    return group !== '' && (index === 0 || panels[index - 1].group !== group);
  }
</script>

{#snippet navigation(mobile: boolean)}
  {#each panels as panel, index (panel.id)}
    {#if startsGroup(index)}<div class="nav-section">{panel.group}</div>{/if}
    <button
      class="nav-item"
      class:active={active === panel.id}
      aria-current={active === panel.id ? 'page' : undefined}
      onclick={() => (mobile ? choose(panel.id) : onSelect(panel.id))}
    >
      <ConsoleIcon name={panel.id} />
      <span class="nav-label">
        <span class="nav-label-row">
          {panel.label}
          {#if panel.id === 'incidents' && incidentCount > 0}
            <span class="count-badge" class:quiet={incidentsUnacknowledged === 0}>At least {incidentCount} open</span>
          {/if}
        </span>
        {#if panel.id === 'incidents' && incidentsUnacknowledged > 0}
          <span class="incident-summary bad">At least {incidentsUnacknowledged} unacknowledged</span>
        {/if}
      </span>
    </button>
  {/each}
{/snippet}

{#snippet nodeIdentity()}
  {#if authenticated}
    <div class="node-context" role="group" aria-label="Current node">
      <div class="node-status" role="status">
        {#if nodeStatus === 'ready'}
          <bdi class="mono-text node-id" title={nodeId ?? undefined}>{nodeId}</bdi>
        {:else if nodeStatus === 'loading'}
          <span>Loading node identity…</span>
        {:else}
          <span class="warn">{nodeErrorMessages[nodeError]}</span>
        {/if}
      </div>
      <span class="quiet">{modeLabel}</span>
      {#if nodeStatus === 'error'}
        <button class="identity-retry" onclick={recoverNodeIdentity}>{nodeError === 'unauthorized' ? 'Sign in again' : 'Retry node lookup'}</button>
      {/if}
    </div>
  {/if}
{/snippet}

<div class="console">
  <a class="skip-link" href="#main" onclick={skipToContent}>Skip to main content</a>
  <aside class="sidebar" aria-label="Console navigation">
    <!-- Ambient artwork only. The brand, links and status footer remain above
         the image layer with solid contrast, even in seasonal modes. -->
    <div class="sidebar-art" aria-hidden="true" style:background-image={`url("${sidebarScene}")`}></div>
    <div class="brand">
      <svg class="brand-mark" viewBox="0 0 32 40" fill="none" aria-hidden="true">
        <path d="m10 35 3-23h6l3 23M8 35h16M11 12h10M12 7h8l-4-5ZM13 7v5m6-5v5" stroke="currentColor" stroke-width="1.5" />
        <path d="m15 16-1 15h4l-1-15" fill="currentColor" opacity=".3" />
      </svg>
      <div><strong>Lightkeeper</strong><small>LIGHTHOUSE CONSOLE</small></div>
    </div>
    <nav class="nav-scroll" aria-label="Main">
      {#if authenticated}{@render navigation(false)}{/if}
    </nav>
    <div class="nav-footer">
      {@render nodeIdentity()}
      <button class="nav-item" onclick={onHome}><ConsoleIcon name="arrow" />Public status page</button>
      {#if authenticated}
        <div class="account">
          <span class="avatar">OP</span><span class="account-label"><span>Operator</span><span class="quiet tiny">admin</span></span>
          <button onclick={onSignOut} aria-label="Log out" title="Log out"><ConsoleIcon name="logout" /></button>
        </div>
      {/if}
    </div>
  </aside>

  <div class="workspace">
    <header class="topbar">
      <div class="crumb">
        <button class="menu-toggle" bind:this={menuButton} onclick={openMenu} aria-label="Open navigation" aria-haspopup="dialog">
          <ConsoleIcon name="menu" />
        </button>
        <span class="muted context">Workspace</span><span class="slash" aria-hidden="true">/</span><strong title={title}>{title}</strong>
      </div>
      <div class="top-actions">
        <span class="freshness tiny muted">{modeLabel} view</span>
        <span class="connection header-live" role="status" title={liveLabel}>
          <span class="dot {liveTone}" aria-hidden="true"></span><span>{wsStatus === 'open' ? 'Live' : wsStatus === 'connecting' ? 'Connecting' : 'Disconnected'}</span>
        </span>
      </div>
    </header>
    <main class="content" class:page={!overview} id="main" tabindex="-1" bind:this={content}>
      {@render children()}
    </main>
  </div>

  <dialog class="mobile-dialog" bind:this={menu} aria-labelledby="console-mobile-title" onclose={menuClosed}>
    <div class="dialog-head">
      <h2 id="console-mobile-title">Lightkeeper</h2>
      <button class="close" onclick={closeMenu} aria-label="Close navigation"><ConsoleIcon name="close" /></button>
    </div>
    <nav class="nav-scroll" aria-label="Mobile main">
      {#if authenticated}{@render navigation(true)}{/if}
      <button class="nav-item" onclick={() => { closeMenu(); onHome(); }}><ConsoleIcon name="arrow" />Public status page</button>
      {#if authenticated}<button class="nav-item" onclick={() => { closeMenu(); onSignOut(); }}><ConsoleIcon name="logout" />Log out</button>{/if}
    </nav>
    <div class="drawer-identity">{@render nodeIdentity()}</div>
  </dialog>
</div>

<style>
  .console {
    --bg: #080f19;
    --nav: #0a121e;
    --panel: #101b29;
    --hover: #152334;
    --border: #223247;
    --text: #e8eff5;
    --muted: #a0afc0;
    --quiet: #8a9aad;
    --green: #56c9a1;
    --amber: #e7b66b;
    --red: #ee8389;
    --focus: #83b8ce;
    min-height: 100vh;
    font: 14px/1.5 -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    color: var(--text);
    background: var(--bg);
    font-variant-numeric: tabular-nums;
  }
  button {
    font: inherit;
    color: inherit;
    border: 0;
    background: none;
    cursor: pointer;
    -webkit-tap-highlight-color: transparent;
    transition: background-color 0.15s, color 0.15s, border-color 0.15s;
  }
  .skip-link {
    position: fixed;
    inset-block-start: 8px;
    inset-inline-start: 8px;
    z-index: 10;
    max-width: calc(100vw - 16px);
    padding: 12px 16px;
    border: 1px solid var(--focus);
    border-radius: 5px;
    background: var(--nav);
    color: var(--text);
    transform: translateY(calc(-100% - 16px));
  }
  .skip-link:focus {
    transform: translateY(0);
    outline: 2px solid var(--focus);
    outline-offset: 2px;
  }
  button:hover {
    background-color: var(--hover);
  }
  button:focus-visible {
    outline: 2px solid var(--focus);
    outline-offset: 3px;
  }
  h2 {
    margin: 0;
    font-size: 14px;
    font-weight: 600;
  }
  .muted { color: var(--muted); }
  .quiet { color: var(--quiet); }
  .good { color: var(--green); }
  .warn { color: var(--amber); }
  .bad { color: var(--red); }
  .tiny { font-size: 12px; }
  .mono-text { font-family: ui-monospace, SFMono-Regular, Consolas, monospace; }
  .sidebar {
    position: fixed;
    inset: 0 auto 0 0;
    width: 216px;
    background: var(--nav);
    border-right: 1px solid var(--border);
    display: flex;
    flex-direction: column;
    padding: 26px 16px 14px;
    z-index: 5;
  }
  .sidebar-art {
    position: absolute;
    left: 0;
    right: 0;
    bottom: 110px;
    height: min(38vh, 340px);
    background-size: auto 100%;
    /* The far-left edge of the source is nearly black. Show the water and
       illuminated shore just left of the lighthouse, without framing the
       structure itself. This crop is shared by all seasonal scenes. */
    background-position: 58% center;
    background-repeat: no-repeat;
    opacity: .58;
    filter: brightness(1.22) saturate(1.08);
    pointer-events: none;
    -webkit-mask-image: linear-gradient(to bottom, transparent 0%, #000 24%, #000 66%, transparent 100%);
    mask-image: linear-gradient(to bottom, transparent 0%, #000 24%, #000 66%, transparent 100%);
  }
  .brand, .nav-scroll, .nav-footer { position: relative; z-index: 1; }
  .brand {
    display: flex;
    align-items: center;
    gap: 10px;
    margin: 0 4px 26px;
  }
  .brand-mark {
    display: block;
    width: 30px;
    height: 38px;
    color: var(--focus);
  }
  .brand strong {
    font-weight: 700;
    font-size: 17px;
    letter-spacing: -0.5px;
  }
  .brand small {
    display: block;
    color: var(--quiet);
    font-size: 10px;
    letter-spacing: 0.06em;
  }
  .nav-scroll {
    overflow-y: auto;
    flex: 1;
    min-height: 0;
    padding: 5px;
    scroll-padding-block: 5px;
    overscroll-behavior-y: contain;
    scrollbar-gutter: stable;
    scrollbar-width: auto;
    scrollbar-color: var(--focus) var(--border);
  }
  /* Keep the rail visible without a hover. Firefox recognizes the WebKit
     selector without painting it, so retain its standard scrollbar colors. */
  @supports selector(::-webkit-scrollbar) and (not (-moz-appearance: none)) {
    .nav-scroll { scrollbar-color: auto; }
  }
  .nav-scroll::-webkit-scrollbar {
    width: 10px;
  }
  .nav-scroll::-webkit-scrollbar-track {
    background: var(--border);
    border-radius: 5px;
  }
  .nav-scroll::-webkit-scrollbar-thumb {
    background: var(--focus);
    border: 2px solid var(--border);
    border-radius: 5px;
    background-clip: padding-box;
  }
  .brand, .nav-footer, .dialog-head {
    flex-shrink: 0;
  }
  .nav-section {
    margin: 23px 12px 7px;
    font-size: 10px;
    letter-spacing: 0.12em;
    text-transform: uppercase;
    color: var(--quiet);
  }
  .nav-item {
    display: flex;
    align-items: center;
    gap: 10px;
    min-height: 36px;
    width: 100%;
    padding: 7px 12px;
    text-align: left;
    border-radius: 5px;
    color: var(--muted);
    font-size: 12px;
    margin: 2px 0;
    position: relative;
  }
  .nav-item.active {
    color: #b5e7db;
    background: #142c32;
  }
  .nav-item.active:before {
    content: '';
    position: absolute;
    left: 0;
    height: 16px;
    width: 2px;
    background: var(--green);
  }
  .nav-label {
    flex: 1;
    min-width: 0;
  }
  .nav-label-row {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 4px 8px;
  }
  .incident-summary {
    display: block;
    margin-top: 2px;
    font-size: 11px;
    overflow-wrap: anywhere;
  }
  .count-badge {
    margin-left: auto;
    flex-shrink: 0;
    font-size: 10px;
    min-width: 18px;
    text-align: center;
    border-radius: 4px;
    background: #36242d;
    color: var(--red);
    padding: 1px 5px;
  }
  .count-badge.quiet {
    background: #1c2d3b;
    color: var(--muted);
  }
  .nav-footer {
    border-top: 1px solid var(--border);
    padding-top: 12px;
    margin-top: 18px;
  }
  .node-context {
    min-width: 0;
    padding: 5px 12px;
    font-size: 11px;
    color: var(--muted);
  }
  .node-status { min-width: 0; }
  .node-id {
    display: block;
    max-width: 100%;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .identity-retry {
    display: block;
    min-height: 44px;
    max-width: 100%;
    margin-top: 4px;
    padding: 8px 0;
    border-radius: 4px;
    color: var(--text);
    font-size: 12px;
    text-align: start;
    text-decoration: underline;
    text-underline-offset: 3px;
  }
  .drawer-identity {
    flex-shrink: 0;
    border-top: 1px solid var(--border);
    padding-top: 8px;
  }
  .connection {
    display: flex;
    align-items: center;
    gap: 7px;
    font-size: 11px;
    color: var(--muted);
    padding: 5px 12px;
  }
  .dot {
    width: 6px;
    height: 6px;
    display: inline-block;
    border-radius: 50%;
    background: currentColor;
    flex-shrink: 0;
  }
  .account {
    display: flex;
    align-items: center;
    gap: 9px;
    border-top: 1px solid var(--border);
    margin-top: 10px;
    padding: 14px 6px 0;
    font-size: 12px;
  }
  .account-label {
    display: grid;
    min-width: 0;
  }
  .avatar {
    width: 28px;
    height: 28px;
    display: grid;
    place-items: center;
    background: #1c2d3b;
    border-radius: 50%;
    flex-shrink: 0;
    color: #b2c4d4;
    font-size: 10px;
  }
  .account button {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
    margin-left: auto;
    width: 44px;
    min-height: 44px;
    padding: 0;
    border-radius: 5px;
  }
  .workspace {
    margin-left: 216px;
  }
  .topbar {
    height: 64px;
    border-bottom: 1px solid var(--border);
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 16px;
    padding: 0 28px;
  }
  .crumb {
    display: flex;
    align-items: center;
    gap: 12px;
    min-width: 0;
    font-size: 12px;
  }
  .crumb strong {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .crumb .context, .crumb .slash {
    flex-shrink: 0;
  }
  .crumb .slash {
    color: #61748b;
  }
  .top-actions {
    display: flex;
    align-items: center;
    flex-shrink: 0;
    gap: 18px;
  }
  .menu-toggle {
    display: none;
  }
  .content {
    padding: 0 28px 24px;
    max-width: 1560px;
    margin: auto;
  }
  .content:focus-visible {
    outline: 2px solid var(--focus);
    outline-offset: -2px;
  }
  .content.page {
    padding-top: 28px;
    padding-bottom: 48px;
    font-size: 16px;
    line-height: 1.5;
  }
  .mobile-dialog {
    margin: 0;
    height: 100dvh;
    max-height: none;
    width: 280px;
    max-width: 90vw;
    background: var(--nav);
    color: var(--text);
    border: 0;
    border-right: 1px solid var(--border);
    padding: 16px;
    font: 14px/1.5 -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
  }
  .mobile-dialog[open] {
    display: flex;
    flex-direction: column;
    overflow: hidden;
  }
  .mobile-dialog::backdrop {
    background: #020810b8;
  }
  .mobile-dialog nav {
    padding-top: 8px;
  }
  .mobile-dialog .nav-item {
    min-height: 44px;
  }
  .mobile-dialog .nav-section {
    margin-top: 14px;
  }
  .dialog-head {
    display: flex;
    justify-content: space-between;
    align-items: center;
    padding: 0 0 10px;
    border-bottom: 1px solid var(--border);
    gap: 14px;
  }
  .close {
    display: grid;
    place-items: center;
    width: 44px;
    height: 44px;
    border-radius: 5px;
  }
  @media (max-width: 1150px) {
    .top-actions .freshness {
      display: none;
    }
  }
  @media (max-width: 767px) {
    .sidebar {
      display: none;
    }
    .workspace {
      margin: 0;
    }
    .topbar {
      height: 60px;
      padding: 0 16px;
      gap: 8px;
    }
    .menu-toggle {
      display: inline-flex;
      flex-shrink: 0;
      width: 44px;
      height: 44px;
      align-items: center;
      justify-content: center;
      border-radius: 5px;
    }
    .crumb {
      gap: 8px;
    }
    .crumb .context,
    .crumb .slash {
      display: none;
    }
    .top-actions {
      gap: 8px;
    }
    .content {
      padding: 0 16px 20px;
    }
    .content.page {
      padding-top: 20px;
    }
  }
  @media (prefers-reduced-motion: reduce) {
    button {
      transition: none;
    }
  }
</style>
