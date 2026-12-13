<script lang="ts">
  // Drawn status marks for the public banners, in one 2px round stroke so the
  // check, alert, question, pending and deploy states read as one family.
  // Decorative: the banner text always states the status in words.
  let { kind }: { kind: 'ok' | 'alert' | 'unknown' | 'pending' | 'deploy' } = $props();
</script>

<svg class="status-symbol" viewBox="0 0 24 24" width="1em" height="1em" fill="none" stroke="currentColor"
  stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" focusable="false">
  {#if kind === 'ok'}
    <path d="m5.5 12.5 4.25 4.25L18.5 8" />
  {:else if kind === 'alert'}
    <path d="M12 6.5v7" /><path d="M12 17.5h.01" />
  {:else if kind === 'unknown'}
    <path d="M9.25 9.25a2.85 2.85 0 1 1 3.9 2.65c-.7.3-1.15.95-1.15 1.7v.4" /><path d="M12 17.5h.01" />
  {:else if kind === 'pending'}
    <path d="M7 12h.01" /><path d="M12 12h.01" /><path d="M17 12h.01" />
  {:else}
    <path d="M12 4.5 19.5 12 12 19.5 4.5 12Z" /><path d="M12 9v3.5" />
  {/if}
</svg>

<style>
  .status-symbol { display: block; flex: none; }
</style>
