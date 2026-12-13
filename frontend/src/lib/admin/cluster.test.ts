import { afterEach, expect, it, vi } from 'vitest';
import { fetchCluster } from './cluster';

afterEach(() => vi.unstubAllGlobals());

it.each([undefined, new AbortController().signal])('forwards an optional cancellation signal to the cluster request', async (signal) => {
  const body = { self: { node_id: 'local-node' } };
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify(body)));
  vi.stubGlobal('fetch', fetch);
  await expect(fetchCluster(signal)).resolves.toEqual(body);
  expect(fetch).toHaveBeenCalledWith('/api/v1/cluster', { signal });
});
