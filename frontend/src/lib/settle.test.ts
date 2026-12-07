import { describe, expect, it, vi } from 'vitest';
import { listParts, withTimeout } from './settle';

describe('withTimeout', () => {
  it('resolves with the value when the promise settles in time', async () => {
    await expect(withTimeout(Promise.resolve(7), 50)).resolves.toBe(7);
  });

  it('passes through the original rejection', async () => {
    await expect(withTimeout(Promise.reject(new Error('503')), 50)).rejects.toThrow('503');
  });

  it('rejects when the promise hangs past the limit', async () => {
    vi.useFakeTimers();
    const pending = withTimeout(new Promise(() => {}), 1000);
    vi.advanceTimersByTime(1000);
    await expect(pending).rejects.toThrow('timed out');
    vi.useRealTimers();
  });
});

describe('listParts', () => {
  it('joins parts as plain English', () => {
    expect(listParts([])).toBe('');
    expect(listParts(['latency'])).toBe('latency');
    expect(listParts(['latency', 'incidents'])).toBe('latency and incidents');
    expect(listParts(['uptime', 'latency', 'incidents'])).toBe('uptime, latency and incidents');
  });
});
