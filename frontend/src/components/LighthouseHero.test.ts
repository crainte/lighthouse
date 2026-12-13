import { cleanup, fireEvent, render, screen } from '@testing-library/svelte';
import { tick } from 'svelte';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { SEASONAL_STORAGE_KEY } from '../lib/seasonalAtmosphere';
import LighthouseHero from './LighthouseHero.svelte';

let reduced = false;
let onMotionChange: ((event: Event) => void) | undefined;

beforeEach(() => {
  localStorage.clear();
  sessionStorage.clear();
  reduced = false;
  onMotionChange = undefined;
  vi.stubGlobal('matchMedia', () => ({
    get matches() { return reduced; },
    addEventListener: (_type: string, listener: (event: Event) => void) => { onMotionChange = listener; },
    removeEventListener: vi.fn(),
  }));
});

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe('LighthouseHero', () => {
  it('anchors the experimental light beam in the image scene', () => {
    const { container } = render(LighthouseHero);
    expect(container.querySelector('.photo-scene .photo-beam')).toBeInTheDocument();
    expect(container.querySelector('.lantern-aura')).not.toBeInTheDocument();
  });

  it('persists the lighthouse beam preference independently of seasonal settings', async () => {
    const first = render(LighthouseHero);
    await fireEvent.click(screen.getByRole('button', { name: 'Seasonal atmosphere settings' }));
    const toggle = screen.getByRole('checkbox', { name: /Lighthouse beam/ });
    expect(toggle).toBeChecked();
    await fireEvent.click(toggle);
    expect(first.container.querySelector('.photo-landscape')).toHaveClass('beam-disabled');
    expect(localStorage.getItem('lightkeeper-lighthouse-beam-v1')).toBe('off');

    first.unmount();
    const second = render(LighthouseHero);
    await fireEvent.click(screen.getByRole('button', { name: 'Seasonal atmosphere settings' }));
    expect(screen.getByRole('checkbox', { name: /Lighthouse beam/ })).not.toBeChecked();
    expect(second.container.querySelector('.photo-landscape')).toHaveClass('beam-disabled');
    await fireEvent.click(screen.getByRole('checkbox', { name: /Lighthouse beam/ }));
    expect(second.container.querySelector('.photo-landscape')).not.toHaveClass('beam-disabled');
    expect(localStorage.getItem('lightkeeper-lighthouse-beam-v1')).toBe('on');
  });

  it('changes and persists automatic and manual seasonal treatments without replacing health', async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date(2026, 6, 10, 12));
    const { container } = render(LighthouseHero, { props: { health: 'degraded' } });
    await tick();
    const scene = container.querySelector('.landscape');
    expect(scene).toHaveClass('summer', 'degraded');
    const photo = screen.getByTestId('photo-landscape');
    const summerSource = photo.querySelector('image')?.getAttribute('href');
    expect(photo).toHaveClass('summer', 'degraded');

    await fireEvent.click(screen.getByRole('button', { name: 'Seasonal atmosphere settings' }));
    await fireEvent.click(screen.getByRole('button', { name: 'On' }));
    await fireEvent.click(screen.getByRole('button', { name: 'Fall' }));
    expect(scene).toHaveClass('fall', 'degraded');
    expect(photo).toHaveClass('fall', 'degraded');
    const fallSource = photo.querySelector('image')?.getAttribute('href');
    expect(fallSource).not.toBe(summerSource);
    expect(JSON.parse(localStorage.getItem(SEASONAL_STORAGE_KEY) ?? '{}')).toMatchObject({ mode: 'on', season: 'fall' });

    await fireEvent.click(screen.getByRole('button', { name: 'Winter' }));
    expect(photo).toHaveClass('winter', 'degraded');
    expect(photo.querySelector('image')?.getAttribute('href')).not.toBe(fallSource);

    await fireEvent.click(screen.getByRole('button', { name: 'Spring' }));
    expect(photo).toHaveClass('spring', 'degraded');
    expect(photo.querySelector('image')?.getAttribute('href')).not.toBe(summerSource);

    await fireEvent.click(screen.getByRole('button', { name: 'Off' }));
    expect(scene).toHaveAttribute('data-season', 'off');
    expect(scene).toHaveClass('degraded');
    expect(photo).toHaveAttribute('data-season', 'off');
    expect(photo.querySelector('image')?.getAttribute('href')).not.toBe(summerSource);
  });

  it('reports preference changes to a shared parent and follows the updated scene', async () => {
    const onSeasonalPreferencesChange = vi.fn();
    const seasonalNow = new Date(2026, 6, 15, 12);
    const summer = { mode: 'on' as const, season: 'summer' as const, holidayExtras: true };
    const { container, rerender } = render(LighthouseHero, {
      props: { seasonalPreferences: summer, seasonalNow, onSeasonalPreferencesChange },
    });
    expect(container.querySelector('.photo-landscape')).toHaveAttribute('data-season', 'summer');

    await fireEvent.click(screen.getByRole('button', { name: 'Seasonal atmosphere settings' }));
    await fireEvent.click(screen.getByRole('button', { name: 'Winter' }));
    expect(onSeasonalPreferencesChange).toHaveBeenCalledWith({ ...summer, season: 'winter' });
    // Parent controls persistence. The isolated hero must not write its own
    // competing browser preference when a shared handler is present.
    expect(localStorage.getItem(SEASONAL_STORAGE_KEY)).toBeNull();

    await rerender({
      seasonalPreferences: { ...summer, season: 'winter' },
      seasonalNow,
      onSeasonalPreferencesChange,
    });
    expect(container.querySelector('.photo-landscape')).toHaveAttribute('data-season', 'winter');
  });

  it('suppresses all ambient behavior when reduced motion is requested', async () => {
    reduced = true;
    vi.useFakeTimers();
    vi.setSystemTime(new Date(2026, 11, 20, 12));
    vi.spyOn(Math, 'random').mockReturnValue(0);
    const { container } = render(LighthouseHero, { props: { health: 'down' } });
    expect(container.querySelector('.photo-landscape')).not.toHaveClass('beam-playing');
    await tick();
    const scene = container.querySelector('.landscape');
    expect(scene).toHaveClass('winter', 'down');
    expect(scene).not.toHaveClass('ambient');
  });

  it('closes settings with Escape and restores trigger focus', async () => {
    render(LighthouseHero);
    const trigger = screen.getByRole('button', { name: 'Seasonal atmosphere settings' });
    await fireEvent.click(trigger);
    expect(screen.getByRole('group', { name: 'Seasonal atmosphere settings' })).toBeInTheDocument();
    await fireEvent.keyDown(document, { key: 'Escape' });
    await tick();
    expect(screen.queryByRole('group', { name: 'Seasonal atmosphere settings' })).not.toBeInTheDocument();
    expect(trigger).toHaveFocus();
  });
});
