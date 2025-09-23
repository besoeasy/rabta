import { ref, watch, onUnmounted } from './vue.js';

const reducedMotion = () => window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;

/** 1 while a value rises, -1 while it falls, back to 0 after a short hold. */
export function useTrend(source, holdMs = 4000) {
  const direction = ref(0);
  let timer = 0;
  watch(source, (value, previous) => {
    if (previous == null || value === previous) return;
    direction.value = value > previous ? 1 : -1;
    clearTimeout(timer);
    timer = setTimeout(() => { direction.value = 0; }, holdMs);
  });
  onUnmounted(() => clearTimeout(timer));
  return direction;
}

/** Smoothly counts a reactive number up to its new value, formatted on the way. */
export function useCountUp(source, format) {
  const display = ref(format(source.value));
  let frame = 0;
  watch(source, (value, previous) => {
    cancelAnimationFrame(frame);
    if (previous == null || value === previous || reducedMotion()) {
      display.value = format(value);
      return;
    }
    const start = performance.now();
    const tick = (now) => {
      const t = Math.min(1, (now - start) / 900);
      const eased = 1 - Math.pow(1 - t, 3);
      display.value = format(previous + (value - previous) * eased);
      if (t < 1) frame = requestAnimationFrame(tick);
    };
    frame = requestAnimationFrame(tick);
  }, { immediate: true });
  onUnmounted(() => cancelAnimationFrame(frame));
  return display;
}
