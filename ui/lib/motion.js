import { ref, watch, onUnmounted } from './vue.js';

const reducedMotion = () => window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;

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
