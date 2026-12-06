import { computed, onMounted, onUnmounted, ref } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { clamp, fmtRate, num } from '../lib/format.js';

export default {
  name: 'sync-battery',
  setup() {
    const meter = ref(null);
    const visibleCells = ref(20);
    const battery = computed(() => node.data?.peers?.local_battery ?? null);
    const pct = computed(() => (battery.value && battery.value.max > 0
      ? clamp(battery.value.remaining / battery.value.max * 100)
      : null));
    const pctText = computed(() => (pct.value == null ? '—' : Math.round(pct.value) + '%'));
    const readwrite = computed(() => battery.value?.mode === 'readwrite');
    const modeLabel = computed(() => {
      const label = String(battery.value?.mode ?? '').replace(/_/g, ' ');
      return label ? label.charAt(0).toUpperCase() + label.slice(1) : '—';
    });
    const lit = computed(() => (pct.value == null ? 0 : Math.round(pct.value / 100 * visibleCells.value)));
    const regenText = computed(() => (battery.value?.regen_per_sec != null
      ? `+${fmtRate(battery.value.regen_per_sec)}`
      : 'No battery reading yet'));
    const storedText = computed(() => (battery.value && battery.value.max > 0 ? num(battery.value.remaining) : '—'));
    const capacityText = computed(() => (battery.value && battery.value.max > 0 ? num(battery.value.max) : '—'));

    const measure = () => {
      if (!meter.value) return;
      const count = Array.from(meter.value.children).filter((cell) => cell.offsetParent !== null).length;
      if (count > 0) visibleCells.value = count;
    };
    onMounted(() => {
      measure();
      window.addEventListener('resize', measure);
    });
    onUnmounted(() => window.removeEventListener('resize', measure));

    return { meter, battery, pctText, readwrite, modeLabel, lit, regenText, storedText, capacityText };
  },
  template: `
    <section class="sec" id="battery" aria-label="Sync battery">
      <div class="sec-head">
        <h2>Sync battery</h2>
        <span class="meta">regeneration</span>
      </div>
      <div class="battery" id="battery-visual" :class="{ low: battery && battery.max > 0 && !readwrite }">
        <div class="battery-top">
          <div class="pct">{{ pctText }}</div>
          <div class="mode" :class="{ on: readwrite }">{{ modeLabel }}</div>
        </div>
        <div id="bat-meter" ref="meter" aria-hidden="true"><i v-for="n in 20" :key="n" :class="{ on: n <= lit }"></i></div>
        <div class="regen">{{ regenText }}</div>
        <div class="battery-stats">
          <div class="bstat"><div class="k">stored</div><div class="v">{{ storedText }}</div></div>
          <div class="bstat"><div class="k">capacity</div><div class="v">{{ capacityText }}</div></div>
        </div>
      </div>
    </section>
  `,
};
