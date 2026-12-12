import { computed } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { clamp, fmtCount, fmtRate } from '../lib/format.js';

export default {
  name: 'sync-battery',
  setup() {
    const battery = computed(() => node.data?.peers?.local_battery ?? null);
    const limits = computed(() => node.data?.limits?.battery ?? {});
    const pct = computed(() => (battery.value && battery.value.max > 0
      ? clamp(battery.value.remaining / battery.value.max * 100)
      : null));
    const pctText = computed(() => (pct.value == null ? '—' : Math.round(pct.value) + '%'));
    const readwrite = computed(() => battery.value?.mode === 'readwrite');
    const modeNow = computed(() => battery.value?.mode ?? '—');
    const lit = computed(() => (pct.value == null ? 0 : Math.round(pct.value / 100 * 20)));
    const regenText = computed(() => {
      const rate = limits.value.regen_per_sec;
      return rate != null ? `+${fmtRate(rate)}` : '—';
    });
    const costsText = computed(() => `event ${fmtCount(limits.value.event_cost ?? 1)} · blob ${fmtCount(limits.value.blob_cost ?? 100)}`);
    const tiers = computed(() => [
      {
        mode: 'readwrite',
        name: 'Readwrite',
        desc: 'Local writes and peer sync both admitted.',
        threshold: `≥ ${fmtCount(limits.value.sync_floor ?? 750000)}`,
      },
      {
        mode: 'sync_disabled',
        name: 'Sync disabled',
        desc: 'Local writes still work; peer sync pauses in both directions.',
        threshold: `< ${fmtCount(limits.value.sync_floor ?? 750000)}`,
      },
      {
        mode: 'read_only',
        name: 'Read-only',
        desc: 'Battery empty — every write refused until it regenerates.',
        threshold: `≤ ${fmtCount(limits.value.read_only_floor ?? 0)}`,
      },
    ]);

    return { battery, pctText, readwrite, modeNow, lit, regenText, costsText, tiers };
  },
  template: `
    <section class="sec" id="battery" aria-label="Sync battery">
      <div class="sb-layout">
        <div class="sb-rail">
          <h2 class="sb-title">Sync battery</h2>
          <p class="sb-lede">One regenerating budget pays for every write and sync request — a built-in rate limit instead of an account system. Below 75% sync pauses; at empty the node goes read-only.</p>
        </div>
        <div class="sb-main">
          <div class="sb-top">
            <b class="sb-pct">{{ pctText }}</b>
            <span class="status-pill" :class="readwrite ? 'ok' : 'warn'">{{ modeNow }}</span>
            <span class="sb-regen">{{ regenText }} /s</span>
          </div>
          <div class="sb-meter" :class="{ 'is-warn': battery && !readwrite }" aria-hidden="true"><i v-for="n in 20" :key="n" :class="{ on: n <= lit }"></i></div>
          <div class="sb-tiers">
            <div v-for="tier in tiers" :key="tier.mode" class="sb-tier" :class="{ 'is-active': modeNow === tier.mode }">
              <div><b>{{ tier.name }}</b><span>{{ tier.desc }}</span></div>
              <code>{{ tier.threshold }}</code>
            </div>
          </div>
          <div class="sb-foot"><span>{{ costsText }}</span><span>costs per write</span></div>
        </div>
      </div>
    </section>
  `,
};
