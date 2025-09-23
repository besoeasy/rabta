import { computed } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { clamp, fmtBytes, fmtBytesIn, fmtCount, fmtShare } from '../lib/format.js';

const DOT_COUNT = 60;

export default {
  name: 'storage-panel',
  setup() {
    const data = computed(() => node.data ?? {});
    const budget = computed(() => data.value.storage?.store_bytes ?? 0);
    const target = computed(() => data.value.storage?.target_bytes ?? 0);
    const hostFree = computed(() => data.value.storage?.free_bytes ?? null);
    const clamped = computed(() => Boolean(data.value.storage?.clamped_to_free));
    const events = computed(() => data.value.events?.bytes ?? 0);
    const claimed = computed(() => data.value.blobs?.claimed_bytes ?? 0);
    const used = computed(() => events.value + claimed.value);
    const unclaimed = computed(() => Math.max(0, (data.value.blobs?.bytes ?? 0) - claimed.value));
    const total = computed(() => events.value + claimed.value + unclaimed.value);
    const denom = computed(() => (budget.value > 0 ? budget.value : total.value || 1));
    const free = computed(() => Math.max(budget.value - used.value, 0));
    const usedPct = computed(() => (budget.value > 0 ? clamp(used.value / budget.value * 100) : 0));
    const isWarn = computed(() => budget.value > 0 && used.value >= (target.value > 0 ? target.value : budget.value));
    const statusLabel = computed(() => (isWarn.value ? 'pressure' : usedPct.value > 60 ? 'filling' : 'healthy'));
    const statusClass = computed(() => (isWarn.value ? 'warn' : 'ok'));

    const usedText = computed(() => fmtBytes(used.value));
    const usedSub = computed(() => (budget.value > 0
      ? `${fmtShare(used.value, budget.value)} used of ${fmtBytes(budget.value)} budget${clamped.value ? ' (clamped to disk)' : ''}`
      : 'No budget set'));
    const gaugeLabel = computed(() => (
      `Storage use: ${fmtBytes(used.value)} of ${budget.value > 0 ? fmtBytes(budget.value) : 'no budget'} (${fmtShare(used.value, denom.value)})`
    ));

    const dots = computed(() => {
      const evLit = events.value > 0 ? Math.max(1, Math.round(clamp(events.value / denom.value * 100) / 100 * DOT_COUNT)) : 0;
      const clLit = claimed.value > 0 ? Math.max(1, Math.round(clamp(claimed.value / denom.value * 100) / 100 * DOT_COUNT)) : 0;
      const activeEnd = Math.min(DOT_COUNT, evLit + clLit) - 1;
      const targetRatio = budget.value > 0 && target.value > 0 ? clamp(target.value / budget.value * 100) / 100 : 0.95;
      const targetIdx = budget.value > 0 ? Math.max(0, Math.min(DOT_COUNT - 1, Math.round(targetRatio * DOT_COUNT) - 1)) : -1;
      const out = [];
      for (let i = 0; i < DOT_COUNT; i++) {
        let cls = '';
        if (i < evLit) cls = isWarn.value ? 'warn' : 'ev';
        else if (i < evLit + clLit) cls = 'cl';
        if (i === activeEnd && activeEnd >= 0) cls += ' pulse';
        if (i === targetIdx) cls += ' target-mark';
        out.push(cls.trim());
      }
      return out;
    });

    const targetPctLabel = computed(() => {
      if (budget.value <= 0) return '60-dot density array';
      const pct = target.value > 0 ? Math.round(target.value / budget.value * 100) : 95;
      return `60-dot density array · ring marks ${pct}%`;
    });

    const liveBlobs = computed(() => data.value.blobs?.live ?? 0);
    const unclaimedBlobs = computed(() => data.value.blobs?.unclaimed ?? 0);
    const unclaimedLimit = computed(() => data.value.blobs?.unclaimed_limit_bytes ?? 0);
    const unclaimedMax = computed(() => data.value.blobs?.unclaimed_max_blobs ?? 0);
    const inflight = computed(() => data.value.upload?.inflight_bytes ?? 0);

    const specs = computed(() => [
      {
        key: 'events',
        cls: 'ev',
        label: 'Events',
        value: fmtBytes(events.value),
        sub: `${fmtCount(data.value.events?.live ?? 0)} live events`,
      },
      {
        key: 'claimed',
        cls: 'cl',
        label: 'Claimed',
        value: fmtBytes(claimed.value),
        sub: `${fmtCount(Math.max(0, liveBlobs.value - unclaimedBlobs.value))} claimed blobs`,
      },
      {
        key: 'unclaimed',
        cls: 'un',
        label: 'Staging',
        value: fmtBytes(unclaimed.value),
        sub: unclaimedLimit.value > 0
          ? `${fmtCount(unclaimedBlobs.value)}/${fmtCount(unclaimedMax.value)} · cap ${fmtBytes(unclaimedLimit.value)}`
          : `${fmtCount(unclaimedBlobs.value)} unclaimed`,
      },
      {
        key: 'free',
        cls: 'fr',
        label: 'Free',
        value: budget.value > 0 ? fmtBytesIn(free.value, budget.value) : '—',
        sub: hostFree.value != null ? `Host free ${fmtBytes(hostFree.value)}` : 'In budget',
      },
      {
        key: 'max',
        cls: '',
        label: 'Max blob',
        value: fmtBytes(data.value.blobs?.max_single_bytes ?? 0),
        sub: `In-flight ${fmtBytes(inflight.value)}`,
      },
    ]);

    return {
      isWarn, statusLabel, statusClass, usedText, usedSub, gaugeLabel,
      dots, targetPctLabel, specs,
    };
  },
  template: `
    <section class="sec storage-section" id="storage" aria-label="Storage">
      <div class="sec-head">
        <h2>Storage</h2>
        <span class="status-pill" :class="statusClass">{{ statusLabel }}</span>
      </div>
      <div class="st-frame">
        <div class="st-head">
          <div class="st-big num" :class="{ 'is-warn': isWarn }">
            <span>{{ usedText }}</span><small>{{ usedSub }}</small>
          </div>
          <span class="st-hint">{{ targetPctLabel }}</span>
        </div>
        <div class="st-dots" role="img" :aria-label="gaugeLabel">
          <i v-for="(cls, idx) in dots" :key="idx" :class="cls" aria-hidden="true"></i>
        </div>
        <div class="st-specs" aria-label="Storage breakdown">
          <div class="st-spec" v-for="spec in specs" :key="spec.key">
            <span class="st-k"><i v-if="spec.cls" :class="spec.cls" aria-hidden="true"></i>{{ spec.label }}</span>
            <b>{{ spec.value }}</b>
            <small>{{ spec.sub }}</small>
          </div>
        </div>
      </div>
    </section>
  `,
};
