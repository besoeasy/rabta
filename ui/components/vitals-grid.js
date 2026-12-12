import { computed } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { clamp, fmtBytes, fmtCount, fmtRate, fmtShare, fmtUptime, sweepAge } from '../lib/format.js';
import { useCountUp, useTrend } from '../lib/motion.js';

export default {
  name: 'vitals-grid',
  setup() {
    const events = computed(() => node.data?.events?.live ?? 0);
    const blobs = computed(() => node.data?.blobs?.live ?? 0);
    const storage = computed(() => (node.data?.events?.bytes ?? 0) + (node.data?.blobs?.claimed_bytes ?? 0));
    const budget = computed(() => node.data?.storage?.store_bytes ?? 0);
    const eventsText = useCountUp(events, (v) => fmtCount(Math.round(v)));
    const blobsText = useCountUp(blobs, (v) => fmtCount(Math.round(v)));
    const storageText = useCountUp(storage, (v) => fmtBytes(Math.round(v)));
    const eventsTrend = useTrend(events);
    const blobsTrend = useTrend(blobs);
    const storageTrend = useTrend(storage);
    const uptime = computed(() => fmtUptime(node.data?.uptime_s));
    const regen = computed(() => {
      const rate = node.data?.limits?.battery?.regen_per_sec;
      return rate != null ? fmtRate(rate) : '—';
    });
    const sweep = computed(() => {
      const at = node.data?.reaper?.last_sweep_at;
      const age = at ? Math.max(0, Math.floor(Date.now() / 1000 - at)) : null;
      return age == null ? 'No sweep yet' : sweepAge(age).replace(/^Swept /, '');
    });
    const eventsSub = computed(() => `retained · ${fmtBytes(node.data?.events?.bytes ?? 0)}`);
    const blobsSub = computed(() => {
      const unclaimed = node.data?.blobs?.unclaimed ?? 0;
      const claimed = Math.max(0, (node.data?.blobs?.live ?? 0) - unclaimed);
      return `claimed ${fmtCount(claimed)} · unclaimed ${fmtCount(unclaimed)}`;
    });
    const storageSub = computed(() => (budget.value > 0
      ? `of ${fmtBytes(budget.value)} · ${fmtShare(storage.value, budget.value)}`
      : 'no budget'));
    const storagePct = computed(() => (budget.value > 0 ? clamp(storage.value / budget.value * 100) : 0));
    const peers = computed(() => node.data?.peers?.items?.length ?? 0);
    const peersText = computed(() => `${peers.value} peer${peers.value === 1 ? '' : 's'}`);
    return {
      eventsText, blobsText, storageText, uptime, regen, sweep,
      eventsSub, blobsSub, storageSub, storagePct, peersText,
      eventsTrend, blobsTrend, storageTrend,
    };
  },
  template: `
    <div class="vitals" role="group" aria-label="Node vitals">
      <div class="vitals-primary">
        <div class="vital is-hero" style="--d:.4s"><b>{{ eventsText }}</b><span class="k">live events<i v-if="eventsTrend" class="trend" :class="eventsTrend > 0 ? 'up' : 'down'" :title="eventsTrend > 0 ? 'up since last poll' : 'down since last poll'" aria-hidden="true">{{ eventsTrend > 0 ? '↑' : '↓' }}</i></span><small>{{ eventsSub }}</small></div>
        <div class="vital" style="--d:.46s"><b>{{ blobsText }}</b><span class="k">blobs<i v-if="blobsTrend" class="trend" :class="blobsTrend > 0 ? 'up' : 'down'" :title="blobsTrend > 0 ? 'up since last poll' : 'down since last poll'" aria-hidden="true">{{ blobsTrend > 0 ? '↑' : '↓' }}</i></span><small>{{ blobsSub }}</small></div>
        <div class="vital" style="--d:.52s"><b>{{ storageText }}</b><span class="k">storage used<i v-if="storageTrend" class="trend" :class="storageTrend > 0 ? 'up' : 'down'" :title="storageTrend > 0 ? 'up since last poll' : 'down since last poll'" aria-hidden="true">{{ storageTrend > 0 ? '↑' : '↓' }}</i></span><small>{{ storageSub }}</small><div class="vital-bar" aria-hidden="true"><i :style="{ width: storagePct + '%' }"></i></div></div>
        <div class="vital" style="--d:.58s"><b>{{ uptime }}</b><span class="k">uptime</span><small>this process</small></div>
      </div>
      <div class="vitals-ops">
        <span><em>regen</em>&nbsp;{{ regen }}</span>
        <span><em>last sweep</em>&nbsp;{{ sweep }}</span>
        <span><em>peers</em>&nbsp;{{ peersText }}</span>
      </div>
    </div>
  `,
};
