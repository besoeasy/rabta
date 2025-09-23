import { computed } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { clamp, fmtCount, hostOf, num, originOf, syncAge } from '../lib/format.js';
import { identityMark } from '../lib/sigil.js';

export default {
  name: 'node-status',
  setup() {
    const data = computed(() => node.data ?? {});
    const configuredUrls = computed(() => (Array.isArray(data.value.sync) ? data.value.sync : []));
    const configuredCount = computed(() => configuredUrls.value.length);
    const peers = computed(() => {
      const items = Array.isArray(data.value.peers?.items) ? data.value.peers.items : [];
      const byOrigin = new Map(items.map((peer) => [originOf(peer.url), peer]));
      return configuredUrls.value.map((rawUrl) => {
        const key = originOf(rawUrl);
        const peer = byOrigin.get(key) ?? null;
        const url = peer?.url || rawUrl;
        const host = hostOf(url);
        const battery = peer?.battery ?? null;
        const hasBattery = battery != null && battery.max > 0;
        const pct = hasBattery ? clamp(battery.remaining / battery.max * 100) : null;
        const errored = peer != null && peer.last_error_at != null
          && (peer.last_success_at == null || peer.last_error_at > peer.last_success_at);
        const synced = peer != null && peer.last_success_at != null;
        const lowBattery = pct != null && pct < 75;
        const when = errored
          ? `${synced ? `${syncAge(peer.last_success_at)} · ` : ''}last attempt failed`
          : synced
            ? syncAge(peer.last_success_at)
            : 'Waiting for first sync';
        const batteryMeta = hasBattery
          ? `${fmtCount(battery.remaining)} / ${fmtCount(battery.max)}`
          : 'No battery report';
        const batteryTitle = hasBattery ? `${num(battery.remaining)} / ${num(battery.max)}` : '';
        return {
          key,
          url,
          host,
          mark: identityMark(host),
          errored,
          synced,
          pct,
          pctText: pct == null ? '—' : `${Math.round(pct)}%`,
          lowBattery,
          when,
          errorText: errored ? (peer?.last_error || 'Sync failed') : '',
          batteryMeta,
          batteryTitle,
        };
      });
    });

    const syncedCount = computed(() => peers.value.filter((p) => p.synced && !p.errored).length);
    const metaText = computed(() => `${syncedCount.value}/${configuredCount.value} synced · max 4`);

    return { peers, metaText };
  },
  template: `
    <section class="sec" id="console" aria-label="Sync nodes">
      <div class="sec-head">
        <h2>Sync nodes</h2>
        <span class="meta">{{ metaText }}</span>
      </div>
      <div v-if="peers.length" class="sn-list" id="peers">
        <div class="sn-row" v-for="peer in peers" :key="peer.key">
          <div class="sn-id">
            <span class="sn-dot" :class="peer.errored ? 'bad' : peer.synced ? 'live' : ''" aria-hidden="true"></span>
            <span class="sn-mark" v-html="peer.mark" aria-hidden="true"></span>
            <div class="sn-host-wrap">
              <a class="sn-host" :href="peer.url" target="_blank" rel="noopener noreferrer">{{ peer.host }}</a>
              <span class="sn-url">{{ peer.url }}</span>
              <span v-if="peer.errorText" class="sn-err">{{ peer.errorText }}</span>
            </div>
          </div>
          <span class="sn-when" :class="{ bad: peer.errored }">{{ peer.when }}</span>
          <div class="sn-batt" :title="peer.batteryTitle">
            <div class="sn-track" :class="{ 'is-warn': peer.lowBattery }" aria-hidden="true"><i :style="{ width: (peer.pct ?? 0) + '%' }"></i></div>
            <span class="sn-batt-lbl">{{ peer.batteryMeta }}</span>
          </div>
          <span class="sn-pct num" :class="{ 'is-warn': peer.lowBattery }">{{ peer.pctText }}</span>
        </div>
      </div>
      <div v-else class="sn-empty" id="peers">
        <span>No sync peers configured — set up to 4 peer URLs with <b>SYNC</b>.</span>
        <div class="sn-empty-actions">
          <code class="peer-sync-example">SYNC=https://rabta.space</code>
          <a class="peer-docs" href="https://github.com/besoeasy/rabta" target="_blank" rel="noopener noreferrer">Peer docs &nearr;</a>
        </div>
      </div>
    </section>
  `,
};
