import { computed, nextTick, onMounted, onUnmounted, ref } from '../lib/vue.js';

const CAPS = [
  {
    id: 'signed',
    title: 'Signed events',
    desc: 'Every write is an Ed25519 envelope. The id is the SHA-256 digest, verified before it lands.',
    chip: 'POST /api/v1/events',
    icon: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 3l7 3v5c0 4.4-3 8.2-7 9-4-.8-7-4.6-7-9V6l7-3z"/><path d="M9 12l2 2 4-4"/></svg>',
  },
  {
    id: 'blobs',
    title: 'Encrypted blobs',
    desc: 'Attach content-addressed blobs. Encrypt client-side; the node only ever stores ciphertext.',
    chip: 'PUT /api/v1/blobs',
    icon: '<svg viewBox="0 0 24 24" aria-hidden="true"><rect x="4" y="10" width="16" height="10" rx="2"/><path d="M8 10V7a4 4 0 0 1 8 0v3"/></svg>',
  },
  {
    id: 'sync',
    title: 'Peer sync',
    desc: 'Nodes reconcile ranges, pull what they miss, and stay inside the sync battery budget.',
    chip: 'SYNC=peer.example.com',
    icon: '<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="6" cy="12" r="3"/><circle cx="18" cy="12" r="3"/><path d="M9 12h6M12 9l3 3-3 3"/></svg>',
  },
  {
    id: 'ttl',
    title: 'TTL & retention',
    desc: 'Events expire on their own TTL, and storage pressure evicts the least valuable data first.',
    chip: 'expires_at · STORAGE=20GB',
    icon: '<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="8"/><path d="M12 8v4l2.5 2.5"/></svg>',
  },
  {
    id: 'battery',
    title: 'Battery',
    desc: 'Writes spend a regenerating budget: a built-in rate limit instead of an account system.',
    chip: 'REGEN=1000–4000/s',
    icon: '<svg viewBox="0 0 24 24" aria-hidden="true"><rect x="3" y="8" width="16" height="8" rx="2"/><path d="M21 11v2M6 11v2"/></svg>',
  },
  {
    id: 'dashboard',
    title: 'Dashboard & OpenAPI',
    desc: 'A live status page at the root, plus an OpenAPI document for agents and client generators.',
    chip: 'GET /api/v1/openapi.json',
    icon: '<svg viewBox="0 0 24 24" aria-hidden="true"><rect x="4" y="4" width="7" height="7" rx="1.5"/><rect x="13" y="4" width="7" height="4" rx="1.5"/><rect x="13" y="10" width="7" height="10" rx="1.5"/><rect x="4" y="13" width="7" height="7" rx="1.5"/></svg>',
  },
];

const VISIBLE = 4;
const ROW_GAP = 4;
const STEP_MS = 680;
const TICK_MS = 3600;

function shuffled(values) {
  const out = [...values];
  for (let i = out.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [out[i], out[j]] = [out[j], out[i]];
  }
  return out;
}

export default {
  name: 'protocol-strip',
  setup() {
    // Ticker state: all six rows render in one column; the viewport clips
    // to the first four. Each tick slides the column up by one row (the
    // top row fades out), then the order rotates in the same frame the
    // transform resets — the departed row re-enters at a random slot in
    // the hidden tail, so appearances stay unpredictable.
    const order = ref(shuffled(CAPS.map((c) => c.id)));
    const reduced = ref(false);
    const stepping = ref(false);
    const stepPx = ref(0);
    const viewportH = ref(null);
    const hoverPaused = ref(false);
    const listEl = ref(null);
    const byId = new Map(CAPS.map((c) => [c.id, c]));
    const caps = computed(() => order.value.map((id) => byId.get(id)));

    let timer = null;
    let commitTimer = null;
    let busy = false;

    const viewportStyle = computed(() => (
      !reduced.value && viewportH.value ? { height: `${viewportH.value}px` } : {}
    ));
    const innerStyle = computed(() => (stepping.value
      ? { transform: `translateY(-${stepPx.value}px)`, transition: `transform ${STEP_MS}ms cubic-bezier(.22,.8,.32,1)` }
      : {}));

    function measure() {
      const list = listEl.value;
      if (!list || reduced.value) return;
      const kids = list.children;
      let h = 0;
      for (let i = 0; i < Math.min(VISIBLE, kids.length); i++) h += kids[i].offsetHeight;
      viewportH.value = h + ROW_GAP * (Math.min(VISIBLE, kids.length) - 1);
    }

    function tick() {
      if (busy || hoverPaused.value || document.hidden) return;
      const list = listEl.value;
      if (!list?.children?.[0]) return;
      busy = true;
      stepPx.value = list.children[0].offsetHeight + ROW_GAP;
      stepping.value = true;
      commitTimer = setTimeout(() => {
        const [left, ...rest] = order.value;
        // Re-insert the departed row at a random hidden-tail slot.
        const at = VISIBLE + (Math.random() < 0.5 ? 0 : 1);
        rest.splice(Math.min(at, rest.length), 0, left);
        order.value = rest;
        stepping.value = false;
        nextTick(() => {
          measure();
          busy = false;
        });
      }, STEP_MS + 30);
    }

    onMounted(() => {
      reduced.value = window.matchMedia?.('(prefers-reduced-motion: reduce)').matches ?? false;
      nextTick(measure);
      measure();
      window.addEventListener('resize', measure);
      if (!reduced.value) timer = setInterval(tick, TICK_MS);
    });

    onUnmounted(() => {
      if (timer) clearInterval(timer);
      if (commitTimer) clearTimeout(commitTimer);
      window.removeEventListener('resize', measure);
    });

    return {
      caps, stepping, viewportStyle, innerStyle, listEl,
      hoverPaused,
    };
  },
  template: `
    <section class="sec protocol-section" id="protocol" aria-label="What is Rabta">
      <div class="proto-panel">
        <div class="proto-rail">
          <h2 class="proto-title">What is Rabta?</h2>
          <p class="proto-lede">Rabta is a tiny self-hosted relay for signed events and encrypted blobs. Clients and your private backend meet at one node instead of each other, and nodes sync peer-to-peer. One binary, no account: your app defines what the events mean.</p>
          <span class="proto-meta">6 capabilities &middot; one binary</span>
        </div>
        <div class="proto-rows-viewport" :style="viewportStyle" @mouseenter="hoverPaused = true" @mouseleave="hoverPaused = false">
          <div class="proto-rows" ref="listEl" :style="innerStyle">
            <article v-for="(item, i) in caps" :key="item.id" class="proto-row" :class="{ 'is-leaving': stepping && i === 0 }">
              <span class="proto-tile" v-html="item.icon"></span>
              <div class="proto-body">
                <h3>{{ item.title }}</h3>
                <p>{{ item.desc }}</p>
              </div>
              <code class="proto-chip">{{ item.chip }}</code>
            </article>
          </div>
        </div>
      </div>
      <div class="proto-links">
        <a href="https://github.com/besoeasy/rabta/blob/main/api.md" target="_blank" rel="noopener noreferrer">API reference</a>
        <a href="/api/v1/openapi.json" target="_blank" rel="noopener noreferrer">OpenAPI</a>
        <a href="#agent">Use with an agent</a>
      </div>
    </section>
  `,
};
