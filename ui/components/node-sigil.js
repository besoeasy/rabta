import { computed, ref } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { copyText } from '../lib/copy.js';

const PALETTE = ['#d4ff7a', '#a78bfa', '#4ade80'];
const REPO_URL = 'https://github.com/besoeasy/rabta';
const CONTAINER_URL = 'https://github.com/besoeasy/rabta/pkgs/container/rabta';
const RELEASES_URL = 'https://github.com/besoeasy/rabta/releases';
const API_URL = 'https://github.com/besoeasy/rabta/blob/main/api.md';
const DOCKER_CMD = 'docker run -d --name rabta -p 127.0.0.1:3232:3232 -v rabta-data:/data -e STORAGE=20GB ghcr.io/besoeasy/rabta:latest';

export default {
  name: 'node-sigil',
  setup() {
    const nodeId = computed(() => (typeof node.data?.node_id === 'string' ? node.data.node_id : ''));
    const year = new Date().getFullYear();

    // Node ID matrix: the 64-char digest read as bytes; a 3x3 glyph from
    // the first six bytes (left column mirrored to the right), centre
    // always lit. No SVG art — just cells.
    const matrix = computed(() => {
      const id = nodeId.value;
      const bytes = /^[0-9a-fA-F]{64}$/.test(id)
        ? Array.from({ length: 32 }, (_, i) => parseInt(id.slice(i * 2, i * 2 + 2), 16))
        : null;
      const cells = [];
      for (let r = 0; r < 3; r++) {
        const leftByte = bytes ? bytes[r * 2] : 0;
        const centerByte = bytes ? bytes[r * 2 + 1] : 0;
        const left = { on: bytes ? leftByte % 2 === 0 : false, color: PALETTE[leftByte % 3] };
        const center = { on: bytes ? centerByte % 2 === 0 : false, color: PALETTE[centerByte % 3] };
        cells.push(left, center, left);
      }
      cells[4] = { on: true, color: cells[4].color };
      return cells;
    });

    const makeCopy = (getText) => {
      const label = ref('Copy');
      let timer = 0;
      const run = async () => {
        const text = getText();
        if (!text) return;
        const result = await copyText(text);
        label.value = result === 'failed' ? 'Copy failed' : 'Copied';
        clearTimeout(timer);
        timer = setTimeout(() => { label.value = 'Copy'; }, 1400);
      };
      return { label, run };
    };
    const nodeCopy = makeCopy(() => nodeId.value);
    const dockerCopy = makeCopy(() => DOCKER_CMD);

    return {
      nodeId, matrix, year,
      repoUrl: REPO_URL,
      containerUrl: CONTAINER_URL,
      releasesUrl: RELEASES_URL,
      apiUrl: API_URL,
      copyLabel: nodeCopy.label, copyNodeId: nodeCopy.run,
      dockerLabel: dockerCopy.label, copyDocker: dockerCopy.run,
    };
  },
  template: `
    <footer class="page-foot">
      <div class="foot-top">
        <div class="foot-head">
          <span class="foot-eyebrow">Self-host &middot; Open source</span>
          <h2 class="foot-big">Host your<br><span>own node</span></h2>
          <p class="foot-sub"><strong>One binary, no accounts.</strong> Signed events, encrypted blobs, and peer sync in a single container you control.</p>
          <div class="foot-feat">
            <div class="foot-feat-item">
              <span class="foot-fk">01</span>
              <h3>Single volume</h3>
              <p>Docker or a static binary. All state lives under <code>/data</code>.</p>
            </div>
            <div class="foot-feat-item">
              <span class="foot-fk">02</span>
              <h3>Keypair identity</h3>
              <p>Publish under an Ed25519 key you generate. No logins required.</p>
            </div>
          </div>
        </div>
        <div class="foot-card" aria-label="Quick start">
          <div class="foot-term-bar">
            <span class="foot-term-dots" aria-hidden="true"><i></i><i></i><i></i></span>
            <span class="foot-term-title">docker run</span>
            <button class="foot-dockcp" type="button" :aria-label="dockerLabel === 'Copy failed' ? 'Copy failed' : 'Copy docker run command'" @click="copyDocker">{{ dockerLabel }}</button>
          </div>
          <pre class="foot-docker"><code><span class="tk-p">$</span> docker run -d --name rabta \\
  -p 127.0.0.1:3232:3232 \\
  -v rabta-data:/data \\
  -e STORAGE=20GB \\
  <span class="tk-img">ghcr.io/besoeasy/rabta:latest</span></code></pre>
          <div class="foot-actions">
            <a class="foot-cta" :href="repoUrl" target="_blank" rel="noopener noreferrer">Star on GitHub <span aria-hidden="true">&#8599;</span></a>
            <a class="foot-ghost" :href="releasesUrl" target="_blank" rel="noopener noreferrer">Releases <span aria-hidden="true">&#8599;</span></a>
          </div>
          <p class="foot-card-note">Apache-2.0 licensed &middot; built in the open by <a href="https://github.com/besoeasy" target="_blank" rel="noopener noreferrer">besoeasy</a> and contributors.</p>
        </div>
      </div>
      <div class="foot-links">
        <div class="foot-id">
          <div class="foot-matrix" role="img" :aria-label="nodeId ? 'Node identity matrix for node ' + nodeId.slice(0, 8) + '…' : 'Node identity matrix'">
            <span v-for="(c, i) in matrix" :key="i" class="foot-cell" :class="{ on: c.on }" :style="c.on ? { background: c.color, borderColor: c.color } : {}"></span>
          </div>
          <div class="foot-idtext">
            <span class="k">This node</span>
            <code :title="nodeId">{{ nodeId || 'Loading node identity\\u2026' }}</code>
            <button class="cp" type="button" aria-label="Copy node ID" :disabled="!nodeId" @click="copyNodeId">{{ copyLabel }}</button>
          </div>
        </div>
        <nav class="foot-social" aria-label="Links">
          <a :href="repoUrl" target="_blank" rel="noopener noreferrer">GitHub <span aria-hidden="true">&#8599;</span></a>
          <a :href="containerUrl" target="_blank" rel="noopener noreferrer">Container <span aria-hidden="true">&#8599;</span></a>
          <a :href="apiUrl" target="_blank" rel="noopener noreferrer">API docs <span aria-hidden="true">&#8599;</span></a>
        </nav>
      </div>
      <div class="foot-bar">
        <span>&copy; {{ year }} Rabta &middot; Apache-2.0</span>
        <span class="foot-bar-tag">Store. Sync. Verify.</span>
      </div>
    </footer>
  `,
};
