import { computed, ref } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { copyText } from '../lib/copy.js';

const PALETTE = ['#d4ff7a', '#a78bfa', '#4ade80'];
const REPO_URL = 'https://github.com/besoeasy/rabta';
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
      nodeId, matrix, year, repoUrl: REPO_URL,
      copyLabel: nodeCopy.label, copyNodeId: nodeCopy.run,
      dockerLabel: dockerCopy.label, copyDocker: dockerCopy.run,
    };
  },
  template: `
    <footer class="page-foot">
      <div class="foot-top">
        <div class="foot-head">
          <h2 class="foot-big">Host your<br>own node</h2>
          <p class="foot-sub"><strong>One binary, no account</strong> — signed events, encrypted blobs and peer sync. Star it, fork it, or pull the container and meet your clients there instead of each other.</p>
          <div class="foot-feat">
            <div>
              <span class="foot-fk">01</span>
              <h3>One binary</h3>
              <p>Docker or a static binary. All state lives in one volume you control.</p>
            </div>
            <div>
              <span class="foot-fk">02</span>
              <h3>Keypair identity</h3>
              <p>No accounts or passwords — you publish under an Ed25519 key you generate.</p>
            </div>
          </div>
        </div>
        <div class="foot-card">
          <span class="foot-card-k">Open source &middot; Apache-2.0</span>
          <h3 class="foot-card-t">Get it on <span>GitHub</span></h3>
          <div class="foot-row"><span>Repository</span><a href="https://github.com/besoeasy/rabta" target="_blank" rel="noopener noreferrer">github.com/besoeasy/rabta &#8599;</a></div>
          <div class="foot-row"><span>Container</span><a href="https://github.com/besoeasy/rabta/pkgs/container/rabta" target="_blank" rel="noopener noreferrer">ghcr.io/besoeasy/rabta &#8599;</a></div>
          <div class="foot-row"><span>Releases</span><a href="https://github.com/besoeasy/rabta/releases" target="_blank" rel="noopener noreferrer">rabta releases &#8599;</a></div>
          <div class="foot-docker">
            <span>docker run -d --name rabta -p 127.0.0.1:3232:3232 -v rabta-data:/data ghcr.io/besoeasy/rabta:latest</span>
            <button class="foot-dockcp" type="button" :aria-label="dockerLabel === 'failed' ? 'Copy failed' : 'Copy docker run command'" @click="copyDocker">{{ dockerLabel }}</button>
          </div>
          <a class="foot-cta" :href="repoUrl" target="_blank" rel="noopener noreferrer">Star on GitHub &#8599;</a>
          <p class="foot-card-note">Apache-2.0 licensed. Built in the open by <a href="https://github.com/besoeasy" target="_blank" rel="noopener noreferrer">besoeasy</a> and contributors.</p>
        </div>
      </div>
      <div class="foot-links">
        <div class="foot-id">
          <div class="foot-matrix" role="img" aria-label="Node ID matrix">
            <span v-for="(c, i) in matrix" :key="i" class="foot-cell" :class="{ on: c.on }" :style="c.on ? { background: c.color, borderColor: c.color } : {}"></span>
          </div>
          <div class="foot-idtext">
            <span class="k">This node</span>
            <code :title="nodeId">{{ nodeId || 'Loading node identity\\u2026' }}</code>
            <button class="cp" type="button" aria-label="Copy node ID" :disabled="!nodeId" @click="copyNodeId">{{ copyLabel }}</button>
          </div>
        </div>
        <nav class="foot-social" aria-label="Links">
          <a href="https://github.com/besoeasy/rabta" target="_blank" rel="noopener noreferrer">GitHub <span aria-hidden="true">&#8599;</span></a>
          <a href="https://github.com/besoeasy/rabta/pkgs/container/rabta" target="_blank" rel="noopener noreferrer">Container <span aria-hidden="true">&#8599;</span></a>
          <a href="https://github.com/besoeasy/rabta/releases" target="_blank" rel="noopener noreferrer">Releases <span aria-hidden="true">&#8599;</span></a>
          <a href="https://rabta.space" target="_blank" rel="noopener noreferrer">rabta.space <span aria-hidden="true">&#8599;</span></a>
          <a href="https://github.com/besoeasy/rabta/blob/main/api.md" target="_blank" rel="noopener noreferrer">API reference <span aria-hidden="true">&#8599;</span></a>
          <a href="https://github.com/besoeasy/rabta/blob/main/LICENSE" target="_blank" rel="noopener noreferrer">License <span aria-hidden="true">&#8599;</span></a>
        </nav>
      </div>
      <div class="foot-bar">
        <span>&copy; {{ year }} Rabta &middot; Apache-2.0</span>
        <span class="foot-bar-tag">Store. Sync. Verify.</span>
      </div>
    </footer>
  `,
};
