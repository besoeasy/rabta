import { computed, onUnmounted, ref } from '../lib/vue.js';
import { node } from '../lib/store.js';
import { copyText } from '../lib/copy.js';

export default {
  name: 'agent-prompt',
  setup() {
    const promptEl = ref(null);
    const addressEl = ref(null);
    const nodeUrl = location.origin;
    const donate = computed(() => node.data?.donate ?? null);
    const promptLabel = ref('Copy');
    const donateLabel = ref('Copy');
    let promptTimer = 0;
    let donateTimer = 0;

    const flash = (labelRef, timer, text) => {
      clearTimeout(timer);
      labelRef.value = text;
      return setTimeout(() => { labelRef.value = 'Copy'; }, 1600);
    };

    const copyPrompt = async () => {
      const result = await copyText(promptEl.value?.innerText ?? '', promptEl.value);
      promptTimer = flash(promptLabel, promptTimer, result === 'copied' ? 'Copied' : result === 'selected' ? 'Select & copy' : 'Copy failed');
    };
    const copyDonate = async () => {
      const result = await copyText(addressEl.value?.textContent ?? '', addressEl.value);
      donateTimer = flash(donateLabel, donateTimer, result === 'copied' ? 'Copied' : result === 'selected' ? 'Select & copy' : 'Copy failed');
    };

    onUnmounted(() => { clearTimeout(promptTimer); clearTimeout(donateTimer); });
    return { promptEl, addressEl, nodeUrl, donate, promptLabel, donateLabel, copyPrompt, copyDonate };
  },
  template: `
    <section class="sec agent-section" id="agent" aria-label="Agent prompt">
      <div class="sec-head"><h2>Use Rabta with an AI agent</h2><span class="meta">prefilled prompt</span></div>
      <p class="note agent-lede">Copy this prompt into your AI agent. It is prefilled with this node&rsquo;s URL.</p>
      <div class="agent-card">
        <div class="agent-bar">
          <span class="agent-tag"><i aria-hidden="true"></i> prompt</span>
          <button class="copy-button" type="button" @click="copyPrompt">{{ promptLabel }}</button>
        </div>
        <pre class="agent-prompt" ref="promptEl">Use Rabta for this task. Read the project and API documentation at
https://github.com/besoeasy/rabta.

Use the Rabta node at <span>{{ nodeUrl }}</span>. Follow the repository's instructions to create an identity, sign and publish
events, query for updates, and attach encrypted blobs when needed. <span style="color:var(--amber)">Treat all
data on this node as public. Never publish secrets or personal data in plain
text;</span> if anything is sensitive, <span style="color:var(--accent)">encrypt it client-side inside \`data\` (and use
encrypted blobs for files) before publishing.</span></pre>
        <div class="agent-foot">
          <span class="agent-support" v-if="donate">
            <span>Donate BTC</span>
            <a :href="'bitcoin:' + donate" :title="'Donate BTC: ' + donate" rel="noopener noreferrer"><code ref="addressEl">{{ donate }}</code></a>
            <button class="copy-button" type="button" @click="copyDonate">{{ donateLabel }}</button>
          </span>
          <span class="agent-links">
            <a href="https://github.com/besoeasy/rabta/blob/main/api.md" target="_blank" rel="noopener noreferrer">API reference</a>
            <a href="https://github.com/besoeasy/rabta" target="_blank" rel="noopener noreferrer">GitHub</a>
            <a href="https://github.com/besoeasy/rabta/blob/main/LICENSE" target="_blank" rel="noopener noreferrer">License</a>
          </span>
        </div>
      </div>
    </section>
  `,
};
