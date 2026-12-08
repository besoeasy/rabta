export default {
  name: 'protocol-strip',
  template: `
    <section class="sec protocol-section" id="protocol" aria-label="What is Rabta">
      <div class="sec-head"><h2>What is Rabta?</h2><span class="meta">6 capabilities &middot; one binary</span></div>
      <p class="proto-lede">Rabta is a tiny self-hosted relay for signed events and encrypted blobs. Clients and your private backend meet at one node instead of each other, and nodes sync peer-to-peer. One binary, no account: your app defines what the events mean.</p>
      <div class="proto-grid">
        <article class="proto-feat">
          <div class="proto-top">
            <span class="proto-num">01</span>
            <svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 3l7 3v5c0 4.4-3 8.2-7 9-4-.8-7-4.6-7-9V6l7-3z"/><path d="M9 12l2 2 4-4"/></svg>
          </div>
          <h3>Signed events</h3>
          <p>Every write is an Ed25519 envelope. The id is the SHA-256 digest, verified before it lands.</p>
          <div class="proto-foot"><code>POST /api/v1/events</code></div>
        </article>
        <article class="proto-feat">
          <div class="proto-top">
            <span class="proto-num">02</span>
            <svg viewBox="0 0 24 24" aria-hidden="true"><rect x="4" y="10" width="16" height="10" rx="2"/><path d="M8 10V7a4 4 0 0 1 8 0v3"/></svg>
          </div>
          <h3>Encrypted blobs</h3>
          <p>Attach content-addressed blobs. Encrypt client-side; the node only ever stores ciphertext.</p>
          <div class="proto-foot"><code>PUT /api/v1/blobs</code></div>
        </article>
        <article class="proto-feat">
          <div class="proto-top">
            <span class="proto-num">03</span>
            <svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="6" cy="12" r="3"/><circle cx="18" cy="12" r="3"/><path d="M9 12h6M12 9l3 3-3 3"/></svg>
          </div>
          <h3>Peer sync</h3>
          <p>Nodes reconcile ranges, pull what they miss, and stay inside the sync battery budget.</p>
          <div class="proto-foot"><code>SYNC=peer.example.com</code></div>
        </article>
        <article class="proto-feat">
          <div class="proto-top">
            <span class="proto-num">04</span>
            <svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="8"/><path d="M12 8v4l2.5 2.5"/></svg>
          </div>
          <h3>TTL &amp; retention</h3>
          <p>Events expire on their own TTL, and storage pressure evicts the least valuable data first.</p>
          <div class="proto-foot"><code>expires_at &middot; STORAGE=20GB</code></div>
        </article>
        <article class="proto-feat">
          <div class="proto-top">
            <span class="proto-num">05</span>
            <svg viewBox="0 0 24 24" aria-hidden="true"><rect x="3" y="8" width="16" height="8" rx="2"/><path d="M21 11v2M6 11v2"/></svg>
          </div>
          <h3>Battery</h3>
          <p>Writes spend a regenerating budget: a built-in rate limit instead of an account system.</p>
          <div class="proto-foot"><code>REGEN=2905/s</code></div>
        </article>
        <article class="proto-feat">
          <div class="proto-top">
            <span class="proto-num">06</span>
            <svg viewBox="0 0 24 24" aria-hidden="true"><rect x="4" y="4" width="7" height="7" rx="1.5"/><rect x="13" y="4" width="7" height="4" rx="1.5"/><rect x="13" y="10" width="7" height="10" rx="1.5"/><rect x="4" y="13" width="7" height="7" rx="1.5"/></svg>
          </div>
          <h3>Dashboard &amp; OpenAPI</h3>
          <p>A live status page at the root, plus an OpenAPI document for agents and client generators.</p>
          <div class="proto-foot"><code>GET /api/v1/openapi.json</code></div>
        </article>
      </div>
      <div class="proto-links">
        <a href="https://github.com/besoeasy/rabta/blob/main/api.md" target="_blank" rel="noopener noreferrer">API reference</a>
        <a href="/api/v1/openapi.json" target="_blank" rel="noopener noreferrer">OpenAPI</a>
        <a href="#agent">Use with an agent</a>
      </div>
    </section>
  `,
};
