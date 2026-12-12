export default {
  name: 'protocol-strip',
  template: `
    <section class="sec protocol-section" id="protocol" aria-label="What is Rabta">
      <div class="proto-panel">
        <div class="proto-rail">
          <h2 class="proto-title">What is Rabta?</h2>
          <p class="proto-lede">Rabta is a tiny self-hosted relay for signed events and encrypted blobs. Clients and your private backend meet at one node instead of each other, and nodes sync peer-to-peer. One binary, no account: your app defines what the events mean.</p>
          <span class="proto-meta">6 capabilities &middot; one binary</span>
        </div>
        <div class="proto-rows">
          <article class="proto-row">
            <span class="proto-tile"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 3l7 3v5c0 4.4-3 8.2-7 9-4-.8-7-4.6-7-9V6l7-3z"/><path d="M9 12l2 2 4-4"/></svg></span>
            <div class="proto-body">
              <h3>Signed events</h3>
              <p>Every write is an Ed25519 envelope. The id is the SHA-256 digest, verified before it lands.</p>
            </div>
            <code class="proto-chip">POST /api/v1/events</code>
          </article>
          <article class="proto-row">
            <span class="proto-tile"><svg viewBox="0 0 24 24" aria-hidden="true"><rect x="4" y="10" width="16" height="10" rx="2"/><path d="M8 10V7a4 4 0 0 1 8 0v3"/></svg></span>
            <div class="proto-body">
              <h3>Encrypted blobs</h3>
              <p>Attach content-addressed blobs. Encrypt client-side; the node only ever stores ciphertext.</p>
            </div>
            <code class="proto-chip">PUT /api/v1/blobs</code>
          </article>
          <article class="proto-row">
            <span class="proto-tile"><svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="6" cy="12" r="3"/><circle cx="18" cy="12" r="3"/><path d="M9 12h6M12 9l3 3-3 3"/></svg></span>
            <div class="proto-body">
              <h3>Peer sync</h3>
              <p>Nodes reconcile ranges, pull what they miss, and stay inside the sync battery budget.</p>
            </div>
            <code class="proto-chip">SYNC=peer.example.com</code>
          </article>
          <article class="proto-row">
            <span class="proto-tile"><svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="8"/><path d="M12 8v4l2.5 2.5"/></svg></span>
            <div class="proto-body">
              <h3>TTL &amp; retention</h3>
              <p>Events expire on their own TTL, and storage pressure evicts the least valuable data first.</p>
            </div>
            <code class="proto-chip">expires_at &middot; STORAGE=20GB</code>
          </article>
          <article class="proto-row">
            <span class="proto-tile"><svg viewBox="0 0 24 24" aria-hidden="true"><rect x="3" y="8" width="16" height="8" rx="2"/><path d="M21 11v2M6 11v2"/></svg></span>
            <div class="proto-body">
              <h3>Battery</h3>
              <p>Writes spend a regenerating budget: a built-in rate limit instead of an account system.</p>
            </div>
            <code class="proto-chip">REGEN=2905/s</code>
          </article>
          <article class="proto-row">
            <span class="proto-tile"><svg viewBox="0 0 24 24" aria-hidden="true"><rect x="4" y="4" width="7" height="7" rx="1.5"/><rect x="13" y="4" width="7" height="4" rx="1.5"/><rect x="13" y="10" width="7" height="10" rx="1.5"/><rect x="4" y="13" width="7" height="7" rx="1.5"/></svg></span>
            <div class="proto-body">
              <h3>Dashboard &amp; OpenAPI</h3>
              <p>A live status page at the root, plus an OpenAPI document for agents and client generators.</p>
            </div>
            <code class="proto-chip">GET /api/v1/openapi.json</code>
          </article>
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
