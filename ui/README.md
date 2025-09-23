# ui

The Rabta dashboard: one Vue 3 app served by the Rust binary at `/`.

Everything here is embedded into the binary at build time by
`src/api/ui.rs` and served from `/ui/…`, so the node needs no Node
toolchain, package manager, or network access at runtime.

## Layout

| Path | Purpose |
| --- | --- |
| `index.html` | Page shell, hero, and component tags |
| `styles.css` | The design system (tokens, layout, components) |
| `app.js` | Vue root: starts node polling and registers components |
| `components/` | One Vue component per dashboard panel |
| `lib/` | Shared Vue API, store, formatters, clipboard and motion helpers |
| `vendor/` | Pinned third-party code (see below) |

## Vendored code

No CDN: libraries are committed here and served locally.

- `vendor/vue.global.prod.js` — Vue 3.5.13, MIT (`vendor/LICENSE.vue`)
- `vendor/tweetnacl.min.js` — tweetnacl 1.0.3, public domain (header in file)

To update Vue, download the new `vue.global.prod.js` and `LICENSE` from the
Vue release, replace both files, and update the version noted here. The page
uses the global build so it can compile in-DOM templates without a bundler.

## Conventions

- Components use `template` strings and the global `Vue` build; there is no
  build step.
- Module imports must stay static relative specifiers
  (`import … from './…'`, `../…`). The server rewrites them — transitively,
  hashing each target's served bytes — to versioned URLs
  (`/ui/…?v=<hash>`) so browsers can cache assets immutably while deploys
  still take effect on the next page load. Do not build specifiers
  dynamically (`import(variable)` is not rewritten). The shell also
  gets `modulepreload` hints for the modules reachable from `app.js`,
  derived from this import graph at serve time — no manual list to
  maintain (the entry module itself is loaded by its `<script>` tag).
- Prefer the existing CSS classes over new styles; the design language lives
  in `styles.css`.
- The shared canvas owns an imperative drawing loop inside its component;
  everything else is declarative.
