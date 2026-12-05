# RedDB documentation

Edit the landing page and reader content in [pages/](pages/). The [site builder](../packages/docs-site/build.mjs) combines the templates with selected type and algorithm references from [legacy/](legacy/). The archive also supplies the contract matrices and the public `/llms.txt` reference.

The [site assets](site/vendor/design-system/) and [native UI components](../packages/browser-example/vendor/docs-ds/) have receipts for the pinned RedDB Design System release. The landing uses spacious density. Reader pages use comfortable density and the developer console and data explorer use tiny density.

## Preview

From the repository root, build the browser tools and serve the assembled site locally.

```sh
pnpm install --frozen-lockfile --ignore-scripts --filter @reddb-io/docs-site --filter @reddb-io/browser-example...
pnpm --filter @reddb-io/browser-example build
node packages/docs-site/build.mjs
python -m http.server 8000 --bind 127.0.0.1 --directory dist/docs
```

Open `http://127.0.0.1:8000/`. The [manual Pages workflow](../.github/workflows/docs.yml) tests the assembled pages and their Wasm examples before deployment.
