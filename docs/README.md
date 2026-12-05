# RedDB documentation

Edit the public pages in [site/](site/). The site uses plain HTML and CSS. Its fonts, marks, and design tokens are vendored in [site/vendor/design-system/](site/vendor/design-system/). The receipt records the upstream release, bundle checksum, and source path for each asset.

The previous documentation lives in [legacy/](legacy/). Tests and generators still read some archived files, including the contract matrices and the source of the public `/llms.txt` endpoint.

## Preview

From the repository root, run `python -m http.server 8000 --bind 127.0.0.1 --directory docs/site` and open `http://127.0.0.1:8000/` to preview the HTML pages. Run `node --test scripts/docs-site.test.mjs` to check the design assets and old Docsify bookmarks.

The manual [Pages workflow](../.github/workflows/docs.yml) assembles the full site from `docs/site/`, the browser playground build at `/browser/`, and the generated reference at `/llms.txt`.
