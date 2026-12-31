<!-- SPDX-License-Identifier: Apache-2.0 -->
# stair docs site

The public documentation, built with [VitePress](https://vitepress.dev). The pages are
plain Markdown, so they also read on GitHub.

## Work on it

```sh
cd docs
npm ci
npm run dev      # local preview with live reload
npm run build    # static site in .vitepress/dist; fails on any dead link
```

## Deploy on Vercel

Import the repository and set:

| Setting | Value |
|---|---|
| Root Directory | `docs` |
| Framework Preset | VitePress |
| Install Command | `npm ci` |
| Build Command | `npm run build` |
| Output Directory | `.vitepress/dist` |

`vercel.json` in this folder holds the same values and turns on clean URLs.

## Look

The theme in `.vitepress/theme/` follows the website (black and white with lime details, Manrope, Inter and Source
Code Pro). The two font files are copies of the console's. The logo, mark and favicon in `public/` come from the website.

To serve the docs under a path, such as `/docs/` behind the website, build with
`DOCS_BASE=/docs/`.

## Rules for pages

- Write from what the code does. Say plainly what is not verified, and mark previews.
- Write about what exists. Leave out what Stair does not have.
- Short sentences, one idea each. Lead with what the reader can do.
- Keep internal design ids and private notes out.
- Mark enterprise pages and sections: an `::: info Enterprise edition` box, and `ee()` in the
  sidebar.
- Link only to other pages in this folder or to public sites.

## The Cloud address

`quickstart.md` and the `Console` link in `.vitepress/config.mts` name the Cloud console's address.
Change both when the domain changes.

## Renaming the product

The display name lives in one place: `const product` in `.vitepress/config.mts`. It
drives the site title, the description and the sidebar. Page bodies spell the name
out, because it also names binaries, crates and `STAIR_*` variables; a rename of
those is a code change, and the pages follow it with a search and replace.

## Public export

The public export manifest does not include `docs/` yet. Add it there before this
folder can ship in the public repository.
