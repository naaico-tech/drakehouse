# Limnos website (prototype)

A static prototype of the public Limnos website: plain HTML and one stylesheet, with no build step.

| Page | File |
|---|---|
| Home | `index.html` |
| Features | `features.html` |
| How it works | `how-it-works.html` |
| Get started | `get-started.html` |
| Community and contact | `community.html` |

Open `index.html` in a browser to view it. The header and footer are repeated in each page; change them in all five.

Colours, the logo and the Outfit typeface come from [`docs/brand/`](../docs/brand/README.md). The contact form on `community.html` is a placeholder and sends nothing.

## Hosting

`amplify.yml` at the repository root points AWS Amplify Hosting at this folder (`appRoot: website`) and serves it as is. Amplify isn't set up yet.
