# Admin panel design system

The admin panel uses the Limnos colours, a lake from its depth to its surface, in a layout like Tableau's: a
sidebar of pages on the left, a top bar with the signed-in user, and content shown as panels. It is dark or light
to follow the operating system's setting (`prefers-color-scheme`), or as chosen in the top bar (kept in the browser's
`localStorage` and set on `<html data-theme>` before the page paints). The logo and its rules are in
[`docs/brand/`](brand/README.md). Everything is plain
HTML from the Jinja templates in `control/templates/`, with no front-end build and no static files.

- `design.css`: the tokens and every component. `base.html` includes it in its `<style>` element.
- `base.html`: the layout, the favicon (the small logo, inlined), and the `brand()` macro that draws the logo
  inline: the disk and wordmark take the text colour, so it suits both themes.
- `base.html`'s layout: Signed in, the body is `app` (sidebar, top bar, content); signed out it is
  `auth` (one centred card, for sign-in, invites and errors).
- `tables.html`: filterable tables, using [DataTables](https://datatables.net) 3.1.6 (MIT), vendored in
  `vendor/`.

## Tokens

All colours, sizes and spacing are CSS custom properties on `:root`, named `--dh-*`. Use them rather than
literal values.

| Token | Dark | Light | Use |
| --- | --- | --- | --- |
| `--dh-bg` | `#071c23` | `#f3f7f6` | page canvas |
| `--dh-sidebar` | `#0b2a33` | `#eaf4f3` | sidebar and top bar (the logo's abyss and pale) |
| `--dh-surface` | `#0d2f3a` | `#ffffff` | panels: tables, forms, code |
| `--dh-raised` | `#133c49` | `#e1eceb` | table headers, the current page in the sidebar, badges |
| `--dh-hover` | `#10353f` | `#f0f6f5` | hovered table rows |
| `--dh-line`, `--dh-edge` | `#1c4654`, `#4f8592` | `#d2e1e0`, `#6f9296` | dividers; borders of controls (3:1) |
| `--dh-fg`, `--dh-muted` | `#eaf4f3`, `#9dbbbf` | `#0b2a33`, `#46646b` | text; secondary text |
| `--dh-accent`, `--dh-on-accent` | `#8fd0d8`, `#0b2a33` | `#1f6f7a`, `#ffffff` | glacial or teal: links, focus, the current page, the main action; text on it |
| `--dh-signal` | `#e0a84f` | `#8f5c0e` | sediment amber: queued, running, warnings, secrets shown once |
| `--dh-bad`, `--dh-good` | `#ff7b70`, `#7fdca5` | `#b8382c`, `#1c7442` | failures; successes |
| `--dh-s1` … `--dh-s8` | .25rem to 2rem | | spacing |
| `--dh-control` | 44px | | minimum height of every button, input and select |

The accent is for one thing per view: the action you're most likely to take, or where you are. Amber is the
logo's float: it marks what is in progress or needs attention once, never a fill or decoration. Don't add
other accent colours. Text on every surface meets WCAG AA (4.5:1) in both themes.

## Components

- **Buttons** are quiet outlines. The main action of a form is filled with the accent: a button directly in a `<form>` or
  in a `<fieldset>`, or one with class `primary` (Run now). A button whose action can't be undone gets
  `data-confirm="Question?"`: it asks before the form is sent and turns red on hover. The question opens in
  the page's own dialog (`#confirm` in `base.html`), with Cancel focused and the button's label on the red button. Name
  the object and what happens to it: "Delete the role Analyst? Its 3 users lose what it grants."
- **Forms** that add something are a `<fieldset>` with a `<legend>`. Every control has a `<label>` (or an
  `aria-label` when a visible one would repeat the column header).
- **Status** of a run, a dbt node or a statement is a badge: `<span class="badge success|failed|error|pass|fail|queued|running|warn">`.
- **Alerts**: an error is `<p class="error" role="alert">`; a group of failures is `<div class="error" role="alert">`.
- **Secrets** shown once (tokens, webhook secrets, invite links) are `<pre class="secret">`: an amber border,
  and one click selects all of it.
- **Dates** are wrapped in `<time>`, which keeps them on one line. A full UTC date and time (`2026-12-09 09:00`) within a
  week shows as "3 minutes ago" or "in 2 days", with the exact time on hover; tables sort and filter by the exact one.
- **Copy**: wrap a `<pre>` in `<div class="copy">` and it gets a Copy button. Secrets shown once use it.
- **Breadcrumbs**: a detail page starts with `<nav class="crumbs" aria-label="Breadcrumb">` back to its list.
- **Run timeline** (`run.html`): one row per dbt node in start order, its bar placed by when dbt started and finished
  executing it. Bars take the status colours; tests are dimmed so the models stand out.
- **Lineage** (`run.html`): the run's models, seeds, snapshots and sources from its `manifest.json`, laid out by the
  server as inline SVG, sources on the left. A dot gives the node's result, a red outline a failed node or test.
- **Go to** (⌘K or Ctrl+K, or the button in the top bar) jumps to a page, a lake table, or a run by its number. Pages come
  from the sidebar, so a new page is found once it has a link there; tables come from `/lake` as JSON, fetched when it first opens.
- **Tiles** (`<ul class="tiles">`) are a row of headline figures, on Overview (its health strip) and Workers. A tile
  that needs attention gets `data-alert` (amber) or `data-alert="bad"` (red); a tile may link to the page with details.
- **Warnings**: something degraded but working, such as a Quack server out of rotation, is `<p class="warning" role="status">`,
  amber, next to the red `error` for what failed.
- **Empty states**: when a list is empty, show a sentence in place of the table, saying what would fill it
  and where to start (`<p class="muted">No runs yet. Start one with Run now on the dbt projects page.</p>`).

## Tables

Every table is a panel. A list people need to search gets `data-table` and must have `<thead>` and
`<tbody>`, with no `colspan` rows; the page ends with `{% block scripts %}{% include "tables.html" %}{% endblock %}`.
It then gets a filter box, sortable headers (also by keyboard: Tab to a header, Enter), a row count, and
pages of 50 rows when it is longer. The filter box and drop-downs are kept in the URL (`?q=…&status=failed`), so a
filtered view can be bookmarked or shared. In the header row:

- `<th data-dh-filter>` adds a drop-down of that column's values. Use it on columns with few distinct
  values: project, status, user, action.
- `<th data-orderable="false">` stops sorting on a column of buttons.

Without JavaScript the table shows as it is. Tables full of forms (Users, Roles) aren't filterable.

DataTables is inlined into each page that uses it, about 120 KB, because the control plane serves no
static files. Once it has a static route, serve `vendor/datatables-3.1.6.min.js` from there instead.
The vendored file is the package's `js/dataTables.min.js`, wrapped in `{% raw %}` so Jinja leaves it alone;
to upgrade, replace it the same way and update the version in its name and in `tables.html`.

The Queries page's editor is [CodeMirror](https://codemirror.net/5/) 5.65.21 (MIT), vendored as
`vendor/codemirror-5.65.21.js`: the npm package's `lib/codemirror.js`, `mode/sql/sql.js`, `addon/hint/show-hint.js`
and `addon/hint/sql-hint.js`, concatenated unchanged. At about 490 KB it is too big to inline, so the control plane
serves it at `/vendor/codemirror-5.65.21.js`, cached for good; its CSS (9 KB) is inlined. To upgrade, rebuild the file
the same way, rename it and its route with the new version, and update `queries.html`. Without it, the page falls back to
the plain textarea and the form posts as before.

## Accessibility and phones

- Keyboard: a Skip to content link comes first; focus is an accent-coloured outline on everything.
- Text meets WCAG AA contrast on every surface in both themes; muted text is 8.6:1 (dark) and 5.9:1 (light) on the canvas.
- Below 48rem the sidebar becomes one scrolling row of pages above the content, and tables scroll sideways
  inside their panel instead of widening the page.

## Product standards

Rules every page meets, so the panel reads like the data tools people already know (Snowsight, Databricks SQL,
BigQuery, dbt Cloud). Pages built before these rules are being brought in line in phases; a new page follows them now.
`python3 control/check_templates.py` (run in CI) checks the ones a page can break silently: no `colspan` rows, a
`data-table` has `<thead>` and `<tbody>`, and every `p.error` or `div.error` has `role="alert"`.

- **Navigation by job.** Sidebar groups: Home; SQL (editor, query history, connecting a client); Data (explorer,
  sources); Pipelines (dbt projects, runs); Compute (workers); Admin (users and roles, tokens, audit log, settings).
  Two levels at most: a sidebar page, then tabs inside it. Every object (table, query, run, user, source, worker) has
  its own URL and can be reached from Go to.
- **Page anatomy.** Breadcrumbs, then the title with its status badge, a one-line description (at most 120
  characters), the main action at the top right, tabs, then the content. Longer explanation goes in a closed
  `<details>` ("How this works") under the description, or in these docs. Creating something opens its own page,
  not a form under the list.
- **Words.** One name per thing, from the glossary below, in the UI, the docs and error messages alike. Sentence
  case. A button is a verb naming its object: "Add source", "Revoke token".
- **Lists.** Every list is a filterable table (see Tables). Its first column is the object's name, linked to its
  page. Row actions sit in one last column, two at most. Numbers are right-aligned with thousands separators; sizes
  in KiB, MiB, GiB; durations as 1h 4m.
- **States.** Five, each designed:
  - empty: what would be here and how to add it, as a sentence in place of the table;
  - loading: anything slower than a second shows progress ("Running · 2.4 s", with Cancel where it can be cancelled);
  - error: what failed, the likely cause and what to do, with the raw message after it;
  - stale or degraded: a page that refreshes itself says when it last did and offers Pause; degraded but working is
    a `warning`;
  - no access: name the grant that's missing and who can give it.
- **Status words.** queued, running, succeeded, failed, cancelled, warning, disabled, unknown. Each is a badge with
  its word; amber is for running and attention only, red for failed only. Today's `success`, `ok`, `up`, `enabled`
  and `mounted` all mean succeeded and are shown with the `success` class; they are renamed as their pages move to
  this list.
- **Forms.** Label above the field, help under it, a server error next to the field it concerns, and what was typed
  kept after an error. What can't be undone asks first and names the object and the consequence.
- **Time.** Stored and sorted in UTC. A table's time columns say "(UTC)" in their header until a page carries one
  "Times in UTC" note; relative within a week, with the exact time on hover (see Dates).
- **Accessibility.** As below: AA contrast, 44px controls, visible focus, a skip link, reduced motion. A region that
  refreshes itself announces only a one-line summary (`aria-live="polite"`), never a whole table.

## Glossary

| On screen | In the code | Means |
| --- | --- | --- |
| Worker | Quack server (`quack/`) | A DuckDB server that runs queries; shown as "Worker", with "Quack server" beside it where that helps |
| Coordinator | gateway (`gateway/`) | The Flight SQL entry point: checks grants, queues statements and sends them to workers |
| dbt runner | dbt worker (`worker/`) | A process that takes one dbt run at a time |
| Query | statement | One SQL statement, from the editor or any client |
| Lake | DuckLake catalog `lake` | The lake's schemas and tables |
| Source | connector with role source | An outside database mounted read-only as a catalog of the same name |
| Destination | connector with role destination | An outside database or bucket kept for Limnos to write to |
| dbt project | project | A Git repository of dbt models, with its schedule and webhook |
| Run | run | One execution of a dbt project |
| Token | SQL token, CI token | A bearer credential for clients; a CI token belongs to a project's service account |

The pages use these names. Where a row names a worker or coordinator, a muted "Quack server" or "gateway" after it
ties it to the logs.

## Page layout

- `macros.html` holds the shared pieces; import it with `{% import "macros.html" as ui %}`.
  `ui.head(title, href, label)` is the page title with its one primary action at the right;
  `ui.tabs(items, current)` is a row of link tabs, each `(key, href, label)`, the current one marked `aria-current`.
- A list page has no create form. Its primary action links to the form's own page (`/projects/new`, `/users/new`,
  …), which posts where the old form did. The top bar's **+ New** menu lists the same pages, filtered by permission.
- Tabs are links (`?tab=`), so they work without script and survive the page's own refresh.
- The account menu holds the theme, password, own tokens and Sign out.
- `ui.tree(schemas, sources, manage, at)` is the Data explorer's catalog → schema → table tree, in `<details>`, with the
  branch holding the current page open. Every Data page shows it beside its content.
