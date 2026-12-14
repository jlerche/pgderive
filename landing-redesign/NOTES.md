# Landing page: open layout

Implementation notes for restyling the pgderive.com landing page (`web/`).
They're written against `main` at `a90f19a`.

The visual reference is `mockup.html` in this folder. It's a standalone page,
so open it in a browser and check it in light and dark mode. The same page is
published privately at https://claude.ai/artifact/WX1ZYMQ5SrEdGAMRkHRrJV.
The mockup shows layout, spacing and copy; build it from the existing React
component and the shared theme, not by pasting its HTML.

## Goal

Make the page look like a typical infrastructure product site (vercel.com,
materialize.com) instead of a component demo. The main change: **stop boxing
content**. Today almost every block is a bordered card with a shadow: the hero
example, three workflow cards, three guarantee cards, three requirement cards
and the early-access card, about 11 in all. In the new layout:

- Text, headings, lists and forms sit directly on the page background.
- Only **product visuals** get a frame (border, 12px radius, soft shadow). There
  are exactly three: the hero SQL/result example, the how-it-works diagram, and
  a new psql session.
- Sections are separated by generous vertical padding and a full-width 1px
  hairline (`border-top: 1px solid var(--border)` on each section after the
  first), not by boxes.
- Section headings make a claim ("Consistent with every committed
  transaction.") instead of acting as labels ("What you can rely on").

## Constraints

- Keep using `design/theme.css` tokens, Geist and Geist Mono via fontsource,
  and `lucide-react` icons. Don't add dependencies.
- **No links to the repository** (GitHub, the SQL support doc on GitHub, and
  so on). `a90f19a` removed them on purpose. The mockup has none.
- **Don't mention a PostgreSQL version** anywhere on the page. Remove the
  existing "PostgreSQL 17" checklist item.
- Keep the waitlist behaviour exactly as it is: the `EarlyAccess` fetch logic,
  the status messages, `maxLength`, `required` and the privacy note. Only its
  layout changes.
- Keep the conditional footer Contact link (`VITE_CONTACT_EMAIL`).
- Keep the existing `index.html` metadata (OG tags, favicon). Update
  `web/public/preview.png` only if you choose to; it isn't required.
- Follow the repo workflow in `AGENTS.md`: run `./scripts/check.sh` and get a
  sub-agent review before committing.

## Page structure (top to bottom)

### 1. Header (mostly unchanged)
- Keep the sticky header with its translucent, blurred background, 56–60px tall.
- Left: wordmark. Right: muted text links "How it works" (`#how-it-works`) and
  "Requirements" (`#requirements`), then an outline "Live demo" button with
  `ArrowUpRight`.
- Below about 620px, hide the text links and keep the Live demo button.

### 2. Hero, a two-column split
Left column, unframed:
- A small status line instead of the bordered pill: a 6px green dot
  (`--success`) followed by "Early access is open" in 13px muted text. No border.
- `h1` on one line of markup: "Keep your query results current." The current
  `<span>` with `display:block` forces a line break; drop it and let
  `text-wrap: balance` decide.
- Lead paragraph (17–19px, muted, max about 46ch): "Pgderive applies each
  committed change to your query results, so they stay up to date without
  `REFRESH MATERIALIZED VIEW`. Read them with ordinary SQL." Render the command
  as inline `<code>`.
- Buttons: primary "Get early access" with `ArrowRight` and outline "Live demo"
  with `ArrowUpRight`. Use the large size: 40px tall, 20px horizontal padding.
- Below the buttons, three muted 13px items, each with a green `Check` icon:
  "Standard logical replication", "Results in your database", "Read with
  ordinary SQL".

Right column, the **framed** example (keep the `Example` component; restyle it):
- A header strip with `FileCode` and `revenue_by_customer.sql` on the left and
  "PostgreSQL" muted on the right.
- The SQL, with `--syntax-keyword` for keywords:
  ```sql
  SELECT customer_id,
         SUM(amount_cents) AS revenue_cents
  FROM   orders
  GROUP BY customer_id;
  ```
- Event row: a small rounded-full `INSERT` tag (green text on a soft green
  background, mono 11px), then "orders · customer 1042 · $25.00 · committed".
- "Result table" label, then a table with columns `customer_id`, `before` and
  `revenue_cents`, and three rows: 1042 (18,400 → 20,900 +2,500, highlighted),
  1089 (9,600 → 9,600) and 1107 (7,250 → 7,250).
  - Left-align `customer_id` and set it in mono. Right-align the numbers with
    `tabular-nums` and thousands separators.
  - Remove the header-row top border.
- Motion: every 5 seconds, the changed row flashes a stronger green and settles
  back to the soft green, and the INSERT tag shows a brief ring. Wrap it in
  `@media (prefers-reduced-motion: no-preference)`. At rest, the row must
  already show the soft green.

Hero padding is about `clamp(56px, 9vw, 112px)` top and bottom. Columns are
roughly `1fr / 1.05fr` with a 40–88px gap, stacking below about 860px.

### 3. How it works (`id="how-it-works"`)
- Open intro: `h2` "Only the results a commit affects are updated." and a lead
  paragraph: "Pgderive follows each committed transaction from the WAL to your
  result table and updates the affected results, nothing more."
- One **framed** diagram replaces the three workflow cards. Inside the frame is
  a 5-column grid: stage, wire, stage, wire, stage.
  - Each stage has a small node box: 6px radius, `--border`, `--background`
    fill. It holds an icon and bold name with a mono 12px muted subtitle:
    - `Database` "Source tables", subtitle `orders, customers`
    - `Cpu` "Pgderive engine", subtitle `retained query state`. This node is
      inverted: `--primary` background, `--primary-foreground` text. It's the
      single emphasis on the diagram.
    - `Table2` "Result table", subtitle `pgderive_query_8.results`
  - Under each node, a mono 12px step label ("1 · Read", "2 · Compute",
    "3 · Publish"), then 14px muted text. Reuse the existing `workflow` copy
    for those descriptions.
  - Wires are dashed 1px lines with a small arrowhead, vertically aligned with
    the nodes. With motion allowed, a 7px green dot travels along each wire
    (about 2.4s loop, the second wire offset by half).
  - Below 760px, stack the stages vertically and turn the wires vertical with
    the arrowhead pointing down. Hide the travelling dot there.
- A footer strip inside the frame, above a hairline, with two muted items:
  "Joins and aggregates supported" and "Query state kept in S3-compatible
  storage".
- Remove the old `.step-icon` squares, `.step-label` and the `workflow` card
  markup.

### 4. Guarantees, open columns
- `h2` "Consistent with every committed transaction." with the lead "Results
  move from one committed state to the next. Nothing partial, nothing skipped
  after a restart."
- Three columns with **no border, background or shadow**. Each has a 16px
  icon in `--foreground`, an `h3` and 15px muted text:
  - `Layers` "Transaction boundaries": "Results reflect complete source
    transactions in commit order. A reader sees the old result or the new one,
    never half of a change."
  - `ArrowDownToLine` (or `Save`) "Durable progress": keep the existing copy.
  - `RotateCcw` "Restart recovery": keep the existing copy.
- Column gap is about `clamp(28px, 5vw, 64px)`. Stack below about 860px.

### 5. New section: read results like any table
- A two-column split, the same pattern as the hero but with text on the left
  and the frame on the right. (Alternating sides is optional; keep it simple.)
- Left: `h2` "Read results like any other table." and the lead "Results land in
  an ordinary PostgreSQL table. Query it from your app, join it, index it, or
  point a BI tool at it. No new client or protocol."
- Right: a **framed** psql session. The header strip has a `SquareTerminal` or
  `Terminal` icon with "psql" and three muted dots on the right. The body is a
  `<pre>`:
  ```
  app=> SELECT customer_id, revenue_cents
    ->  FROM pgderive_query_8.results
    ->  ORDER BY revenue_cents DESC LIMIT 3;

   customer_id | revenue_cents
  -------------+---------------
          1042 |         20900
          1089 |          9600
          1107 |          7250
  (3 rows)
  ```
  Colour the prompts muted and the SQL keywords with `--syntax-keyword`.
- Confirm that "index it" is accurate, meaning users can add their own indexes
  to result tables. If not, drop those two words.

### 6. Requirements (`id="requirements"`), a plain two-column layout
- Left: `h2` "Runs beside your PostgreSQL." and a ruled checklist: each item is
  a row with a hairline above it and one below the last item, a green `Check`
  icon and 15px text, with no card:
  - `wal_level=logical`
  - A role with replication privileges
  - A publication with `REPLICA IDENTITY FULL` on its source tables
- Right: three open note blocks, each an `h3` plus 15px muted text, about 28px
  apart:
  - "Supported SQL": "Supported SELECT queries, including joins and aggregates."
    (no link)
  - "Compared with materialized views": "`REFRESH MATERIALIZED VIEW` reruns the
    whole query. Pgderive reads committed changes and updates only the affected
    rows."
  - "Compared with triggers": "Triggers run inside your write transaction and
    add to its latency. Pgderive works asynchronously from the WAL, outside
    your write path." **Confirm this wording** with the product owner before
    shipping; it's new copy.
- Move the old sentence "The worker writes results back to PostgreSQL and
  stores immutable query state in S3-compatible object storage." out of this
  section. The diagram footer now covers it.

### 7. Early access (`id="early-access"`), open and centred
- Remove the `card` class and the box. Keep a section hairline above it.
- Centred `h2` "Get early access." and the lead "Join the list for launch
  updates and early access invitations."
- Form: one row, max width about 440px, centred. The email field has a `Mail`
  icon inside it and is 40px tall with a transparent background, a 1px
  `--border` border and the control shadow. "Join the waitlist" is a primary
  40px button. Visually hide the "Email address" label but keep it for screen
  readers.
- Below the form, a centred 13px muted line: the privacy note, then the
  status/success messages in the same place (the existing `role="status"`).

### 8. Footer (unchanged apart from spacing)
Wordmark, "Live demo", the conditional "Contact", and "© 2026 Pgderive". Use
13px muted text with a hairline above.

## Styling rules

| Thing | Value |
|---|---|
| Content width | `max-width: 1120px` plus a 32px gutter (16px below 700px) |
| Section padding | `clamp(64px, 10vw, 120px)` top and bottom |
| Section separator | full-width 1px `--border` hairline; no boxes |
| `h1` | `clamp(40px, 6vw, 64px)`, weight 600, `letter-spacing: -.04em`, `line-height: 1.04` |
| `h2` | `clamp(30px, 4vw, 44px)`, weight 600, `-.035em`, `max-width: 18ch` |
| `h3` | 16px, weight 600 |
| Lead text | 17–19px, `--muted-foreground`, `max-width: 46ch` |
| Body text in columns | 15px, line-height 1.6, muted |
| Frames | 1px `--border`, 12px radius, near-background fill (light `#fafafa`, dark about `#111113`), soft two-layer shadow |
| Buttons | 36px (header), 40px (hero and CTA); weight 500; 6px radius |
| Inline code | mono, `.88em`, `--muted` background, 4px radius |
| Headings | `text-wrap: balance` |

Delete the classes that become unused: `.cards`, `.card` usage on the landing
page, `.step-icon`, `.step-label`, `.section-description`, `.badge` (if nothing
else uses it), `.workflow`, `.requirements`, and the old `.early-access` card
styles.

The mockup defines its own colour variables only because it's standalone. In
`web/`, map them to the shared tokens:

| Mockup variable | Shared token |
|---|---|
| `--frame` | New. Add a landing-local `--frame: light-dark(#fafafa, #111113)`, or reuse `--card` if the contrast is enough |
| `--success-soft` | `color-mix(in srgb, var(--success) 10%, var(--card))` |
| `--keyword` | `--syntax-keyword` |

**Optional shared-theme follow-up (separate change):** `--input` in
`design/theme.css` is still mid-grey (`#8d8d96`, or `#686872` in dark mode),
which makes outline buttons and inputs darker than every other border. In
shadcn, `--input` equals `--border`. The mockup uses `--border` for the email
field and outline buttons. Changing `--input` globally also affects the
dashboard, so treat it as its own change.

## Acceptance checks

- At 1440, 1024 and 375px, in both light and dark mode:
  - no horizontal page scroll;
  - the hero stacks cleanly on a phone;
  - the diagram turns vertical below 760px;
  - the psql block scrolls inside its own frame if it's too wide.
- Exactly three framed elements on the page: the hero example, the diagram and
  the psql session. No other borders around content.
- No "PostgreSQL 17" or other version text. No GitHub or repository links.
- The waitlist still posts to `/api/early-access` and shows the same status
  messages. Keyboard focus is visible on every link, button and the input.
- With `prefers-reduced-motion: reduce`, nothing animates and the highlighted
  row is still visible.
- `./scripts/check.sh` passes, and `npm run build --prefix web` succeeds.
