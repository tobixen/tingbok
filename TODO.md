Tingbok owns the category *data* — the vocabulary, the sources, the hierarchy,
the translations.  How an inventory consumes it is `~/inventory-md/docs/TODO.md`.
The items below marked *(from inventory-md)* were migrated on 2026-08-13 from
that project's `docs/TODO-CATEGORIES.md`, which has been retired.

## Consistency

* ~~Use path-derived broader/narrower consistently in vocabulary.yaml~~ —
  **done** (7dfedcc, May 2026: `tingbok condense-vocabulary` stripped 99
  entries; 2026-12-19: a test now fails if one comes back, and the file's
  header says what to leave out).  What the loader derives is exactly this:
  a path-style id's prefix is its parent unless `broader` is given, and
  `narrower` is the inverse of `broader` (only `_root` lists it).  The
  example asked for — `potatoes` under both `food/staples` and
  `food/vegetables` without a `broader` list — has nothing to derive from: a
  concept has one id, so one path, and two parents must be spelt out.  Left
  open, belonging to the canonical-id item below:
  * Explicit `broader` *replaces* the path parent rather than adding to it, so
    `food/spices: [food, food/condiments]` and
    `construction/lumber: [construction, wood]` repeat their prefix.  Making
    it additive would shorten those two but also add a parent to the three
    whose prefix is not a parent: `food/caviar` (under `food/roes`),
    `food/nuts` (under `food/snacks`) and `hardware/nut` (under `fasteners`;
    its prefix only disambiguates, per the slug rule).  Decide whether a `/`
    in an id means "parent" or "disambiguator" first.
  * `condense-vocabulary` drops every non-`_root` `narrower`, including one
    with no `broader` counterpart, silently: 7dfedcc lost `food/spices/herb`
    → `food/spices/thyme` that way (restored 2026-12-19 as thyme's
    `broader: [food/spices, food/spices/herb]`).  It could move such an edge
    into the child's `broader` instead, or refuse.
* Sometimes canonical IDs are given like a path with a slash, and sometimes they are given as a single word.  I'd like some consistency here too.  Perhaps it's good to keep slashes in canonical IDs in case the same word gets added for a different concept at some point in the future, but it's probably not needed with many parts in the canonical ID.  It could be `staples/potatoes` or `food//potatoes`, but not `food/staple/potatoes` maybe.  We'd also need some heuristics to relatively deterministicly find a canonical ID of a concept that isn't defined in vocabulary.yaml but decided from the sources.
* Dashes vs underscores vs spaces in the canonical ID.  It seems to be a bit arbitrary now.  I think we should stick to dashes.
* Plural vs singular.  We should have some consistency there, too.
* *(from inventory-md)* **A canonical name rule.**  A category has many names even
  within one language and disregarding aliases: potato / potatoes /
  `food/vegetable/potatoes` / `food/staples/potatoes`; seal as `food/meat/seal`,
  `toy/stuffed/seal` and `hardware/plumbing/seal`.  Proposed rule: take as many
  legs of the path as needed to disambiguate, counting **from the end** — so
  `soybeans` and `potatoes`, but `meat/seal`, `toy/stuffed/seal`,
  `plumbing/seal`.  The inventory should not have to write full paths, should not
  see random-looking IDs, and the name should be localisable.
  The Norwegian inventory motivates the same question from the other side: is
  `jul/belysning` a different category from `belysning`, or the same one under a
  seasonal path?  (`jul/julebelysning` avoids the question but reads redundant.)
  Note the specimen is gone — `~/furusetalle9-inventory` now uses
  `elektronikk/belysning`, bare `belysning` and `jul/elektronikk`, no
  `jul/belysning` — so this needs a fresh example before it can be tested.
* *(from inventory-md)* **IDs for categories not in the vocabulary.**  GPT has
  numeric IDs, AGROVOC and Wikidata have UID schemes.  Concepts outside the
  vocabulary cannot have a persistent ID, but could carry a temporary one, kept
  as long as some inventory still uses the category.

## EAN names flip between two writers

The data auto-commits `95a4592` and `71ae92d` (2026-10-08, 41 seconds
apart) overwrote each other's product names for several EANs: a short
receipt name ("Чудно Прясно мляко 3.7%") and a richer curated one
("Верея Чудно прясно мляко 3.7% 1л / fresh milk") replaced each other.
The richer name ended up on top this time.  Find out which clients
write names via `PUT /api/ean` (receipt importer vs. the shopping
pipeline) and whether a shorter receipt name should ever overwrite a
longer curated one.

## EAN pattern matching

Sometimes the EAN itself cannot be looked up, but the first digits can still tell a lot of information.  Add some logic here.

The barcode lookup script in ~/inventory-md/scripts should be updated to use tingbok

## Canonical tingbok URLs *(from inventory-md, important)*

Concepts should be identified by a canonical tingbok URL, and clients should
fetch categories *by* that URL starting from the virtual `_root` category, rather
than pulling the whole of `/api/vocabulary`.  There is no such thing as a
canonical tingbok URL today.  See `docs/canonical-urls.md` for the proposed
scheme and the redesigned batch-resolve API.

Partly landed already: inventory-md calls `POST /api/vocabulary/resolve` with the
labels it actually uses (`resolve_vocabulary_from_tingbok()`), which is the
batch-resolve half.  The canonical-URL half is untouched.

Some concepts in `vocabulary.yaml` carry a `uri` field; that value may safely be
overwritten by the canonical tingbok URL.

Also consider a canonical — though not necessarily persistent — tingbok URL for
*cached* concepts, i.e. ones resolved from sources rather than declared in
`vocabulary.yaml`.

## Serve hierarchy answers instead of making clients compute them *(from inventory-md)*

From `~/inventory-md/docs/code-review-2026-05-08.md`, still open at the
2026-06-11 review, which called it "the biggest architectural ROI".

`GET /api/vocabulary` returns a flat concept list that every client then has to
re-structure, so hierarchy knowledge leaks outward and gets reimplemented — and
reimplemented subtly differently each time. inventory-md's `vocabulary.py`
carries a `build_category_tree()` with its own rules for inferred hierarchy and
stub nodes; if tingbok changes how hierarchy works, that breaks silently.

* ~~**`GET /api/concept/{id}/ancestors`**~~ — **done 2026-09-01**, as
  `GET /api/ancestors/{concept_id}`. Breadth-first over `broader`, all parents
  reported, cycles broken, and a concept with no `broader` falls back to its
  path prefix when that prefix is itself a concept. It went through
  `/api/vocabulary/{id}/ancestors` first and that was wrong: concept ids are
  paths, so it collides with a concept called `x/ancestors`, and resolving the
  collision either way leaves one of the two with no URL at all.
* **Serve a pre-built tree**, not just a flat list, so `build_category_tree()`
  becomes glue rather than a second implementation. This is the one that would
  actually let the client delete code — but note what the ancestors endpoint did
  *not* buy: inventory-md generates a `vocabulary.json` that a static web UI
  reads with no server in the loop, so `build_category_tree()` has to keep
  working with tingbok unreachable no matter what this API grows. Serving a tree
  makes tingbok authoritative; it does not delete the client's copy.
* ~~**Own the source names.**~~ **Done 2026-09-01**: `tingbok/sources.py` holds
  the one registry (name, label, hosts or URI prefixes, homepage) and
  `GET /api/sources` serves it. `skos.uri_to_source()` re-exports it and
  `cli.py`'s two inline prefix chains are gone, so tingbok itself no longer had
  three copies either. Note this partly settles **"Use https for source URIs,
  always"** under *Source handling* below: matching on host means the spelling
  no longer changes how a URI is classified. Normalising what is *stored* is
  still open.
* **Own the language fallback chains.** ~~inventory-md ... still hardcodes a
  separate copy~~ — re-checked 2026-09-01 and there is no duplication left to
  remove: inventory-md deleted its language-fallback subsystem entirely (v0.15.0
  "Removed"), and tingbok's `_LANGUAGE_FALLBACKS` in `app.py` is now the only
  copy anywhere. Serving it over the API would be building an endpoint with no
  caller. Leave it until something asks.

The client-side deletions this enables are tracked in
`~/inventory-md/docs/TODO.md`.

## Tingbok-sourced concepts with no parent *(from inventory-md)*

Measured in `~/solveig-inventory/vocabulary.json` on 2026-08-13 (generated
2026-08-06 against a tingbok returning 200): 342 of 1736 concepts sit at the root
of the tree, 132 of them tingbok-sourced.  So a fifth of the hierarchy is not a
hierarchy, and the inventory's category browser shows `comma_splice`, `brunost`
and `dolmas` as top-level entries.

This replaces an older, vaguer claim ("quite some regressions after the latest
rounds of work") that was carried for months without a number attached.  The
remaining 89 unparented concepts are inventory-sourced — labels tingbok resolved
to nothing — and are tracked in inventory-md.

Re-measured 2026-09-01 against the same file: 353 roots of 1736, of which 134
tingbok-sourced, 121 inferred and 98 inventory-sourced.  Drifting upward, i.e.
nothing has been eroding it.

Re-measured 2026-12-23 against the same file, regenerated 2026-12-12: 156
roots of 8662 concepts, 38 tingbok-sourced (96 inferred, 22 inventory).  Nine
of the 38 are real top-level categories.  Of the other 29:

* Already parented in the vocabulary, the file just predates it (production
  answers them): `teriyaki`, `potatoes-instant,instant-mashed-potato`,
  `t_shirt`, `olive_oil`, `pflanzliche_lebensmittel_und_getränke`.
  Regenerate the inventory's `vocabulary.json` before measuring again.
* Given a parent in the vocabulary on 2026-12-23: `cable-lug`, `exhaust_hose`,
  `first_aid_kit`, `french-press`, `jerry-can`, `jigsaw_puzzle`,
  `snorkel_mask`, `dolmas`, `vegan_sauces`, `vegetarian_sauces`, and
  `plant_based_foods_association` (what the label "plant based foods" was
  answered with; it is a label of `food/plant-based` now).
* Upper-ontology stubs, intermediate nodes of a source path rather than
  anything an inventory uses: `product`, `artificial-object`, `heritage`,
  `specialized-object`, `particular`, `collective-entity`,
  `non-conscious-thing`, `movable-property`, `agent`, `representation`,
  `natural-geographic-object`.  Cut on 2026-12-23: a hierarchy walk now
  treats each as a dead end, like the BFO terms before them, so the path
  stops below it.  The upper-ontology classes just below them (`endurant`,
  `manufactured-good`, `person-or-organization`, ... 18 in all) were cut too
  on 2026-12-24.  `scripts/root_candidates.py` on the inventory's
  `vocabulary.json` lists what surfaces next; on the 2026-12-12 file that
  is `process` (219 below it) and `stative` (98) under the cut `perdurant`,
  `persistent-entity`, `endurant-(dolce)`, `physical-entity`,
  `group-of-physical-objects`, `group-or-class-of-living-things`,
  `organization`, `corporate-body`, `governing-body`, `system`, `work`,
  `geological-body`, and the real categories `equipment`, `device`,
  `inflatable` and `tabletop-game`.  Regenerate the file before cutting more.
* `wago` and `comma_splice`, the inventory's `electrical-connectors/wago` and
  `electrical-connectors/splice`: both paths are labels of the new
  `lever-connector` and `splice-connector` now, so resolve places them.  Still
  open, in inventory-md: its lookup enrichment asks `GET /api/lookup/` for the
  bare leaf, and bare "splice" (deliberately no label of `splice-connector`:
  a rope splice is a splice too) still reaches DBpedia's "Comma splice".  The
  enrichment should send the whole label, which tingbok answers now, or skip
  labels resolve has already placed.

## Split/combine source concepts *(from inventory-md)*

Some sources lump things together (spices + herbs; underwear and socks), others
keep them apart, and sometimes the lumping is only a tree node — GPT's "Underwear
and socks" has socks and underwear as children.

Sometimes a tingbok concept should combine several source URIs *from the same
source*: specifically "long johns" (Q2472769) and "longs" (Q56303142) should be
one category.  The other cases can probably be handled in the vocabulary as it
stands — if two tingbok concepts reference the same source URI, that suggests a
parent concept referencing the source.  An "underwear and socks" node can be
defined in the vocabulary with other sources excluded, with socks and underwear
as children.

## Source handling *(from inventory-md)*

* **Treat sources equally.**  The old model had a prioritised source list; the
  opinion recorded against it is that sources should be treated more or less
  equally instead.  Wikidata in particular is not special — it is one source
  among several.  Check whether any prioritisation survives in tingbok; the
  source-specific logic is all gone from inventory-md, so tingbok is the only
  place it can still live.
* **Use https for source URIs**, always — some are still http.
* `/api/skos/lookup?label=clothing` defaults to AGROVOC only; it should probably
  look in all sources.  Possibly moot — check whether the lookup endpoint is
  needed at all once batch-resolve is in place.
* **Rate limiting** should be built in.  niquests ships something usable —
  see `Retry` in `niquests.packages.urllib3.util`.

## Google Product Taxonomy: compare against the vocabulary *(from inventory-md)*

GPT is fully implemented — `gpt.py`, the `gpt:{id}` URI scheme,
`download-taxonomy --gpt`, wired into `populate-uris` and startup label fetching,
54 `gpt:` URIs in `vocabulary.yaml`.

Remaining: how does GPT compare to the tingbok vocabulary?  Are there tingbok
concepts with no `gpt:` URI that should have one?  Some categories may want
remapping.  This needs manual review against the GPT hierarchy.

## Categories missing translations *(from inventory-md, unverified)*

Categories that exist in the vocabulary but match nothing in any source — the
root node "Health & Safety" was the example — need translations supplied locally,
since no source will provide them.

Carried over as-is: this was already marked "needs manual verification, possibly
no longer relevant given current multi-source tracking", and a 2026-08-13 attempt
to verify it against a generated `vocabulary.json` was inconclusive, because that
file is rendered for a single language and does not show which translations exist
upstream.  Verify against `vocabulary.yaml` and the source data instead.

## Leftovers from the non-English lookup ids

`GET /api/lookup` now takes the id of a non-vocabulary concept from the English
label for any non-English lookup (see CHANGELOG, Unreleased).  Still open:

* **The original report is not reproduced.**  Before `food/plant-based`
  existed, `GET /api/lookup/Plant-based foods and beverages?lang=en` reportedly
  returned the id `pflanzliche_lebensmittel_und_getränke`.  Re-running that
  lookup at the commit before `food/plant-based` (live sources, empty cache)
  answers 404: no SKOS source finds the label, and OFF does not either, because
  the lookup label has its hyphen turned into a space.  The in-memory reverse
  label cache was a real route for German ids into English lookups (a German
  lookup stored its German-derived id under the English label too); that is
  fixed and tested, but it does not explain the report.  The cache only serves
  ids `lookup_concept` made, and the underscores in the reported id fit neither
  `lookup_concept` (which slugs with hyphens) nor a path segment through
  `_slug_id`.  They fit an input label passed through unchanged as the id, as
  `POST /api/vocabulary/resolve` does.  That is by design and stays: resolve
  answers the client's own category labels, and inventory-md finds each concept
  by the label it sent, so an id resolve invented would orphan the category
  line.  The id came from the client (an inventory category line, or
  inventory-md passing on the German OFF name), not from tingbok.
* **Lookup's broader can still name localised parents.**  `GET /api/lookup`
  takes the concept's own id from the English label, but the parents in its
  `broader` still come from paths in the lookup language (`_segment_id` over
  `rel_paths`).  Resolve now renames those path segments after their URIs'
  English labels (`_english_segment_paths`); lookup could do the same.
* **Data already stored.**  Clients that saved a concept id from a non-English
  lookup before the fix keep it; tingbok does not rewrite them.  Migrating would
  mean: list the non-vocabulary ids in the inventory repos (inventory-md's
  category lines and the cached vocabulary they resolve), look each up again
  with `lang=en` on the fixed service, and replace the old id with the new one
  where they differ, keeping the old one as an altLabel.  Not done.  The
  reverse label cache itself is in memory only, so a restart of the deployed
  service clears any German-derived entries in it.

Related to "Design temporary IDs for categories not in the vocabulary".

## Follow-ups from the fastmcp migration (`5755391`)

* **Five MCP tool names changed** in v0.15.0 and were not pinned: every route
  with a path parameter lost its FastAPI-style suffix
  (`lookup_ean_api_ean__ean__get` → `lookup_ean_api_ean`, likewise
  `observe_ean`, `lookup_concept`, `get_vocabulary_concept`,
  `get_concept_ancestors`). Decided: leave them. No known client uses the MCP
  endpoint, and names need not be stable before v1.0. Before v1.0, consider
  giving all tools deliberate short names with `mcp_names={...}` on
  `FastMCP.from_fastapi()` in `app.py` in one go (today's names are
  inconsistent: routes without a path parameter keep the `_get`/`_post`
  suffix), and mention it in the changelog.

