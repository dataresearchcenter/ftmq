# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

ftmq is a Python library for querying and filtering [Follow The Money](https://followthemoney.tech) (FTM) entities. It provides:
- A composable `Query` language (`M` / `P` / `G` / `C` nodes composed with `&` / `|` / `~`, plus `A` aggregation projections over the same families used as bare field references) for filtering entities by meta fields, properties, property-type groups and context/storage columns
- Smart I/O helpers for reading/writing FTM entities from various sources (files, S3, databases)
- Multiple storage backends via nomenklatura stores (memory, LevelDB, SQL, Delta Lake)
- CLI for piping and filtering FTM JSON streams

## Behaviour rules for code agents

1. Don’t assume. Don’t hide confusion. Surface tradeoffs.
2. Minimum code that solves the problem. Nothing speculative.
3. Touch only what you must. Clean up only your own mess.
4. Define success criteria. Loop until verified.

## Environment

Use the virtualenv at `.venv` for all commands (e.g. `.venv/bin/pytest`, `.venv/bin/python`).

## Common Commands

```bash
# Install with all extras
make install

# Run all tests with coverage
make test

# Run a single test file
.venv/bin/pytest tests/test_query.py -v

# Run a specific test
.venv/bin/pytest tests/test_query.py::test_apply_meta -v

# Lint
make lint

# Type checking
make typecheck

# Pre-commit hooks
make pre-commit
```

## Architecture

### Core Components

**Query (`ftmq/query/`)**: The central query language (see [Query language](#query-language-ftmqquery) below). Chainable `.where()`, `.order_by()`, `.aggregate()`, `.select()`; slicing `q[10:20]`; applied via `q.apply(entity)` / `q.apply_iter(entities)`, or compiled to SQL via `q.sql` / `q.compile(source)`.

**I/O (`ftmq/io.py`)**: `smart_read_proxies()` and `smart_write_proxies()` auto-detect source type (file, URL, store URI) and handle streaming. `smart_read_statements()` / `smart_write_statements()` are the same pair one level down, over raw statement streams (`csv` / `json` / `pack`) instead of entities - the store side of the resolver round trip. `smart_read_proxies(..., delta_op=...)` reads delta files instead (`{"op", "entity"}` lines, OpenSanctions' `entities.delta.json`), the entities of `ADD` / `MOD` rows: a `DEL` row carries just the id. The op names are nomenklatura's (`nomenklatura.delta`).

**Models (`ftmq/model/`)**: `Dataset` / `Catalog` extend followthemoney's `DatasetModel`. `Dataset` also carries the fields OpenSanctions publishes in a dataset's `index.json` (`type`, `collections`, `data`, `last_change`, `delta_url`, counts and artifact urls; taken from zavod's `CatalogDatasetModel`, all optional). `js/api/model.ts` mirrors the model by hand.

### Query language (`ftmq/query/`)

`Query` is built from four composable node constructors, split by the statement-table column they target:

- **`M(**meta)`** - meta fields: `dataset`, `schema` (exact match), `schemata` (is-a: entity *is-a* X, i.e. `model[X] in entity.schema.schemata`), `id` / `entity_id` / `canonical_id`.
- **`P(**props)`** - a specific FtM property (the `prop` column), e.g. `P(name="Jane")`, `P(amountEur__gte=1000)`.
- **`G(**groups)`** - a followthemoney property-type group (the `prop_type` column, keyed by `registry.groups`: `names`, `dates`, `countries`, `entities`, ...). `G(entities=<id>)` is the reverse lookup; `P(<edgeProp>=<id>)` is the narrow form.
- **`C(**context)`** - a context / storage column: `origin` plus backend-specific columns (`fragment`, `first_seen`, `bucket`, ...). In-memory it reads `entity.context[key]`; in SQL it maps to the same-named statement-table column (an unknown column raises `QueryError` at compile time).

**Co-reference (what AND means).** Conditions that could hold of one statement row simultaneously must hold of the *same* row - `query/leaves.py:group_conjunction` decides which, and both evaluators consume it (`Sql._conjunction_clauses`, `Expr._apply_and`), so the rule is expressed once. Distinct **row-scoped** columns join (the `C` columns plus `dataset`; `Sql._row_membership`), as do **bounds on one field** (all-`gt`/`gte`/`lt`/`lte`, `Sql._bound_clause`) - so `P(date__gte=a) & P(date__lt=b)` is one date inside the window, not two unrelated dates. Repeated equality does *not* join (set semantics: `M(dataset="d1") & M(dataset="d2")` is "present in both datasets"), nor do different props (a row holds one prop), nor the entity-scoped fields `schema` / `schemata` / `id` / `canonical_id` (a merged Person carries `LegalEntity` rows). Only conjunctions join; `|` stays independent, `~` negates the joined clause; the view scope stays its own conjunct. Known gaps, documented in `docs/query.md`: co-reference between *distinct* row-scoped columns needs the statements (a `StatementEntity`; an entity off a json stream only has its aggregated context), and `entity_id` is not row-scoped because in memory it reads `entity.id`.

**Projection.** `Query.select(*refs)` (`P` / `G` refs only, `QueryError` otherwise, checked in `Query.__init__` for every surface) restricts which properties a matching entity is read with - parallel to `where()` / `aggregate()`, never changing which entities match. SQL: a `prop` / `prop_type` row predicate on the statement fetch (`Sql._projection_clauses`), always OR-ed with `prop = 'id'` so an entity holding none of the selected props still comes back; in memory: `Query._project` clones and pops, run last in `apply_iter` so filters, sort and aggregations see the full entity. Wire spelling `select=properties.title` / rql `select(...)` / dict `{"select": [...]}`.

Nodes compose with `&`, `|`, `~` into arbitrary boolean trees. `Query.where(*nodes)` AND-combines positional nodes; chained `.where()` also ANDs. An `Expr` canonicalizes its children on construction (`nodes.py:_normalize`): a non-negated sub-group of the same connector is spliced in, and a structurally equal child is dropped (`a & a` is `a`), so every consumer - the serializers, the SQL compiler and the in-memory evaluator - reads a deduplicated tree instead of normalizing on its own. Lookups are `field__comparator=value` (the comparator set lives in `ftmq/query/leaves.py:COMPARATORS`, derived from the `MATCHERS` table `Leaf.match` applies in memory; SQL translation in `Sql.get_expression`). Sorting is single-field, by property ref only (`order_by(P("date"), ascending=False)`, wire `sort=properties.<name>[:desc]`). Invalid queries raise `QueryError` (subclass of `ValueError`).

Aggregations are a projection, not a filter: the **`A`** node (`A(sum=P("amountEur"), by=P("beneficiary"))`; functions `min` / `max` / `sum` / `avg` / `count`) does not compose with `& | ~` and is passed to `Query.aggregate()`, parallel to `where()`. A field is addressed by a **`Ref`** - the same `M` / `P` / `G` / `C` marker called with a bare field name instead of `field=value` (`P("amountEur")`, `G("countries")`, `M("dataset")`, `C("origin")`), plus `Year()` for the date-derived year dimension (`Year(P("date"))`: of one date property only, wire `year.properties.date`; an entity is in a year once however many of its dates are, and the year is not a filter field); bare strings are rejected (`topics` is both a property and a group, `id` both the entity id and a `prop` whose values are referent ids). `min` / `max` / `sum` / `avg` over a numeric property read the value as a number in both evaluators (in memory through `registry.number.to_number`, in SQL as an error-tolerant cast over the canonical format written by `ftmq/statements.py` - `numeric_value` / `NumericValue` in `ftmq/query/sql.py`, which renders `TRY_CAST` by default and guards the cast on postgres / sqlite, so a value that isn't a number reads as `NULL` and drops out of the aggregate instead of failing it). In-memory they collect during `apply_iter` into `q.aggregator.result` (store views: `view.aggregations(q)`), keyed by each ref's wire spelling; the SQL backend reads the same `Agg` specs and compiles grouped aggregations to one select per grouper (`Sql.grouped_aggregations`, top-N capped). The specs of a select are unioned and a union column has one type, so a row carries its value in a `number` or a `text` column (`Sql._typed`, read by `store/sql.py:clean_agg_value`). In `to_dict` aggregations serialize as a flat spec list (`[{"func", "field", "by"?}]`). Do not confuse with `ftmq/aggregate.py`, the schema-downgrading entity merge behind the `ftmq aggregate` CLI subcommand, plus its dict-only fast paths for trusted, id-sorted streams: `aggregate_statements_unsafe` (statement dicts, grouped by `canonical_id`) and `aggregate_fragments_unsafe` (fragment dicts, mirroring `Fragments.iterate()` incl. the `PROP_VALUE_MAX` text cap), both through one `EntityPayload` accumulator yielding `EntityDict`s. `aggregate_statement_payloads` / `EntityPayload.from_dict` (an entity dict, e.g. off `smart_stream_json`) yield the payloads themselves, carrying what ftm-lakehouse's export needs (`statements`, `origins`, `min_first_seen` / `max_first_seen`, `to_entity()`, the `role` column); lakehouse imports this from ftmq, so keep that surface stable. Every schema merge in the module (`merge(downgrade=True)`, `aggregate`, both fast paths) goes through `merge_schema`, computed over the whole set of an entity's schemata, since a pairwise lenient fold isn't order-independent.

```python
from ftmq import Query, M, P, G, A

q = Query().where(M(schema="Person"), P(name__ilike="jane%"))
q = q.where(G(countries="de") | G(countries="at"))
q = q.order_by(P("name"))[:10]
q = q.aggregate(A(count=M("id"), by=M("dataset")))
```

Package layout: `refs.py` (`Ref` hierarchy - one class per family - + `Year` + the `wire` / `ref_from_wire` field codec), `nodes.py` (`Expr` tree + `M`/`P`/`G`/`C` + `combine`), `leaves.py` (leaf classes + factories + `LeafDict` + `group_conjunction`, the co-reference rule), `aggregations.py` (`A` + `Agg` specs + in-memory `Aggregator`), `aleph.py` (Aleph URL-param bridge), `rql.py` (RQL string bridge), `sql.py` (`Sql` + `SqlSource`, see [SQL integration](#sql-integration-ftmqquerysqlpy)), `main.py` (`Query` + `Sort`), `exceptions.py` (`QueryError`). `__init__.py` only re-exports.

A ref is "a leaf without a value", shared by both halves of the grammar: a `Ref` owns its family's name validation and its in-memory value access (`ref.values(entity)`), the filter leaves delegate to it (`RefLeaf`), and one field codec spells every field the same way on every string surface - `properties.<name>` for a property, `group.<name>` for a property-type group, `context.<name>` for a context column, bare for a meta field / `year`, `year.properties.<name>` for the year of one date property (`Ref.wire`, `ref_from_wire`, plus the upstream key aliases in `aleph.ALEPH_META`). `filter:group.countries=de` and `facet=group.countries` address one dimension. The SQL side dispatches on ref *type* (`Sql.lookup`, a `singledispatchmethod` returning a `Lookup(value, where)`).

`Query` is the canonical query IR with four serialization surfaces:
- `to_dict()` / `from_dict()` - lossless nested tree (any tree, plus aggregations / selection / sort / slice).
- `to_rql()` / `from_rql()` - [RQL](https://github.com/pjwerneck/pyrql) string (via `pyrql`): the only string surface carrying arbitrary `& | ~` nesting, plus aggregations via RQL's `sum` / `mean` / `count` / `aggregate(...)` operators and the projection via its `select(...)`; raises `QueryError` for comparators with no RQL equivalent (`null`, `startswith`, ...).
- `to_params()` / `from_params()` - Aleph `filter:`/`exclude:`/`empty:` MultiDict (the flat subset; raises `QueryError` for cross-field OR / negated groups); also carries aggregations (`metric:<func>` / `facet`) and `sort` / `limit` / `offset`.
- `to_string()` / `from_string()` - Aleph URL query string.

The param bridge maps `M`→`filter:schema|schemata|dataset|...`, `P`→`filter:properties.<name>`, `G`→`filter:group.<name>`, `C`→`filter:context.<name>`, `~`→`exclude:`, `__null`→`empty:`, aggregations→`metric:<func>=<field>` + `facet=<field>` (+ `facet_sort=<func>:<field>[:asc]` / `Query.order_facets`, `facet_size:<field>=N` / `Query.facet_size`, `facet_filter=<func>:<field>:<op>:<value>` / `Query.facet_filter` (a HAVING on a grouped metric; `result["totals"]` counts the passing buckets) and `facet_offset:<field>=N` / `Query.facet_offset`; every facet keeps its top `DEFAULT_FACET_SIZE` = 20 buckets, a bucket without the `facet_sort` metric last, ties by value, in both evaluators; `aggregations.filters_for` decides which filters apply to a facet, read by both), the projection→`select=<field>` (fields spelled exactly as the filter keys are). The grammar is bidirectional: params can query ftmq stores, and a `Query` can drive an OpenAleph-style API.

This query IR and all four surfaces are mirrored in TypeScript in `js/query/`; a change here MUST be mirrored there (see the parity requirement under [JavaScript client](#javascript-client-js)).

### SQL compilation semantics

The SQL translation compiles arbitrary `& | ~` trees, matching the in-memory evaluator: `Sql._expr_clause` lifts every leaf to an entity-level `canonical_id IN (...)` predicate and composes them (co-referring leaves of a conjunction share one sub-select; chained same-field `.where()` calls AND, as in memory - alternatives are spelled `__in`). The clause is entity-level, so it filters statement rows directly and whole canonical entities come back; a slice routes through the `canonical_ids` sub-select. A positive leaf stays an unlifted `Membership(pred, rank)` until its node is composed: a conjunction's memberships nest into one sub-select chain (`Sql._nest`, most selective innermost by `rank`: `VALUE` < `CONDITION` < `ROW` < `SCHEMA` < `SCOPE`), its other entity-level clauses folded into the outermost select, so each sub-select only scans for the candidates the inner one found (on the unsorted lake a sub-select is a full scan); `|` lifts each membership on its own (`_lift`). `Sql._shared_clause` is `clause` with that chain as a CTE, read by the aggregation selects (`aggregations`, `_pairs`, `grouped_total`), which reference it several times; `grouped_aggregations` also makes its `(cid, gval)` pairs CTEs, and an entity count (`count` over the id) reads the pairs alone. `clause` itself stays inline (`count`, `statements` read it once; the lake store's `_execute` adds its view filter to a top-level select, so those must stay selects over the statement table). `_is_flat_and` (a plain conjunction, one leaf per field) only gates partition pruning. View scoping is compiled by `Sql` itself (an entity-level dataset-membership conjunct, nomenklatura view semantics: scope selects entities, assembly stays store-wide). `SQLQueryView._spans_store` drops it for a view holding every dataset of a store opened without `dataset` (the api's default view), read once per view: datasets written after that are visible to it. The SQLite `LIKE` collation caveat is documented in `docs/query.md`.

Typing status: `ftmq/query/` is `mypy --strict` clean except `sql.py`; `make typecheck` (strict over the whole package) still fails on the CLI, stores, model and util modules.

### Store Backends (`ftmq/store/`)

All stores inherit from `ftmq/store/base.py:Store` which extends nomenklatura's store interface:

- **memory**: In-memory store for testing
- **level**: LevelDB backend (requires `plyvel`)
- **sql**: SQLAlchemy-based (SQLite, PostgreSQL) with SQL query optimization
- **duckdb**: the sql store against a duckdb database file (requires `duckdb-engine`); only the bulk upsert and the index DDL (no partial indexes, no index reflection) are duckdb-specific, everything else is `store/sql.py`
- **lake**: Delta Lake parquet-based store using DuckDB for queries (requires `[lake]` extras); its connection's threads / memory limit come from `FTMQ_DUCKDB_THREADS` / `FTMQ_DUCKDB_MEMORY_LIMIT` (`DuckDBSettings`), the `duckdb_config` kwarg wins
- **fragments**: Entity fragment store for incremental processing

A view hides `external` statements (enrichment candidates) unless built with `external=True`, on every read path: `View.query` filters its own `entities()`, and `SQLQueryView._sql` folds `external IS false` into the compiled source's `base_filter`.

Backend selection is automatic via URI scheme in `get_store()`:
```python
get_store("memory://")
get_store("leveldb:///path")
get_store("sqlite:///data.db")
get_store("duckdb://data.duckdb")
get_store("lake+s3://bucket/path")
```

**Resolver / linker.** A store resolves entity ids through a nomenklatura `Linker` (the dedupe decisions). `store/base.py:get_resolver(uri)` is the read/write `Resolver` over a sql `resolver` table - the default for a store opened without a `linker` (its own database; a non-sql store gets an ephemeral in-memory one) - and it *loads its decisions into memory on construction*, since a freshly built `Resolver` resolves nothing until indexed. `get_linker(uri)` is the read-only counterpart used on a read path (the api's `FTMQ_API_RESOLVER_URI`): the same sql table, or an edge dump (`Resolver.dump()` json lines) read through anystore with no database at all. A linker resolves *ids*, not data: everything reads by the `canonical_id` column, so a store has to be resolved on write (the sql / lake writers stamp it; the memory store keeps the canonical id a statement already carries; an existing store is resolved by dumping its statements, stamping them with `nomenklatura apply-statements` and loading them back - `ftmq statements read` / `write`, which upsert in place because the statement id doesn't cover `canonical_id`). That load must *not* re-derive the canonical id from the target's linker, which every backend writer does: `io.smart_write_statements` points the store at a `PreservingLinker` (`store/base.py`) answering with the id the statement already carries, keyed on `entity_id` so entity-typed *values* (which the memory / leveldb writers resolve for their inverted index) still map to themselves. `Store.statements()` is the dump side, SQL-family only - reading via entities would synthesize a fresh `id` statement and regenerate cloned ones, so the dump would no longer upsert onto its own rows. Given a resolved store the linker is still needed on the read path for one thing - mapping a *referent* id to its canonical before the lookup (`api/store.py:get_entity`); filters, counts and aggregations read the resolved ids out of the data. Against an *un*resolved store nothing but that id mapping works, which is what `docs/api.md` requires of an api deployment.

### Statement value types (`ftmq/statements.py`)

followthemoney's `number` and `date` types don't normalize on write - a statement keeps the string it was given (`"324,687.00"`, `"1.1.2021"`) and parses it on read. The in-memory evaluator does the same, but the SQL backends `CAST` the `value` column, so display-formatted values would read wrong (sqlite) or raise (postgres, duckdb). Instead of porting the parsers into every dialect, values are normalized once on write: `cast_types` puts the parsed value into `value` and the raw string into `original_value`, regenerating the statement id (a content hash over the value). Numbers go through `registry.number.parse` (the string form of what `to_number` reads, so a big value doesn't take a float round trip); dates through `registry.date.clean_text`. Values that don't parse are logged and passed through unchanged (`drop_invalid=True` drops them instead).

Every statement store applies this on write: `Store.writer()` reblesses the backend writer into a subclass hooking `add_statement` (`Store.casting_writer`, which a store building its own writer - the lake store - has to call itself); `get_store(..., cast_types=False)` opts out. Existing dumps are migrated with `ftmq statements cast-types`.

### SQL Integration (`ftmq/query/sql.py`)

`Sql` translates a `Query` into SQLAlchemy clauses; `SqlSource` describes what it compiles against (table, id column, optional partition pruning, optional row-level `base_filter`). Access via `query.sql` (default nomenklatura statement table), `query.compile(source)`, or `Sql(query, source, scope=...)` for a dataset-scoped view (what store views do). Partition pruning is a `prune={column: fn}` dict, one rule per partition column: `fn(query)` returns that column's possible values and `Sql` folds them into every compiled query as a `column IN (...)` row predicate (`Sql._prune_clauses`). A rule only runs for a flat positive conjunction (`_is_flat_and`) - under `~` / `|` / a repeated field a filter no longer restricts matching entities to its partitions - and whether the rule's *own* fields are positive is the rule's business (`prune_by_schema`, the schema -> partition mapper, skips a `not` / `not_in` schema comparator). The SQL and Lake stores own their `SqlSource` (`SQLStore.source`; the Lake store folds its `{"bucket": prune_by_schema(get_schema_bucket)}` rule and its view filter into every compiled query). Arbitrary boolean trees compile - see [SQL compilation semantics](#sql-compilation-semantics).

### Search (`ftmq/search/`)

Full-text "shallow search" stores for FtM entities. `logic.transform` flattens entities into `EntityDocument` search docs (names, rigour-based fingerprints via `ftmq.util.entity_fingerprints`, countries, dates, text blob); stores index those docs and answer `search(q, query=None)` / `autocomplete(q)`, where the optional `Query` is compiled by `store.base.get_filters` into a flat list of ANDed `FilterTerm`s over the three indexed fields (`datasets` / `schema` / `countries`; an is-a filter expands to the concrete schemata, a filter on any other field is dropped). A `not` / `not_in` comparator (or `~` around a single condition) becomes a *negated* term - do not read the polarity-less `Query.dataset_names` / `schemata_names` accessors here, that is what made an `exclude:` filter select what it should exclude. A shape the term list cannot represent (cross-field OR, negated group, `ilike` and friends on an indexed field) raises `QueryError`, which the api turns into a 400. On a multi-valued field a negated term means "holds none of these values" (Aleph `exclude:` semantics), diverging from the in-memory / SQL reading of `not` as "holds some other value". Backends via `ftmq.search.store.get_store(uri=...)`: `sqlite://` (FTS5, no extra deps) and `tantivy://` / `memory://` (require the `search` extra, i.e. `tantivy`; lazily imported in the factory). Settings use the `FTMQ_SEARCH_` env prefix. The CLI lives in `ftmq/search/cli.py` as a typer sub-app (`ftmq search ...`); a bare query routes to its `search` command via `SearchDefaultGroup`.

### Network (`ftmq/network.py`)

In-memory network over the entity references of a store's Interval entities: every entity-typed value of an Interval entity is a cell `(thing, interval, slot)`, the slot being `<schema>:<property>` (any entity property, not only an edge's source / target). `Network.cells` is a boolean scipy `coo_array` of things x intervals x slots (n-d COO, scipy >= 1.15; `sum_duplicates` dedupes, `cells[:, :, k]` slices a slot; never fancy-index the interval axis of the 3-d array, scipy densifies it), `things` / `intervals` the ids of its axes as sorted fixed-width UTF-8 byte strings (lookup via `searchsorted`, exact; Python's `hash()` is salted per process, so it couldn't be saved). `from_view` reads a sql-family view as raw statements through `view._sql(...).statements` (no entity assembly; rows grouped by `canonical_id` so a slot is named after the entity's schema, not a statement's; thing ids resolved through `store.linker`), other stores via entities. The linker decides the thing ids, so a prebuilt network needs the resolver of the api that serves it (`ftmq network build --resolver-uri`). `from_cells` codes the ids of each axis through a dict while iterating (never a string per cell). `save` / `load` write and read a directory with `network.npz` (`scipy.sparse.save_npz` of the cells) and `ids.npz` (`ftmq network build`), always through anystore (a local path or any uri); `save` drops the old `ids.npz` first and `load` checks the cells' shape against the ids, since the two files aren't written atomically. Each api worker holds its own copy (npz can't be memory-mapped). `project(via, mask)` multiplies two boolean slot incidence matrices (things x intervals, masked columns dropped) into a binary two-mode link matrix (things of slot a x things of slot b); its `Projection` onto slot a ranks `neighbors` / `pairs` / `ego` by common neighbors in slot b. A filter is a boolean mask over the intervals, not a rebuild. `pairs` checks `sum(d*(d-1)/2)` against `max_pairs` before the product. A `Projection` keeps nothing but its link matrix: each call ranks again (milliseconds; about 150 ms and 60 MB per million pairs). Bad query input (unknown slot, negative page) raises `QueryError`, a broken network file a plain `ValueError`.

### API (`ftmq/api/`)

Read-only FastAPI over a statement store + the search index (requires the `api` extra: fastapi, granian). Request flow: `app.py` (routes) -> `views.py` (controllers, anycache keyed by request url) -> `query.py` (params) + `store.py` (catalog / store / view access, `functools.cache`d, plus `get_entity` and the `shape` of a returned entity) -> `serialize.py` (yente-style response models). The http filter dialect IS the Aleph grammar: `query.build_query` feeds the request params straight into the upstream `Query.from_params`, plus an optional `rql=` param (parsed via `Query.from_rql`) that overrides the flat filter tree for nested boolean queries (the params are parsed with `check_facets=False`, so the facet params are checked against the merged aggregations); it then clamps `limit` to `settings.default_limit` and each facet size to `settings.max_facet_size` unless `?api_key=` matches (`auth = higher limit, not access control`) and validates datasets against the catalog. The catalog is *reconciled with the store* at boot (`store.get_catalog`): datasets present in the store but absent from `settings.catalog` are appended as bare entries, so the store - not the catalog file - decides what is queryable. `/entities` returns the OpenAleph api v2 **envelope** (`serialize.EntitiesResponse`): `status`/`results`/`total`/`total_type`/`page`/`pages`/`limit`/`offset`/`next`/`previous`/`facets`/`metrics`/`filters`/`query_q`, plus additive ftmq extras `query` (canonical `to_dict`) and `stats`. `/entities` is the single query surface (mirroring Aleph): aggregations ride on the same query (no `/aggregate`) - grouped -> `facets` (buckets `{value, label, count, metrics}`, `count` via `serialize.with_bucket_counts`, counted over the private `BucketCount` ref so a request's facet sort / filter never reads it), ungrouped -> `metrics`, `limit=0` returns them with empty `results`; a `q=<term>` param routes to full-text search via `ftmq.search` (no `/search` endpoint). Only `/autocomplete` remains separate. `/network/neighbors/{id}` / `/network/pairs` / `/network/ego/{id}` serve the [network](#network-ftmqnetworkpy): `store.get_network` loads it once per worker (from `FTMQ_API_NETWORK_URI`, else built from the store), `store.get_projection` builds the `Projection` per request, uncached (the matrix work takes milliseconds; only the response goes through anycache): the request filters select the intervals via an id-only query (`Sql.canonical_ids`), `via=<slot>,<slot>` defaults to the source / target of a single edge `filter:schema`. The views check the cheap things first (node, slots) and turn only `QueryError` into a 400, so a network that fails to load is a 500. `store.get_entities` fetches the linked entities by id (sql: batched `IN` lists; other stores: `view.get_entity`), and an id without an entity is simply missing from `entities`. An `/entities` request whose filter is one `id` / `canonical_id` `eq` / `in` leaf (no aggregations, sort, `select` or `stats`; `store.get_lookup_ids`) reads its page through the loader instead of SQL, sorted by id as the SQL path pages: `store.get_existing_ids` (an id-only query) gives the total, and only the page is loaded. With `use_cache` the loader keeps its entities in the api cache store under the `loader/` key prefix (not a sub-path of the cache uri, which a sql uri doesn't have), as statements; `store._load_entity` adds the linker's referents again, as `Store.assemble` does. A dehydrated / featured entity (`util.get_dehydrated_entity`) is a `ValueEntity`, which keeps the datasets and referents a `StatementEntity` only has through its statements. A `q=` search slices the search store's hits (at most 100) by `limit` / `offset`. The JS api types (`js/api/types.ts` `IEntitiesResult`) mirror this envelope by hand (no automated cross-check, unlike the query parity fixtures). Boot-time quirk: `store.py` fetches the catalog at import and freezes `Datasets = Literal[tuple(catalog.names)]` for path-param validation; catalog or data changes need a process restart. Settings env prefix `FTMQ_API_`; search store via `FTMQ_SEARCH_URI`. The base package must stay importable without fastapi: nothing outside `ftmq/api/` imports it, and `ftmq/api/__init__.py` has no imports. Routes are plain `def` (FastAPI runs them in its thread pool, so blocking store I/O doesn't stall the event loop; stores and the response cache are hit from several threads). Run via `granian --interface asgi ftmq.api.app:app` (no CLI runner).

### JavaScript client (`js/`)

The npm package `@dataresearchcenter/ftmq` (built from `js/`, entry `js/index.ts` -> `dist/`). `js/api/` is the api client (`Api` class + ftmq-specific dataset/catalog/stats types in `js/api/model.ts`). `js/query/` is a full TypeScript port of the `ftmq.query` serialization surfaces: `Query`, `M`/`P`/`G`/`C` (as conditions *and*, called with a bare field name, as `Ref`s), `A`, `Year`, `and`/`or`/`not`, with lossless round-trips across all four surfaces (`toDict`/`toParams`/`toString`/`toRql` and their `from*`), so a client app can parse a url back into a `Query`. It is **serialization-only**: no entity evaluation, no SQL, and no model/name validation (the server validates; invalid -> 400). The followthemoney model itself is not reimplemented - it comes from `@opensanctions/followthemoney`. RQL uses a self-contained pyrql-compatible codec (`js/query/rql.ts`). Build/test: `npm run build` / `npm test` (`tsc` then `node --test`). It shares the Python package's version (`make bump` updates `package.json` and, via a pre-bump hook that needs npm, `package-lock.json`) and is published to npm with the same tag (`publish-npm` in `python.yml`, trusted publishing).

**Parity requirement (Python <-> JS): `js/query/` is a strict mirror of `ftmq/query/` and MUST stay in lockstep.** Any change to the query grammar or a serialization surface - nodes, leaves, comparators, aggregations, the aleph bridge, or rql - has to be made in BOTH languages in the same change. Enforcement: `scripts/gen_query_fixtures.py` dumps every query surface from the Python `Query` to `js/tests/fixtures/query_cases.json`, and `js/tests/query.test.ts` rebuilds each fixture in TS and fails if any surface diverges. After any query-layer change (either language), regenerate fixtures (`.venv/bin/python scripts/gen_query_fixtures.py` or `npm run gen-fixtures`) and run `npm test`; extend the `CASES` in the generator when adding grammar. `toString`/`toParams` are asserted byte-identical cross-language (sorted keys); `toDict`/`toRql` are asserted parse-equal (order-independent, since Python orders children by `hash_data` and TS by JSON). Never land a query-layer change that leaves the two out of sync or the fixtures stale.

### CLI (`ftmq/cli/`)

Built on typer (same conventions as anystore: module-level `Settings()`, `@cli.callback` with `--version`, `with ErrorHandler():` command bodies, `Annotated[..., typer.Option(...)]` params). `DefaultCmdTyperGroup` (a `TyperGroup` subclass) routes unknown or absent subcommands to `q`; `typer_cli = get_group(cli)` at the end of `main.py` feeds mkdocs-click. typer vendors click, so ftmq has no direct click dependency.

One module per command group: `main.py` (the root app, its callback, the top-level `q` / `apply-dataset` / `aggregate` commands, and the `add_typer` wiring), `dataset.py` (`dataset` + `catalog`), `store.py`, `fragments.py`, `statements.py`, `network.py` (`network build`); the `search` group lives with its package in `ftmq/search/cli.py`. Each module exposes its own `typer.Typer` app and does *not* import the root app, so wiring stays one-directional. `__init__.py` only re-exports `cli` / `typer_cli` (the console-script and mkdocs-click entry points).

Entry point is `ftmq`. Default command is `q` for filtering:
```bash
cat entities.ftm.json | ftmq -q 'filter:schema=Company&filter:properties.country=de' -o output.json
```

A query is passed as a whole query string, in one of the `Query` string surfaces: `-q/--query` (Aleph filter params, `Query.from_string`) or `--rql` (`Query.from_rql`); both are repeatable and AND together. There are no per-family filter flags - fields take the wire spelling (`properties.<name>`, `group.<name>`, `context.<name>`, bare meta / `year`), so one spelling covers filters and aggregations. `-d/--dataset` is the only filter shortcut left (repeatable, alternatives via `__in`). Each string is a *whole* query, not just its filter tree: `cli_q` carries its aggregations, its `select` projection, sort and slice as well (later strings win; aggregations and selections union across strings, and a facet param may refer to another string's aggregations); rql has no sort / slice operator, so those are `-q` only (`sort=properties.name:desc&limit=10`).

`cli_q` writes one of three things to `-o`, never a mix: the matching entities, their coverage statistics (`--stats`, a bool flag that wins over an aggregating query), or the result of an aggregating query. For a store source both readings are computed by the backend (`view.stats(q)` / `view.aggregations(q)`, which the SQL backends compile into the query) instead of streaming every entity into the process; a file-like source is reduced in memory (`Collector` / `Query.get_aggregator`). Known divergence between those two paths: a `limit` slices what the in-memory aggregation sees, while a backend aggregation covers the whole matching set (`Sql.clause` ignores the slice, matching the api, where `limit` is a page size and facets/metrics describe the result).

Subcommands: `dataset`, `catalog`, `store`, `fragments`, `search`, `statements`, `network`, `aggregate`, `apply-dataset`. The `statements` group works on raw statement streams: `cast-types` (value normalization) plus `read` / `write` to move statements out of and into a store. The default-command plumbing (`DefaultCmdTyperGroup`) lives in `ftmq/cli_util.py` (not in the `ftmq.cli` package) so the search sub-app can subclass it without an import cycle.

## Key Dependencies

- `followthemoney`: FTM schema and entity types
- `nomenklatura`: Statement-based entity storage
- `anystore`: Cloud-agnostic file I/O (S3, GCS, local)
- `pydantic`: Data validation for models in `ftmq/model/`
- `pyrql`: RQL parsing for `Query.from_rql()` / `to_rql()`
- `typer`: CLI framework (vendors click; no direct click dependency)
- `numpy` / `scipy`: the network arrays and sparse matrices (installed with nomenklatura's scikit-learn anyway)

## Testing

Tests use fixtures in `tests/fixtures/` (`eu_authorities.ftm.json`, `donations.ijson`). A local HTTP server is spawned for URL-based tests. Environment variables for tests are configured in `pyproject.toml` under `[tool.pytest_env]`.

## Conventions

- Keep docstrings and docs short, only the essentials; the audience is developers. No reasoning essays. Inline comments only where the code would surprise otherwise. Docstrings carry Args / Returns only for public API documented in `docs/` (rendered via mkdocstrings, see `docs/reference/`); keep their `Example(s):` sections.
- No section banners (`# --- ... ---`, `// --- ... ---`) in code or tests: a comment explains surprising code, it doesn't divide a file.
- Never use em-dashes (`—`) in prose (docstrings, comments, docs, commit messages, PR text). Use a normal hyphen (`-`) or restructure the sentence.
- In `docs/` markdown prose, keep each paragraph on a single line (do not hard-wrap; one line per paragraph, separated by blank lines). Code docstrings and comments wrap normally.
- Import at module top level. Use a function-local (inline) import only to break a genuine circular dependency; a type-only import belongs under `if TYPE_CHECKING:` instead.
