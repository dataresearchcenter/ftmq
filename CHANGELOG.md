## v5.5.1 (2026-12-11)

### Fix

- **query**: numeric compare for numeric types
- **ci**: tweak documentation build

## v5.5.0 (2026-12-07)

### Feat

- **docs**: add CHANGELOG.md
- **ci**: switch to commitizen, release workflow

### Fix

- **ci**: add npm publish workflow

## v5.4.0 (2026-12-04)

### Feat

- **model**: add more opensanctions fields
- **io**: smart_read_proxies from delta files
- **io**: smart_read_proxies from delta files
- **query**: implement yearly aggregations
- **api**: use request cycle anystore loader
- **query**: implement filter and offset for facets
- add in-memory network analysis via scipy

### Fix

- improve sql store performance

## v5.3.3 (2026-11-24)

### Fix

- **deps**: deltalake 1.7.0

## v5.3.2 (2026-11-04)

## v5.3.1 (2026-10-29)

### Feat

- **store/fragments**: sample id ranges
- **store/fragments**: add id range query lookup
- **util/symbols**: pass through performant defaults to rigour
- **aggregate**: add dict-only merges for trusted ftm data

### Fix

- **store/lake**: truncate stats
- **aggregate**: order keys

## v5.3.0 (2026-10-08)

### Feat

- **store,model**: cleanups, drop AlephStore
- **query**: consolidate schemata names, drop _all_canonical_ids and accessors
- **query**: consolidate make_leaf
- **query,store**: add facet_size caps
- **sql**: use Sql.lookup compile, simplify
- **cleanup**: drop _is_flat sql branch
- **docker**: add full build
- **api**: facet buckets carry count and metrics, ranked by facet_sort
- **query**: add facet_sort, sort by property ref, NULL last

### Fix

- **api**: sync routes
- **store**: hide external statements
- not_in sql, cli agg, sql count, small things
- **api**: keep the properties example on EntityResponse
- **api**: cache EntitiesResponse in json, no redirect cache
- **query**: 'exclude:' as the negated match
- **js/api**: page getEntitiesAll by the results returned
- **model/stats**: count hidden schemata correctly
- **lake**: ensure proper aws setting pass through

### Refactor

- lake optimize loop, groupers helper, util/types trivia
- **api**: cached view wrapper, params dataclass, nested logic
- **query**: comparator table, derived rql maps, shared nodes, single-value params

## v5.2.0 (2026-09-29)

### Fix

- adapt nomenklatura 4.17
- **sql**: correct distinct call to avoid sla 2.1 warnings

## v5.1.1 (2026-09-24)

### Fix

- **tests**: use local fixture entities.ftm.json
- **make**: documentation target

## v5.1.0 (2026-09-08)

### Feat

- statements io
- **lake**: add origin to stmt.dedupe_key
- **lake**: add statements_to_table arrow
- **util**: make iso_datetime more stable
- **util**: datetime_iso / iso_datetime
- **sql**: generalize pruning logic
- **query**: dedupe same repeated nodes
- **cli**: refactor for simplification
- add duckdb sql store
- **npm**: add prepare cmd
- **lake**: compress to zstd
- **docs**: mkdocs -> zensical
- **api/js**: merge search() into getEntities()
- **api**: merge /search into /entities
- **api**: align with OpenAleph response shape
- **api**: drop separate aggregate endpoint
- **js**: rewrite api, port py Query to ts
- **js**: cleanup (use upstream)
- **docs,deps**: api build examples, add granian
- inline ftmq-api
- inline ftmq-search
- **query**: rewrite aggregations to A symbol
- **query**: add rql serialization
- **query**: introduce arbitrary C node, sql fix

### Fix

- **api**: make resolved store work with linker
- **docs**: clarify versioning
- **deps**: remove duplicate line
- **store**: remove RedisStore as nk dropped it
- **query**: rewrite AND logic
- **query**: streamline entity filter behaviour
- **search**: use filter queries correctly
- **tests**: stmt.dedupe_key
- **sql**: schema pruning func
- **query**: ensure correct base __hash__
- **fragments/loader**: ensure all data on upsert for sqlite
- **util**: don't default to now
- **util**: convert explicit offset to utc
- **store/lake**: fix iso_datetime properly
- **store/lake**: jeez
- **store/lake**: keep microseconds in pack_statement
- **store/lake**: only configure docker secrets path if exists
- **sql**: numeric casting, uff
- **search**: don't fail on empty names
- **query/sql**: make chained filters work
- **query/sql**: use proper configured column
- **query**: don't break on empty rql str
- **store**: better type inheritance and default scope fix

### Refactor

- fix catalog, api aggs, tighten query/field logic
- **cli**: switch to typer
- **cli**: rework cli args semantics
- **sql**: properly customize via SqlSource
- **query**: adapt sql store to new QL
- **query**: adapt test_proxy.py to new QL
- **query**: adjust docs for new QL
- **query**: start implementing proper QL

## v4.10.1 (2026-08-05)

### Feat

- **lake**: re-add page bucket
- **fragments**: add unsorted iteration for export
- **stats**: extract assemble logic
- **lake**: add fragment column

## v4.10.0 (2026-07-15)

### Fix

- rename deprecated pydantic model func

## v4.9.2 (2026-06-26)

### Fix

- **store/lake**: make duckdb use utc globally

## v4.9.0 (2026-06-10)

### Feat

- **model**: allow empty properties

### Fix

- **aggregation**: properly capture original merge func

## v4.8.2 (2026-05-17)

## v4.8.1 (2026-05-13)

### Fix

- **store/lake**: Ensure statement origin always

### Perf

- **store/lake**: Switch back to SNAPPY compression

## v4.8.0 (2026-04-21)

### Fix

- **model/entity**: Tweak to_proxy and caption
- **model/entity**: Allow type for model.to_proxy()
- **model**: Fix entity caption and payload

## v4.7.1 (2026-04-07)

## v4.7.0 (2026-03-26)

### Perf

- **lake**: Adjust writer properties to document buckets

## v4.6.1 (2026-03-11)

### Feat

- **store/fragments**: Add origin filter

## v4.6.0 (2026-03-10)

## v4.5.7 (2026-03-02)

## v4.5.6 (2026-03-02)

## v4.5.5 (2026-02-26)

## v4.5.4 (2026-02-19)

### Perf

- **store/fragments**: Iterate: properly use connection ctx

## v4.5.3 (2026-02-02)

## v4.5.2 (2026-02-02)

### Feat

- **dataset**: Add make helper

## v4.5.1 (2026-01-22)

### Fix

- **store/lake**: Fix duckdb settings initialization

## v4.5.0 (2026-01-19)

### Feat

- **lake**: Scope optimize to partitions

### Fix

- upsi

## v4.3.4 (2025-12-19)

### Feat

- **store/lake**: Store a source prop on statements

### Refactor

- pycountry -> rigour.territories

## v4.3.3 (2025-12-02)

## v4.3.2 (2025-11-07)

## v4.3.1 (2025-11-04)

### Feat

- **cli/fragments**: Add schema and ts filters
- **fragments**: Add timestamp filters for iterate
- **fragments/iterate**: Filter for schema

## v4.3.0 (2025-10-20)

### Feat

- **cli**: Add fragments iterator

### Perf

- **store/fragments**: Always iterate batched
- uff -.-
- **fragments**: Add batched iteration

## v4.2.5 (2025-10-03)

### Fix

- **store/fragments**: Disable idle in transaction timeout for iterate

## v4.2.3 (2025-08-28)

### Fix

- **util**: Fix select_data for entities without indexText prop

### Perf

- **fragments**: Add proper psycopg3 connection pooling

## v4.2.2 (2025-08-28)

### Fix

- psycopg3

## v4.2.1 (2025-08-28)

## v4.2.0 (2025-08-27)

### Fix

- **fragments/loader**: Ensure entity id is not None

## v4.1.4 (2025-08-17)

### Perf

- Use weakref_cache decorator

## v4.1.3 (2025-08-13)

### Feat

- **util**: Add rigour symbols extraction

## v4.1.2 (2025-08-12)

## v4.1.1 (2025-08-03)

### Feat

- **util**: Rigour fingerprints
- Add origin filter

### Refactor

- **store/lake**: Handle Statement origins

### Perf

- **store/lake**: Parquet files optimization
- **store/lake**: Optimize parquet files

## v4.1.0 (2025-07-28)

### Feat

- **store/lake**: Implement writer.pop
- **store/lake**: Origin provenance for fragments to statements

### Fix

- **store/fragments**: Use EntityProxy to keep origin context data
- **store/lake**: Fix vacuum command
- **store/lake**: Don't cache deltatable

### Refactor

- **store/fragments**: Dataset -> Fragments for clarity

## v4.0.2 (2025-07-18)

### Feat

- Inline followthemoney-store

## v4.0.1 (2025-07-18)

### Fix

- **tests/store**: Fix imports

## v4.0.0 (2025-07-18)

### Feat

- **store**: LakeStore
- **store**: LakeStore

### Fix

- Tweak model mixin
- Tweak model mixin

### Refactor

- **store/lake**: Refactor to sql store base
- yolo ftm4
- **store/lake**: Refactor to sql store base

### Perf

- **store/lake**: More blooming
- **store/lake**: Ensure Z-Order during writes

## v0.8.7 (2025-06-18)

## v0.8.6 (2025-06-11)

### Fix

- **util**: Fix get_statements for multiple proxy datasets

## v0.8.5 (2025-05-27)

### Perf

- **util**: Make less statements for multi-dataset entities

## v0.8.4 (2025-05-12)

### Fix

- **js/api**: Clean up query properly

## v0.8.3 (2025-05-08)

### Feat

- **js**: Add url utils
- **js/utils**: Add countryNames as export
- **js**: Add utils

### Fix

- **js/api**: Don't restrict limit for api_key
- **js**: Clean api query properly
- dammit

### Perf

- **view**: Seperate count from stats

## v0.8.2 (2025-05-04)

### Feat

- **store**: Get similar entities based on resolver judgements
- Properly filter for descendant and matchable schematas

## v0.8.1 (2025-04-27)

## v0.8.0 (2025-01-16)

### Perf

- **io**: Don't handle serialization for read/write

## v0.7.1 (2025-01-03)

### Feat

- **util**: Add ensure_proxy uplevel function
- **model**: Add total_file_size to Dataset

### Fix

- **util**: Tweak get_country_name for gb/uk

## v0.7.0 (2024-12-04)

## v0.6.14 (2024-09-06)

## v0.6.13 (2024-08-20)

## v0.6.12 (2024-07-27)

### Feat

- **store**: Initialize with implicit catalog

### Perf

- **store/sql**: Don't use inner query if not needed

## v0.6.11 (2024-07-26)

## v0.6.10 (2024-07-25)

### Feat

- **query**: Add shorthands

### Fix

- **util**: Fix parse unknown listish filters

### Perf

- **view**: Don't fetch inverted adjacents by default

## v0.6.9 (2024-07-24)

### Feat

- **util**: Move utils from ftmstore-fastapi

## v0.6.8 (2024-07-11)

### Feat

- **docker**: Add arm64 build

### Fix

- **query**: generate unique hash for query state
- **io**: Ensure entity IDs
- **coverage**: Use str type for dates

### Perf

- **sql**: Remove duplicate country stats query

## v0.6.6 (2024-06-04)

## v0.6.5 (2024-05-20)

### Feat

- **store**: Add optional clickhouse uri

### Fix

- **store**: fix iterate method
- **sql**: cast SUM / AVG aggregations values

## v0.6.4 (2024-05-17)

### Fix

- Add missing dependency

## v0.6.3 (2024-05-17)

### Feat

- **cli**: generate dataset and catalog from json

### Fix

- **utils**: fix id generation functions

## v0.6.1 (2024-03-14)

### BREAKING CHANGE

- **util**: rename some functions

### Feat

- **store**: load file uri as MemoryStore

### Fix

- Numeric aggregations
- **store**: this was dumb

### Perf

- **tests**: Drop large test dataset and rely on external s3 tests

## v0.6.0 (2024-02-24)

### BREAKING CHANGE

- **model**: adjust Coverage & DatasetStats to nomenklatura

### Fix

- **io**: Fix missing import
- **model**: fix Entity

## v0.5.1 (2024-01-03)

### Feat

- **model**: Entity
- **io**: SmartHandler

### Fix

- **io**: handle stdin/out str vs bytest properly

## v0.5.0 (2023-11-12)

### Feat

- **store**: add optional clickhouse store via ftm-columnstore

### Fix

- **store**: fix coverage handling

## v0.4.0 (2023-10-19)

## v0.3.6 (2023-10-19)

### Fix

- **model**: fix coverage.years initialization

## v0.3.5 (2023-10-19)

### Feat

- **cli**: allow __in lookups with comma separated
- aggreate by common ancestor schema

### Fix

- **store**: don't use generator for adjacents

## v0.3.4 (2023-10-16)

### Feat

- **util**: add some string helper functions
- **aggregation**: add group by years
- **util**: clean_dict for serialization
- **aggregation**: add grouping
- **cli**: make-dataset from yaml
- **cli**: catalog iterate
- **store**: implement resolver

### Fix

- **io**: make read / write functions more stable
- gosh
- **model**: fix dataset.prefix initialization

### Perf

- **store**: adjust sql agg groups limit via env var

## v0.3.3 (2023-10-03)

### Feat

- **util**: get_country_code

### Fix

- **model**: convert empty str to None

## v0.3.2 (2023-09-28)

### Feat

- **filters**: filter by entity_id(s)/canonical_id(s)
- introduce simple search
- **util**: join_slug
- refactor filters for more options, add reverse lookups
- **store**: pass through resolver
- **store**: get contained catalog
- **io**: smart_stream
- **query/store**: sql aggregations
- **query/store**: where multi datasets, ensure dataset scope in store view
- **store**: get bulk adjacents
- aggregations
- **coverage**: more details
- **query**: add arbitrary where lookup keys
- **util**: test Enum membership
- nk stores
- **cli**: add sorting
- **query**: add sorting, slicing

### Fix

- fix benchmark script
- fix metadata singleton globally
- entity_id -> canonical_id
- **store**: fix initialize store dataset or catalog
- **model**: fiy typing for py3.10
- **catalog**: catalog.get return correct Dataset model
- **store**: fix coverage for emtpy Query
- **coverage**: add dates
- **query**: slicing
- **model**: ForwardRefs
- **sql**: order_by with respecting limit and offset
- **sql**: type casting for order by

## v0.2.1 (2023-08-07)

### BREAKING CHANGE

- load_proxy -> make_proxy

### Feat

- **io**: load_proxy: accept optional dataset

## v0.2.0 (2023-07-31)

### Feat

- **io**: add generic smart io cli
- CHANGELOG
- **cli**: add optional --coverage-uri
- **io**: add generic smart read/write
- **model**: coverage apply proxy stream
- offer coverage ctx standalone
- coverage collector

### Fix

- **io**: really kill smart_open
- **tests**: test pickle serialization better
- **io**: read in bytes per default
- **io**: discard default dataset more
- **enums**: fix StrEnum implementation for 'name' and 'value' props

## v0.1.6 (2023-07-28)

### Fix

- **types**: make py3.10 working

## v0.1.5 (2023-07-28)

### Feat

- **types**: export Schemata, Properties for other use
- **enums**: export Schemata, Properties for other use

## v0.1.4 (2023-07-27)

### Feat

- **io**: read smarter

### Fix

- **io**: discard default dataset

## v0.1.3 (2023-06-21)

### Feat

- **io**: add apply dataset logic
- **cli**: make arbitrary property filtering work

### Refactor

- **cli**: ➖ typer ➕ click

## v0.1.2 (2023-06-14)

## v0.1.1 (2023-06-14)

### BREAKING CHANGE

- ♻️ wip

### Fix

- smart_write_proxies
- erf
