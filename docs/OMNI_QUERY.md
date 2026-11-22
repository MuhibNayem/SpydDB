# Omni acceptance query

This is the executable U13 proof: one SonicQL statement reads four models
under one snapshot and one security context.

```sonicql
with nearby as (
  omni_docs | where nearest(v, $1, 2) | pick id
)
| omni_docs
| where id in (nearby | pick id)
    and match(body, "fox")
    and geo_within(p, -1, -1, 1, 2)
    and region == 1
| pick id
```

It uses:

- HNSW vector index on `v`,
- full-text index on `body`,
- geo index on `p`,
- row predicate on `region`.

Proof:

```sh
cargo test -p sonic-query --test database \
  one_sonicql_query_combines_row_fulltext_vector_and_geo
```

The test seeds `omni_docs` and asserts exactly one row (`id = 1`). The
statement is one snapshot and one security context.

The planner now intersects the full-text, HNSW, and geo candidate sets in one
scan, with the row predicate applied after. The test also checks that `explain`
shows the intersection.

## Approximate aggregates

Two bounded-memory aggregates are available:

```sonicql
events | agg approx_count_distinct(user_id) as users
events | agg approx_percentile(latency_ms, 0.95) as p95
```

Continuous aggregates use the same materialized-view engine with an explicit
refresh interval:

```sonicql
create continuous agg hourly_sales from orders {
  | group by hour(at) | agg count() as n, sum(total) as total
  | refresh every 1m
}
```

The source must end in a grouping or aggregate. Read the result as a view;
`refresh materialized view hourly_sales` forces a build, and the background
refresher rebuilds it only when `refresh every` is due.

`approx_count_distinct` uses a 4,096-register HyperLogLog sketch; its relative
standard error is about 1.6%. `approx_percentile` uses a bounded centroid
sketch and accepts a fraction in `(0, 1)`; it reports a rank-error bound rather
than pretending to be exact. Both skip NULL, merge across grouping spill runs,
and answer `0`/NULL for an empty input. Approximate aggregates cannot be nested
inside another aggregate, and their argument must be a value expression.

This proves the **query surface and candidate intersection**. The measured
single-host workload is in [`OMNI_BENCHMARK.md`](OMNI_BENCHMARK.md). It does not
yet prove a cross-engine win; that comparison remains open.
