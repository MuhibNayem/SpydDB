# Vector Search, Spatial, In-Engine ML & Graph

SpydDB executes HNSW approximate nearest-neighbor vector search, R-Tree 2D geospatial bounding-box queries, deterministic ML scoring/training, and graph traversals over standard transactional collections — enabling true 4-model hybrid queries inside a single snapshot.

## 1. HNSW Vector Similarity Search

Declare fixed-dimension `vector(dim)` fields (up to 65,536 dimensions) and attach an `hnsw` index:

```spydql
create collection catalog_items {
  id: u64 primary auto_increment,
  title: text not null,
  description: text not null,
  category: string(64) not null,
  coords: geopoint,
  embedding: vector(384) not null,

  index idx_items_vec on (embedding) using hnsw,
  index idx_items_fts on (title, description) using fulltext,
  index idx_items_geo on (coords) using geo
}
```

Query top-$k$ nearest neighbors with `nearest(field, $query_vec, k)`:

```spydql
catalog_items
| where nearest(embedding, $1, 20)
| pick id, title, vector_similarity(embedding, $1) as score
| sort score desc
| take 10
```

### Vector Math Functions

| Function | Description |
|---|---|
| `vector_dot(a, b)` | Dot product ($\sum a_i b_i$) |
| `vector_norm(a)` | Euclidean $L_2$ norm ($\sqrt{\sum a_i^2}$) |
| `vector_distance(a, b)` | Euclidean distance ($\sqrt{\sum (a_i - b_i)^2}$) |
| `vector_similarity(a, b)` | Cosine similarity ($\frac{a \cdot b}{\|a\| \|b\|}$) |
| `vector_normalize(a)` | Unit-normalized vector (returns zero vector unchanged on zero input) |
| `vector_centroid(v1, v2, ...)` | Element-wise mean vector |

## 2. R-Tree Geospatial Queries (`geopoint` & `geo_within`)

Filter geographic points using indexed bounding boxes (`geo_within(point, min_lat, min_lng, max_lat, max_lng)`):

```spydql
catalog_items
| where geo_within(coords, 37.70, -122.52, 37.82, -122.36)
| pick id, title, coords
| take 50
```

All official SDKs provide native `GeoPoint(lat, lng)` value types (`Vector` / `VectorValue` for embeddings).

## 3. Hybrid 4-Model Omni Query (One Snapshot)

Combine **HNSW vector search**, **BM25 full-text search**, **R-Tree geospatial bounding**, and **relational filtering** in a single query plan — intersecting index candidate sets under one consistent MVCC snapshot and security context:

```spydql
with semantic_hits as (
  catalog_items | where nearest(embedding, $1, 50) | pick id
)
| catalog_items
| where id in (semantic_hits | pick id)
    and match(description, "wireless mechanical")
    and geo_within(coords, 37.60, -122.60, 37.90, -122.20)
    and category == "peripherals"
| pick id, title, vector_similarity(embedding, $1) as relevance
| sort relevance desc
| take 10
```

Run `explain` to inspect the candidate-set intersection across HNSW, Full-Text BM25, and Geo indexes.

## 4. In-Engine ML Scoring & Model Training

Score rows directly inside SpydQL queries without moving sensitive PII or financial rows out to an external inference server.

### Supported JSON Model Definitions

```json
{ "kind": "linear", "weights": [0.1, 0.01], "bias": 0.0 }
```

```json
{ "kind": "logistic", "weights": [1.0, 0.05], "bias": -50.0, "threshold": 0.5 }
```

```json
{
  "kind": "decision_list",
  "rules": [
    { "feature": 0, "op": "less", "value": 60, "score": 1 },
    { "feature": 0, "op": "greater_or_equal", "value": 60, "score": 2 }
  ],
  "default": 0
}
```

### Scoring Rows with `ml_score` & `ml_class`

Store models in a collection or pass one as a `$model` parameter:

```spydql
-- Score with a parameter model (handle nullable inputs explicitly via coalesce)
customers
| where ml_class($1, coalesce(age, 0), coalesce(income, 0))
| pick id, ml_score($1, coalesce(age, 0), coalesce(income, 0)) as risk_score
| sort risk_score desc
| take 50

-- Or join directly against a `models` table storing approved JSON weights
models
| join customers on true
| where models.name == "churn_v3"
| pick customers.id, ml_score(models.body, coalesce(customers.tenure, 0), coalesce(customers.spend, 0)) as churn_score
```

> **Fail-Closed Null Rule:** Unlike standard arithmetic operators, `ml_score` and `ml_class` fail immediately on `NULL` feature inputs rather than silently coercing missing features to zero. Wrap nullable columns explicitly with `coalesce(col, fallback)`.

### Fitting Models Per Group (`ml_train`)

Fit a linear/logistic model directly across rows read by a query:

```spydql
training_samples
| group by segment
| agg ml_train(age, tenure, converted) as fitted_model
```

## 5. Graph Analytics Over Edge Collections

Model graphs as standard transactional edge collections so every edge automatically receives ACID commits, tenant partitioning, row policies, backups, and PITR:

```spydql
create collection service_edges {
  id: u64 primary auto_increment,
  from_node: string(120) not null,
  to_node: string(120) not null,
  weight: f64 not null default 1.0,
  index idx_from on from_node,
  index idx_to on to_node
}
```

Traverse multi-hop neighborhoods via recursive CTE pipelines or query graph edges directly for dependency maps, shortest paths, connected components, cycles, and PageRank analysis.
