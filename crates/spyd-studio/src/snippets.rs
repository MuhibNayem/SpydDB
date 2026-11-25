//! Curated SpydQL snippets and visual Collection DDL builder.

/// A reusable SpydQL snippet shown in the Command Palette and Snippets drawer.
#[derive(Debug, Clone, Copy)]
pub struct Snippet {
    pub title: &'static str,
    pub category: &'static str,
    pub description: &'static str,
    pub query: &'static str,
}

/// Curated library showcasing SpydDB's native multi-model capabilities.
pub const SNIPPETS: &[Snippet] = &[
    Snippet {
        title: "System Overview (All Stats)",
        category: "Diagnostics",
        description: "Buffer pool, WAL, storage, access, catalog, and security metrics",
        query: "system | stats all",
    },
    Snippet {
        title: "Active Queries",
        category: "Diagnostics",
        description: "Inspect currently running statements and elapsed times",
        query: "system | queries active",
    },
    Snippet {
        title: "List All Collections",
        category: "Catalog",
        description: "Show collections with live field and index counts",
        query: "system | stats collections",
    },
    Snippet {
        title: "List All Indexes",
        category: "Catalog",
        description: "Inspect B-Tree, HNSW, R-Tree, Full-Text, and Blind indexes",
        query: "system | stats indexes",
    },
    Snippet {
        title: "Hot & Cold Page Access",
        category: "Storage",
        description: "View page read/write frequency and hot/cold tiering class",
        query: "system | stats access",
    },
    Snippet {
        title: "Create Relational Collection",
        category: "DDL",
        description: "Typed collection with primary key, constraints, and secondary index",
        query: "create collection orders {\n  id: u64 primary auto_increment,\n  customer: string(80) not_null,\n  amount: decimal(12, 2) not_null,\n  status: string(24) default (\"pending\"),\n  index idx_customer on (customer)\n}",
    },
    Snippet {
        title: "Create Columnar Analytics Collection",
        category: "Columnar",
        description: "Immutable columnar segments for vectorized scans and aggregations",
        query: "create collection events {\n  id: u64 primary,\n  region: string(32),\n  latency_ms: f64,\n  status_code: u16,\n  store column for (id, region, latency_ms, status_code)\n}",
    },
    Snippet {
        title: "Create Schemaless Document Collection",
        category: "Documents",
        description: "Typed primary columns plus flexible JSON document storage",
        query: "create collection articles {\n  id: u64 primary,\n  title: text not_null,\n  schemaless\n}",
    },
    Snippet {
        title: "Create Vector + Geo Multi-Model Collection",
        category: "Vector & Geo",
        description: "Dense embeddings with HNSW index and WGS-84 geo_point with R-Tree",
        query: "create collection places {\n  id: u64 primary,\n  name: text not_null,\n  location: geo_point,\n  embedding: vector(4),\n  index idx_loc on (location) using rtree,\n  index idx_emb on (embedding) using hnsw\n}",
    },
    Snippet {
        title: "Parameterized Filter Query",
        category: "SpydQL",
        description: "Use bound parameters ($1) from the Parameter Drawer",
        query: "orders | where amount >= $1 | sort amount desc | take 50",
    },
    Snippet {
        title: "Window Ranking & Aggregation",
        category: "Analytics",
        description: "Group, aggregate, and sort with SpydQL pipeline operators",
        query: "events\n  | group by region\n  | agg total = count(), avg_latency = avg(latency_ms), max_latency = max(latency_ms)\n  | sort avg_latency desc",
    },
    Snippet {
        title: "Explain Analyze Query Plan",
        category: "Performance",
        description: "Measure physical operator timings, rows, and cost estimates",
        query: "explain analyze events | where status_code == 200 | count",
    },
    Snippet {
        title: "Streaming & Pipelines Status",
        category: "Streaming",
        description: "Inspect change streams, ILM data streams, transforms, and stream jobs",
        query: "system | stats change_streams",
    },
];

/// Supported SpydDB scalar/multi-model types in the visual Collection Creator.
pub const COMMON_TYPES: &[&str] = &[
    "u64",
    "i64",
    "u32",
    "i32",
    "f64",
    "bool",
    "text",
    "string(64)",
    "string(255)",
    "decimal(12, 2)",
    "timestamp",
    "date",
    "uuid",
    "json",
    "bytes",
    "vector(4)",
    "geo_point",
    "inet",
];

/// One field row in the visual Collection Creator Wizard.
#[derive(Debug, Clone)]
pub struct FieldDraft {
    pub name: String,
    pub data_type: String,
    pub primary: bool,
    pub not_null: bool,
    pub auto_increment: bool,
    pub encrypted: bool,
}

impl Default for FieldDraft {
    fn default() -> Self {
        Self {
            name: String::new(),
            data_type: "text".to_owned(),
            primary: false,
            not_null: false,
            auto_increment: false,
            encrypted: false,
        }
    }
}

/// Visual wizard draft that compiles into valid SpydQL `create collection` DDL.
#[derive(Debug, Clone)]
pub struct CollectionDraft {
    pub schema: String,
    pub name: String,
    pub columnar: bool,
    pub schemaless: bool,
    pub fields: Vec<FieldDraft>,
}

impl Default for CollectionDraft {
    fn default() -> Self {
        Self {
            schema: "public".to_owned(),
            name: "new_collection".to_owned(),
            columnar: false,
            schemaless: false,
            fields: vec![
                FieldDraft {
                    name: "id".to_owned(),
                    data_type: "u64".to_owned(),
                    primary: true,
                    not_null: true,
                    auto_increment: true,
                    encrypted: false,
                },
                FieldDraft {
                    name: "name".to_owned(),
                    data_type: "text".to_owned(),
                    primary: false,
                    not_null: true,
                    auto_increment: false,
                    encrypted: false,
                },
            ],
        }
    }
}

impl CollectionDraft {
    /// Generate exact SpydQL DDL from the current wizard state.
    pub fn to_ddl(&self) -> Result<String, String> {
        let name = self.name.trim();
        if name.is_empty() {
            return Err("Collection name cannot be empty.".to_owned());
        }
        let valid_fields: Vec<&FieldDraft> = self
            .fields
            .iter()
            .filter(|f| !f.name.trim().is_empty())
            .collect();
        if valid_fields.is_empty() {
            return Err("Add at least one field.".to_owned());
        }

        let mut items = Vec::new();
        let mut field_names = Vec::new();

        for field in &valid_fields {
            let fname = field.name.trim();
            field_names.push(format!("`{}`", fname.replace('`', "``")));
            let mut def = format!("`{}`: {}", fname.replace('`', "``"), field.data_type.trim());
            if field.primary {
                def.push_str(" primary");
            }
            if field.not_null {
                def.push_str(" not_null");
            }
            if field.auto_increment {
                def.push_str(" auto_increment");
            }
            if field.encrypted {
                def.push_str(" encrypted");
            }
            items.push(def);
        }

        if self.schemaless {
            items.push("schemaless".to_owned());
        }
        if self.columnar {
            items.push(format!("store column for ({})", field_names.join(", ")));
        }

        let target = if self.schema.trim().is_empty() || self.schema.trim() == "public" {
            format!("`{}`", name.replace('`', "``"))
        } else {
            format!(
                "`{}`.`{}`",
                self.schema.trim().replace('`', "``"),
                name.replace('`', "``")
            )
        };

        Ok(format!(
            "create collection {target} {{\n  {}\n}}",
            items.join(",\n  ")
        ))
    }
}
