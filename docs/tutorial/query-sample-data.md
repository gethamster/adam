---
title: "Query Sample Data"
description: "Part 3 of the Build an Agent tutorial. Add a run_sql tool over a local sample dataset and watch the tool loop."
---

The analytics assistant can hold a conversation, but it can't see a single row of data. Give it a
tool. A tool is the action primitive. Typed input goes in, your code runs, structured output comes
back. The name the model sees is the filename, so `agent/tools/run_sql.rs` becomes the tool
`run_sql`.

## Install the sample database

eve's tutorial uses `sql.js` (SQLite compiled to WebAssembly) since JS has no native SQLite
binding. adam has no WASM-vs-native distinction to work around — add a native, in-process SQLite
crate directly, such as [`rusqlite`](https://crates.io/crates/rusqlite):

```bash
cargo add rusqlite --features bundled
```

The `bundled` feature compiles SQLite itself, so no system SQLite library is required.

## A tiny sample dataset

Create `agent/lib/sample_db.rs` with the dataset below. These four orders and three customers
supply the data for every remaining tutorial step. No database server, account, or connection
string is needed. The dataset is recreated when the app restarts:

```rust title="agent/lib/sample_db.rs"
use rusqlite::Connection;
use std::sync::{Mutex, OnceLock};

const SEED: &str = r#"
  CREATE TABLE orders (id INTEGER, customer_id INTEGER, amount_cents INTEGER, created_at TEXT);
  INSERT INTO orders VALUES
    (1, 10, 4200, '2026-05-01'), (2, 10, 1500, '2026-05-03'),
    (3, 11, 9900, '2026-05-04'), (4, 12,  800, '2026-05-06');
  CREATE TABLE customers (id INTEGER, name TEXT, plan TEXT);
  INSERT INTO customers VALUES
    (10, 'Acme', 'pro'), (11, 'Globex', 'enterprise'), (12, 'Initech', 'free');
"#;

fn db() -> &'static Mutex<Connection> {
    static DB: OnceLock<Mutex<Connection>> = OnceLock::new();
    DB.get_or_init(|| {
        let conn = Connection::open_in_memory().expect("open in-memory sqlite");
        conn.execute_batch(SEED).expect("seed sample data");
        Mutex::new(conn)
    })
}

pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

/// Runs a single read-only `SELECT`, wrapped so writes and multiple statements are rejected, and
/// caps output at 501 rows (the extra row lets the tool report truncation).
pub fn run_read_only_sql(sql: &str) -> Result<QueryResult, anyhow::Error> {
    let trimmed = sql.trim().trim_end_matches(';');
    let wrapped = format!("SELECT * FROM (\n{trimmed}\n) LIMIT 501");
    let conn = db().lock().unwrap();
    let mut statement = conn.prepare(&wrapped)?;
    let columns: Vec<String> = statement.column_names().into_iter().map(str::to_string).collect();
    let column_count = columns.len();
    let mut rows = Vec::new();
    let mut query_rows = statement.query([])?;
    while rows.len() < 501 {
        let Some(row) = query_rows.next()? else { break };
        let mut values = Vec::with_capacity(column_count);
        for i in 0..column_count {
            let value: rusqlite::types::Value = row.get(i)?;
            values.push(format!("{value:?}"));
        }
        rows.push(values);
    }
    Ok(QueryResult { columns, rows })
}
```

(Illustrative — real, standard `rusqlite` API, but not itself run through `cargo test
-p docs-snippets`, since adding a new SQLite dependency to the shared snippets crate for one
tutorial page wasn't worth the build cost; verify against `rusqlite`'s own docs before copying
verbatim.)

Unlike eve's outer-`SELECT`-wrapping trick (needed because `sql.js`'s `prepare()` silently accepts
only the first statement of a multi-statement input), the same wrapping technique works here for
the same reason: it lets SQLite accept read queries, including `WITH` queries, while rejecting
writes and configuration statements, and `query_map`-style row iteration naturally stops at one
statement.

This is an in-memory tutorial database. A row limit does not bound the work needed to compute a
query; use database-enforced read-only permissions and query timeouts when adapting the tool to a
production database.

## Define the run_sql tool

```rust title="agent/tools/run_sql.rs"
use adam::prelude::*;
use crate::lib::sample_db::run_read_only_sql;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// A single read-only SELECT statement.
    pub sql: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
    pub truncated: bool,
}

/// Run a read-only SQL query against the analytics tables (orders, customers) and return the
/// columns and rows.
#[adam::tool]
pub async fn run_sql(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let result = run_read_only_sql(&input.sql)?;
    // Bound the output so a wide query can't flood the model's context.
    let truncated = result.rows.len() > 500;
    let rows = result.rows.into_iter().take(500).collect();
    Ok(Output { columns: result.columns, rows, truncated })
}
```

Tools run in your app process with full access to the environment, not in the sandbox. The
`Input` struct both validates the call and types the input you get inside `run_sql`. For output
bounding, `to_model_output`, and authorization, see [Tools](../tools/overview.md).

## Watch the tool loop

Restart the server and ask:

```text
Which customer has spent the most, and how much?
```

Watch the loop play out on the event stream (see [Sessions, runs & streaming](../concepts/sessions-runs-and-streaming.md)).
The model emits a `run_sql` call, adam runs your handler, and the rows come back as a tool result.
The model reads them and answers with a real number. The result is Globex with 9,900 cents
($99.00). The amounts are stored in cents, so divide by 100 when reporting dollars. adam drove the
whole loop; you supplied the tool.

Keep `run_sql` and the sample database for the rest of the tutorial. When you have your own data
service, [Connect a warehouse](./connect-a-warehouse.md) explains the optional integration.

→ Next: [Run analysis](./run-analysis.md)

Learn more: [Tools](../tools/overview.md)
