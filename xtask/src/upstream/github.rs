use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use std::{process::Command, thread, time::Duration};

pub(super) trait Api {
    fn graphql(&mut self, query: &str) -> Result<Value>;
    fn rest(&mut self, path: &str) -> Result<Value>;
}

pub(super) struct Github;
impl Github {
    fn execute(args: &[&str]) -> Result<Value> {
        // Retry reads only. No mutation API is exposed by this collector.
        for attempt in 0..4 {
            let result = Command::new("gh")
                .args(args)
                .output()
                .context("run authenticated GitHub CLI")?;
            if result.status.success() {
                let value: Value =
                    serde_json::from_slice(&result.stdout).context("decode GitHub response")?;
                ensure!(
                    value.get("errors").is_none(),
                    "GitHub GraphQL response contains errors; collection incomplete"
                );
                return Ok(value);
            }
            if attempt == 3 {
                bail!(
                    "GitHub read failed ({}); collection remains incomplete: {}",
                    result.status,
                    String::from_utf8_lossy(&result.stderr)
                );
            }
            thread::sleep(Duration::from_secs(1 << attempt));
        }
        unreachable!()
    }
}
impl Api for Github {
    fn graphql(&mut self, query: &str) -> Result<Value> {
        let field = format!("query={query}");
        let response = Self::execute(&["api", "graphql", "-f", &field])?;
        response
            .get("data")
            .filter(|v| v.is_object())
            .cloned()
            .context("missing GraphQL data")
    }
    fn rest(&mut self, path: &str) -> Result<Value> {
        ensure!(allowed_upstream_path(path), "unexpected upstream API scope");
        Self::execute(&["api", "--method", "GET", path])
    }
}

fn allowed_upstream_path(path: &str) -> bool {
    path.starts_with("repos/vercel/")
        && !path
            .split('?')
            .next()
            .unwrap_or_default()
            .split('/')
            .any(|segment| matches!(segment, "." | ".."))
}

pub(super) fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .with_context(|| format!("missing upstream {key}"))
}
pub(super) fn array<'a>(value: &'a Value, key: &str) -> Result<&'a Vec<Value>> {
    value[key]
        .as_array()
        .with_context(|| format!("missing upstream {key}"))
}
pub(super) fn number(value: &Value, key: &str) -> Result<u64> {
    value[key]
        .as_u64()
        .with_context(|| format!("missing upstream {key}"))
}
pub(super) fn quoted(value: &str) -> String {
    serde_json::to_string(value).expect("strings are JSON serializable")
}
pub(super) fn next_cursor(value: &Value) -> Result<Option<String>> {
    match value["pageInfo"]["hasNextPage"].as_bool() {
        Some(true) => Ok(Some(string(&value["pageInfo"], "endCursor")?.to_string())),
        Some(false) => Ok(None),
        None => bail!("missing GitHub pagination evidence"),
    }
}

#[cfg(test)]
mod tests {
    use super::allowed_upstream_path;

    #[test]
    fn allows_comparison_ranges_without_allowing_path_traversal() {
        assert!(allowed_upstream_path(
            "repos/vercel/eve/compare/abc...def?per_page=100"
        ));
        assert!(!allowed_upstream_path("repos/vercel/eve/../private"));
        assert!(!allowed_upstream_path("repos/vercel/eve/./commits"));
        assert!(!allowed_upstream_path("repos/other/eve/commits"));
    }
}
