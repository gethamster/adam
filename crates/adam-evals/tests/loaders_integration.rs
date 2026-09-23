//! 1:1 ports of eve's `evals/loaders/json.integration.test.ts` and
//! `evals/loaders/yaml.integration.test.ts`: real files in a per-case temp directory.

use std::path::PathBuf;

use adam_evals::loaders::json::load_json;
use adam_evals::loaders::yaml::load_yaml;
use serde_json::json;

/// eve's `mkdtemp` + `rm` pair.
struct TempDir(PathBuf);

impl TempDir {
    async fn new(case: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("adam-eval-loaders-{case}-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        Self(dir)
    }

    async fn write(&self, name: &str, contents: &str) -> String {
        let path = self.0.join(name);
        tokio::fs::write(&path, contents).await.unwrap();
        path.to_str().unwrap().to_string()
    }

    fn path(&self, name: &str) -> String {
        self.0.join(name).to_str().unwrap().to_string()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// -- loadJson ------------------------------------------------------------------

#[tokio::test]
async fn loads_and_parses_a_json_file() {
    let dir = TempDir::new("json-object").await;
    let path = dir
        .write(
            "test.json",
            &json!({ "name": "test", "value": 42 }).to_string(),
        )
        .await;
    assert_eq!(
        load_json(&path).await.unwrap(),
        json!({ "name": "test", "value": 42 })
    );
}

#[tokio::test]
async fn loads_a_json_array() {
    let dir = TempDir::new("json-array").await;
    let path = dir.write("test.json", "[1,2,3]").await;
    assert_eq!(load_json(&path).await.unwrap(), json!([1, 2, 3]));
}

#[tokio::test]
async fn throws_on_missing_json_file() {
    let dir = TempDir::new("json-missing").await;
    assert!(load_json(&dir.path("nonexistent.json")).await.is_err());
}

#[tokio::test]
async fn throws_on_invalid_json() {
    let dir = TempDir::new("json-invalid").await;
    let path = dir.write("invalid.json", "not valid json").await;
    assert!(load_json(&path).await.is_err());
}

// -- loadYaml ------------------------------------------------------------------

#[tokio::test]
async fn loads_and_parses_a_yaml_file() {
    let dir = TempDir::new("yaml-flat").await;
    let path = dir.write("test.yaml", "name: test\nvalue: 42\n").await;
    assert_eq!(
        serde_json::Value::Object(load_yaml(&path).await.unwrap()),
        json!({ "name": "test", "value": 42 })
    );
}

#[tokio::test]
async fn loads_a_yaml_file_with_frontmatter_delimiters() {
    let dir = TempDir::new("yaml-frontmatter").await;
    let path = dir.write("test.yaml", "---\nname: test\n---\n").await;
    assert_eq!(
        serde_json::Value::Object(load_yaml(&path).await.unwrap()),
        json!({ "name": "test" })
    );
}

#[tokio::test]
async fn loads_nested_yaml_structures() {
    let dir = TempDir::new("yaml-nested").await;
    let path = dir
        .write(
            "test.yaml",
            "cases:\n  - id: case-1\n    prompt: hello\n  - id: case-2\n    prompt: world\n",
        )
        .await;
    assert_eq!(
        serde_json::Value::Object(load_yaml(&path).await.unwrap()),
        json!({
            "cases": [
                { "id": "case-1", "prompt": "hello" },
                { "id": "case-2", "prompt": "world" },
            ],
        })
    );
}

#[tokio::test]
async fn throws_on_missing_yaml_file() {
    let dir = TempDir::new("yaml-missing").await;
    assert!(load_yaml(&dir.path("nonexistent.yaml")).await.is_err());
}
