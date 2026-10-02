//! Opt-in MCP Apps resource. Content is packaged with the agent, never fetched from a caller URI.
use rmcp::model::Tool;
use serde_json::{Value, json};

/// One immutable HTML view shared by the tools published on a channel.
#[derive(Clone)]
pub struct McpUiResource {
    uri: String,
    name: String,
    html: String,
}

impl McpUiResource {
    pub fn new(uri: &str, name: &str, html: &str) -> Result<Self, crate::BoxError> {
        let parsed = url::Url::parse(uri)?;
        if parsed.scheme() != "ui" || parsed.host_str().is_none() || name.trim().is_empty() {
            return Err("MCP Apps require a ui:// resource URI and a name.".into());
        }
        Ok(Self {
            uri: uri.into(),
            name: name.into(),
            html: html.into(),
        })
    }

    pub(crate) fn tools(&self, tools: impl Iterator<Item = Tool>) -> Vec<Tool> {
        tools
            .map(|mut tool| {
                let mut metadata = tool.meta.unwrap_or_default();
                metadata.insert(
                    "ui".into(),
                    json!({"resourceUri": self.uri, "visibility": ["model", "app"]}),
                );
                metadata.insert("openai/outputTemplate".into(), json!(self.uri));
                tool.meta = Some(metadata);
                tool
            })
            .collect()
    }

    pub(crate) fn descriptor(&self) -> Value {
        json!({"uri": self.uri, "name": self.name, "mimeType":"text/html;profile=mcp-app", "_meta":{"ui":{}}})
    }

    pub(crate) fn read(&self, uri: &str) -> Option<Value> {
        (uri == self.uri).then(|| json!({"contents":[{
            "uri": self.uri, "mimeType":"text/html;profile=mcp-app", "text":self.html,
            "_meta":{"ui":{"prefersBorder":true,"csp":{"connectDomains":[],"resourceDomains":[],"frameDomains":[]}}}
        }]}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_non_app_uris() {
        for uri in [
            "file:///etc/passwd",
            "https://example.com",
            "ui:opaque",
            "invalid",
        ] {
            assert!(McpUiResource::new(uri, "Work", "").is_err());
        }
    }
}
