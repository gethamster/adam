//! The upstream Chart card fallback exposes its data as an ASCII table on GitLab.
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GitLabChartSeries {
    pub name: String,
    pub data: Vec<(String, f64)>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum GitLabChart {
    Pie {
        segments: Vec<(String, f64)>,
    },
    /// Bar, line and area charts share the same textual fallback on GitLab.
    Series {
        categories: Vec<String>,
        series: Vec<GitLabChartSeries>,
        x_label: Option<String>,
    },
}
fn ascii(headers: Vec<String>, rows: Vec<Vec<String>>) -> String {
    let columns = std::iter::once(&headers)
        .chain(rows.iter())
        .map(Vec::len)
        .max()
        .unwrap_or(0);
    if columns == 0 {
        return String::new();
    }
    let widths = (0..columns)
        .map(|i| {
            std::iter::once(&headers)
                .chain(rows.iter())
                .map(|r| r.get(i).map(|s| s.encode_utf16().count()).unwrap_or(0))
                .max()
                .unwrap_or(0)
        })
        .collect::<Vec<_>>();
    let row = |cells: &Vec<String>| {
        (0..columns)
            .map(|i| {
                let text = cells.get(i).map(String::as_str).unwrap_or_default();
                format!(
                    "{text}{}",
                    " ".repeat(widths[i].saturating_sub(text.encode_utf16().count()))
                )
            })
            .collect::<Vec<_>>()
            .join(" | ")
            .trim_end()
            .to_string()
    };
    let mut result = vec![
        row(&headers),
        widths
            .iter()
            .map(|width| "-".repeat(*width))
            .collect::<Vec<_>>()
            .join("-|-"),
    ];
    result.extend(rows.iter().map(row));
    result.join("\n")
}
impl GitLabChart {
    pub(crate) fn render(&self, title: &str) -> String {
        let (headers, rows) = match self {
            Self::Pie { segments } => (
                vec!["Label".into(), "Value".into()],
                segments
                    .iter()
                    .map(|(label, value)| vec![label.clone(), value.to_string()])
                    .collect(),
            ),
            Self::Series {
                categories,
                series,
                x_label,
            } => {
                let headers = std::iter::once(x_label.clone().unwrap_or_default())
                    .chain(series.iter().map(|s| s.name.clone()))
                    .collect();
                let rows = categories
                    .iter()
                    .map(|category| {
                        std::iter::once(category.clone())
                            .chain(series.iter().map(|s| {
                                s.data
                                    .iter()
                                    .find(|(label, _)| label == category)
                                    .map(|(_, v)| v.to_string())
                                    .unwrap_or_default()
                            }))
                            .collect()
                    })
                    .collect();
                (headers, rows)
            }
        };
        format!("{title}\n{}", ascii(headers, rows))
    }
}
