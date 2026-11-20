//! The smaller function-like macros.

use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::{Expr, Ident, Token};

use crate::agent::json_object_tokens;
use crate::config::{ConfigObject, ConfigValue, option_into, option_verbatim, parse_config};

fn default_fn(body: TokenStream) -> TokenStream {
    quote! {
        pub fn __adam_default() -> ::adam::Export {
            #body
        }
    }
}

pub fn expand_skill(input: TokenStream) -> syn::Result<TokenStream> {
    let config = parse_config(input)?;
    config.reject_unknown(
        &["description", "markdown", "license", "metadata", "files"],
        "skill",
    )?;
    let description = config.require("description", "skill")?.expr()?;
    let markdown = config.require("markdown", "skill")?.expr()?;
    let license = option_into(config.get("license"))?;
    let metadata = match config.get("metadata") {
        None => quote!(::std::option::Option::None),
        Some(ConfigValue::Object(object)) => {
            let entries: Vec<TokenStream> = object
                .entries
                .iter()
                .map(|entry| {
                    let key = &entry.key;
                    let value = entry.value.expr()?;
                    Ok(quote!((::std::string::String::from(#key), ::std::string::String::from(#value))))
                })
                .collect::<syn::Result<_>>()?;
            quote!(::std::option::Option::Some(::adam::__private::metadata_map([#(#entries),*])))
        }
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(#expr))
        }
    };
    let files = option_verbatim(config.get("files"))?;
    Ok(default_fn(quote! {
        ::adam::Export::Skill(::std::sync::Arc::new(::adam::SkillDefinition {
            description: ::std::string::String::from(#description),
            license: #license,
            markdown: ::std::string::String::from(#markdown),
            metadata: #metadata,
            files: #files,
        }))
    }))
}

pub fn expand_instructions(input: TokenStream) -> syn::Result<TokenStream> {
    // Either a bare expression or `{ content, role }`.
    if let Ok(config) = syn::parse2::<ConfigObject>(input.clone())
        && config.get("content").is_some()
    {
        config.reject_unknown(&["content", "role"], "instructions")?;
        let content = config.require("content", "instructions")?.expr()?;
        let role = match config.get("role") {
            None => quote!(::std::option::Option::None),
            Some(value) => match value.as_str_lit() {
                Some(lit) => match lit.value().as_str() {
                    "system" => quote!(::std::option::Option::Some(
                        ::adam::InstructionsRole::System
                    )),
                    "user" => quote!(::std::option::Option::Some(::adam::InstructionsRole::User)),
                    other => {
                        return Err(syn::Error::new(
                            lit.span(),
                            format!(
                                "unknown instructions role {other:?}; expected \"system\" or \"user\""
                            ),
                        ));
                    }
                },
                None => {
                    let expr = value.expr()?;
                    quote!(::std::option::Option::Some(#expr))
                }
            },
        };
        return Ok(default_fn(quote! {
            ::adam::Export::Instructions(::std::sync::Arc::new(::adam::InstructionsDefinition {
                content: ::std::string::String::from(#content),
                role: #role,
            }))
        }));
    }
    let content: Expr = syn::parse2(input)?;
    Ok(default_fn(quote! {
        ::adam::Export::Instructions(::std::sync::Arc::new(::adam::InstructionsDefinition::system(#content)))
    }))
}

pub fn expand_schedule(input: TokenStream) -> syn::Result<TokenStream> {
    let config = parse_config(input)?;
    config.reject_unknown(&["cron", "markdown", "run"], "schedule")?;
    let cron = config.require("cron", "schedule")?.expr()?;
    match (config.get("markdown"), config.get("run")) {
        (Some(markdown), None) => {
            let markdown = markdown.expr()?;
            Ok(default_fn(quote! {
                ::adam::Export::Schedule(::std::sync::Arc::new(
                    ::adam::ScheduleDefinition::markdown(#cron, #markdown),
                ))
            }))
        }
        (None, Some(run)) => {
            let run = run.expr()?;
            Ok(default_fn(quote! {
                ::adam::Export::Schedule(::std::sync::Arc::new(
                    ::adam::ScheduleDefinition::run(#cron, ::adam::__private::schedule_run(#run)),
                ))
            }))
        }
        (Some(_), Some(_)) => Err(syn::Error::new(
            config.span,
            "a schedule has exactly one body: `markdown` or `run`",
        )),
        (None, None) => Err(syn::Error::new(
            config.span,
            "a schedule needs a body: `markdown` or `run`",
        )),
    }
}

pub fn expand_hook(input: TokenStream) -> syn::Result<TokenStream> {
    let config = parse_config(input)?;
    let mut entries = Vec::new();
    for entry in &config.entries {
        let key = &entry.key;
        let handler = entry.value.expr()?;
        entries.push(quote! {
            __events.insert(
                ::adam::__private::hook_event_key(#key),
                ::adam::__private::hook_handler(#handler),
            );
        });
    }
    Ok(default_fn(quote! {
        let mut __events = ::std::collections::BTreeMap::new();
        #(#entries)*
        ::adam::Export::Hook(::std::sync::Arc::new(::adam::HookDefinition { events: __events }))
    }))
}

/// `Export::<Variant>(Arc::new(expr))`, or `Export::<Variant>(expr)` when `arc` is false.
pub fn expand_wrapped(input: TokenStream, variant: &str, arc: bool) -> syn::Result<TokenStream> {
    let expr: Expr = syn::parse2(input)?;
    let variant = Ident::new(variant, Span::call_site());
    let value = if arc {
        quote!(::std::sync::Arc::new(#expr))
    } else {
        quote!(#expr)
    };
    Ok(default_fn(quote!(::adam::Export::#variant(#value))))
}

pub fn expand_export(input: TokenStream) -> syn::Result<TokenStream> {
    let expr: Expr = syn::parse2(input)?;
    Ok(default_fn(quote!(::adam::Export::from(#expr))))
}

pub fn expand_sentinel(input: TokenStream, variant: &str) -> syn::Result<TokenStream> {
    if !input.is_empty() {
        return Err(syn::Error::new(
            Span::call_site(),
            "this sentinel takes no arguments",
        ));
    }
    let variant = Ident::new(variant, Span::call_site());
    Ok(default_fn(quote!(::adam::Export::#variant)))
}

struct DynamicInput {
    kind: Ident,
    evaluate: Expr,
}

impl Parse for DynamicInput {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let kind: Ident = input.parse()?;
        let evaluate: Expr = input.parse().map_err(|error| {
            syn::Error::new(input.span(), format!("expected one dynamic resolver function, for example `tools |ctx| async move {{ ... }}`: {error}"))
        })?;
        Ok(DynamicInput { kind, evaluate })
    }
}

pub fn expand_dynamic(input: TokenStream) -> syn::Result<TokenStream> {
    let DynamicInput { kind, evaluate } = syn::parse2(input)?;
    let kind_name = kind.to_string();
    let (result_ty, wrap): (TokenStream, Option<TokenStream>) = match kind_name.as_str() {
        "tools" => (
            quote!(::adam::DynamicToolResult),
            Some(quote!(DynamicTools)),
        ),
        "skills" => (
            quote!(::adam::DynamicSkillResult),
            Some(quote!(DynamicSkills)),
        ),
        "instructions" => (
            quote!(::adam::DynamicInstructionsResult),
            Some(quote!(DynamicInstructions)),
        ),
        "connections" => (
            quote!(::adam::DynamicConnectionResult),
            Some(quote!(DynamicConnections)),
        ),
        "subagent" => (quote!(::adam::DynamicSubagentResult), None),
        "model" => (quote!(::adam::DynamicModelResult), None),
        other => {
            return Err(syn::Error::new(
                kind.span(),
                format!(
                    "unknown dynamic kind `{other}`; expected tools, skills, instructions, connections, subagent or model"
                ),
            ));
        }
    };
    let definition = quote! {
        ::adam::DynamicDefinition::<#result_ty>::new(
            ::adam::__private::dynamic_resolver::<#result_ty, _, _, _>(#evaluate),
        )
    };
    Ok(match (kind_name.as_str(), wrap) {
        ("model", _) => quote!(::adam::AgentModel::Dynamic(::std::sync::Arc::new(#definition))),
        ("subagent", _) => default_fn(quote! {
            ::adam::Export::Subagent(::adam::SubagentExport::Dynamic {
                definition: ::std::sync::Arc::new(#definition),
                build: ::std::option::Option::None,
            })
        }),
        (_, Some(variant)) => {
            default_fn(quote!(::adam::Export::#variant(::std::sync::Arc::new(#definition))))
        }
        (_, None) => unreachable!(),
    })
}

struct MountInput {
    package: syn::Path,
    config: Option<Expr>,
}

impl Parse for MountInput {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let package: syn::Path = input.parse()?;
        let config = if input.peek(Token![,]) {
            input.parse::<Token![,]>()?;
            if input.is_empty() {
                None
            } else {
                Some(input.parse()?)
            }
        } else {
            None
        };
        Ok(MountInput { package, config })
    }
}

pub fn expand_mount(input: TokenStream) -> syn::Result<TokenStream> {
    let MountInput { package, config } = syn::parse2(input)?;
    let mounted = match config {
        Some(config) => quote!(::adam::__private::mount_with_config(&#package::PACKAGE, #config)),
        None => quote!(::adam::__private::mount(&#package::PACKAGE)),
    };
    Ok(default_fn(
        quote!(::adam::Export::Extension(::std::sync::Arc::new(#mounted))),
    ))
}

fn headers_expr(value: Option<&ConfigValue>) -> syn::Result<TokenStream> {
    Ok(match value {
        None => quote!(::std::option::Option::None),
        Some(ConfigValue::Object(object)) => {
            let json = json_object_tokens(object)?;
            quote!(::std::option::Option::Some(::adam::__private::static_headers(#json)))
        }
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(#expr))
        }
    })
}

pub fn expand_subagent_remote(input: TokenStream) -> syn::Result<TokenStream> {
    let config = parse_config(input)?;
    config.reject_unknown(
        &[
            "auth",
            "description",
            "forward_principal",
            "headers",
            "output_schema",
            "path",
            "remote_protocol",
            "tool",
            "url",
        ],
        "remote subagent",
    )?;
    let url = config.require("url", "remote subagent")?.expr()?;
    let description = config.require("description", "remote subagent")?.expr()?;
    let auth = option_verbatim(config.get("auth"))?;
    let forward_principal = option_verbatim(config.get("forward_principal"))?;
    let headers = headers_expr(config.get("headers"))?;
    let output_schema = option_into(config.get("output_schema"))?;
    let remote_protocol = match config.get("remote_protocol") {
        Some(value) => {
            let value = value.expr()?;
            quote!(#value)
        }
        None => quote!(::adam::RemoteAgentProtocol::default()),
    };
    let path = option_into(config.get("path"))?;
    let tool = option_verbatim(config.get("tool"))?;
    Ok(default_fn(quote! {
        ::adam::Export::Subagent(::adam::SubagentExport::Remote(::std::sync::Arc::new(
            ::adam::define_remote_agent(::adam::RemoteAgentInput {
                auth: #auth,
                description: ::std::string::String::from(#description),
                forward_principal: #forward_principal,
                headers: #headers,
                output_schema: #output_schema,
                remote_protocol: #remote_protocol,
                path: #path,
                tool: #tool,
                url: ::std::option::Option::Some(::adam::RemoteAgentUrl::from(#url)),
            }),
        )))
    }))
}

pub fn expand_subagent_workspace(input: TokenStream) -> syn::Result<TokenStream> {
    let config = parse_config(input)?;
    config.reject_unknown(
        &[
            "description",
            "forward_principal",
            "name",
            "output_schema",
            "tool",
            "transport",
        ],
        "workspace subagent",
    )?;
    let name = config
        .get("name")
        .ok_or_else(|| syn::Error::new(config.span, "workspace subagent requires `name`"))?
        .expr()?;
    let description = option_into(config.get("description"))?;
    let forward_principal = option_verbatim(config.get("forward_principal"))?;
    let output_schema = option_into(config.get("output_schema"))?;
    let tool = option_verbatim(config.get("tool"))?;
    let transport = match config.get("transport") {
        None => quote!(::std::option::Option::None),
        Some(ConfigValue::Object(object)) => {
            object.reject_unknown(&["auth", "headers", "url"], "workspace transport")?;
            let auth = option_verbatim(object.get("auth"))?;
            let headers = headers_expr(object.get("headers"))?;
            let url = object.require("url", "workspace transport")?.expr()?;
            quote!(::std::option::Option::Some(::adam::WorkspaceAgentTransport {
                auth: #auth,
                headers: #headers,
                url: ::adam::RemoteAgentUrl::from(#url),
            }))
        }
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(#expr))
        }
    };
    Ok(default_fn(quote! {
        ::adam::Export::Subagent(::adam::SubagentExport::Remote(::std::sync::Arc::new(
            ::adam::define_workspace_agent(::adam::WorkspaceAgentDefinition {
                description: #description,
                forward_principal: #forward_principal,
                output_schema: #output_schema,
                name: ::std::string::String::from(#name),
                tool: #tool,
                transport: #transport,
            }),
        )))
    }))
}

pub fn expand_main(input: TokenStream) -> syn::Result<TokenStream> {
    if !input.is_empty() {
        return Err(syn::Error::new(
            Span::call_site(),
            "adam::main!() takes no arguments",
        ));
    }
    Ok(quote! {
        include!(concat!(env!("OUT_DIR"), "/adam_modules.rs"));

        fn main() {
            __adam_main();
        }
    })
}

pub fn expand_extension(input: TokenStream) -> syn::Result<TokenStream> {
    if !input.is_empty() {
        return Err(syn::Error::new(
            Span::call_site(),
            "adam::extension!() takes no arguments",
        ));
    }
    Ok(quote! {
        include!(concat!(env!("OUT_DIR"), "/adam_extension.rs"));
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_workspace_subagent_names_its_peer() {
        let expanded = expand_subagent_workspace(quote!(name: "research"))
            .unwrap()
            .to_string();
        assert!(expanded.contains("define_workspace_agent"));
        assert!(expanded.contains("\"research\""));
        let error = expand_subagent_workspace(quote!(description: "x"))
            .unwrap_err()
            .to_string();
        assert_eq!(error, "workspace subagent requires `name`");
    }

    #[test]
    fn a_remote_subagent_still_rejects_name() {
        let error = expand_subagent_remote(quote!(name: "x", url: "https://example.com"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("have no `name`"), "{error}");
    }

    #[test]
    fn remote_subagent_protocol_is_explicit_and_defaults_native() {
        let native =
            expand_subagent_remote(quote!(url: "https://remote.example", description: "Remote"))
                .unwrap()
                .to_string();
        assert!(
            native.contains("RemoteAgentProtocol :: default"),
            "{native}"
        );
        let current = expand_subagent_remote(quote!(
            url: "https://remote.example", description: "Remote",
            remote_protocol: ::adam::RemoteAgentProtocol::Current
        ))
        .unwrap()
        .to_string();
        assert!(
            current.contains("remote_protocol : :: adam :: RemoteAgentProtocol :: Current"),
            "{current}"
        );
    }

    #[test]
    fn main_runs_the_generated_entry() {
        let expanded = expand_main(quote!()).unwrap().to_string();
        assert!(expanded.contains("__adam_main ()"), "{expanded}");
    }
}
