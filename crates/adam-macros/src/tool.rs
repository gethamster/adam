//! `#[tool]` and `#[workflow_tool]`.

use proc_macro2::{Span, TokenStream};
use quote::{ToTokens, quote};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Expr, FnArg, ItemFn, Lit, Meta, ReturnType, Token, Type};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ToolKind {
    Inline,
    Workflow,
}

#[derive(Default)]
struct ToolOptions {
    approval: Option<Expr>,
    approval_key: Option<Expr>,
    label: Option<Expr>,
    available_in_subagents: Option<Expr>,
    output_schema: Option<bool>,
    to_model_output: Option<Expr>,
    streaming: bool,
    background: bool,
}

struct AttrArgs(Punctuated<Meta, Token![,]>);

impl Parse for AttrArgs {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        Ok(AttrArgs(Punctuated::parse_terminated(input)?))
    }
}

fn parse_options(attr: TokenStream, kind: ToolKind) -> syn::Result<ToolOptions> {
    let args: AttrArgs = syn::parse2(attr)?;
    let mut options = ToolOptions::default();
    for meta in args.0 {
        match meta {
            Meta::Path(path) if path.is_ident("streaming") => options.streaming = true,
            Meta::Path(path) if path.is_ident("background") => {
                if kind != ToolKind::Workflow {
                    return Err(syn::Error::new_spanned(
                        path,
                        "background tools must use #[adam::workflow_tool(background)]; #[adam::tool] tools run in the foreground",
                    ));
                }
                options.background = true;
            }
            Meta::NameValue(pair) => {
                let key = pair
                    .path
                    .get_ident()
                    .map(ToString::to_string)
                    .unwrap_or_default();
                match key.as_str() {
                    "approval" => options.approval = Some(approval_expr(&pair.value)?),
                    "approval_key" => options.approval_key = Some(pair.value),
                    "label" => options.label = Some(pair.value),
                    "available_in_subagents" => options.available_in_subagents = Some(pair.value),
                    "to_model_output" => options.to_model_output = Some(pair.value),
                    "output_schema" => {
                        options.output_schema = Some(match &pair.value {
                            Expr::Lit(lit) => match &lit.lit {
                                Lit::Bool(b) => b.value,
                                _ => {
                                    return Err(syn::Error::new_spanned(
                                        &pair.value,
                                        "output_schema is `true` or `false`",
                                    ));
                                }
                            },
                            _ => {
                                return Err(syn::Error::new_spanned(
                                    &pair.value,
                                    "output_schema is `true` or `false`",
                                ));
                            }
                        })
                    }
                    "execution" => {
                        return Err(syn::Error::new_spanned(
                            pair.path,
                            "background tools must use #[adam::workflow_tool(background)]; #[adam::tool] tools run in the foreground",
                        ));
                    }
                    "name" => {
                        return Err(syn::Error::new_spanned(
                            pair.path,
                            "tools have no `name`; the tool name is derived from the file path",
                        ));
                    }
                    other => {
                        return Err(syn::Error::new_spanned(
                            pair.path,
                            format!(
                                "unknown tool option `{other}`; expected approval, approval_key, label, available_in_subagents, output_schema, to_model_output, streaming or background"
                            ),
                        ));
                    }
                }
            }
            other => {
                return Err(syn::Error::new_spanned(other, "unsupported tool option"));
            }
        }
    }
    Ok(options)
}

fn approval_expr(value: &Expr) -> syn::Result<Expr> {
    if let Expr::Lit(lit) = value
        && let Lit::Str(text) = &lit.lit
    {
        let policy = match text.value().as_str() {
            "always" => quote!(::adam::approval::always()),
            "never" => quote!(::adam::approval::never()),
            "once" => quote!(::adam::approval::once()),
            "auto" => quote!(::adam::approval::auto(::std::default::Default::default())),
            other => {
                return Err(syn::Error::new(
                    text.span(),
                    format!(
                        "unknown approval policy {other:?}; expected \"always\", \"never\", \"once\", \"auto\" or a path to an `Approval`"
                    ),
                ));
            }
        };
        return syn::parse2(policy);
    }
    Ok(value.clone())
}

/// Joins the `///` doc lines of an item into the description.
pub fn doc_description(attrs: &[syn::Attribute]) -> Option<String> {
    let mut lines: Vec<String> = Vec::new();
    for attr in attrs {
        if !attr.path().is_ident("doc") {
            continue;
        }
        if let Meta::NameValue(pair) = &attr.meta
            && let Expr::Lit(lit) = &pair.value
            && let Lit::Str(text) = &lit.lit
        {
            let line = text.value();
            lines.push(line.strip_prefix(' ').unwrap_or(&line).to_string());
        }
    }
    let joined = lines.join("\n").trim().to_string();
    (!joined.is_empty()).then_some(joined)
}

enum CtxStyle {
    None,
    Ref,
    Arc,
}

fn ctx_style(arg: Option<&FnArg>) -> syn::Result<CtxStyle> {
    let Some(arg) = arg else {
        return Ok(CtxStyle::None);
    };
    let FnArg::Typed(pat) = arg else {
        return Err(syn::Error::new_spanned(
            arg,
            "tool functions take no `self`",
        ));
    };
    Ok(match &*pat.ty {
        Type::Reference(_) => CtxStyle::Ref,
        _ => CtxStyle::Arc,
    })
}

fn input_type(arg: Option<&FnArg>) -> syn::Result<Option<Type>> {
    match arg {
        None => Ok(None),
        Some(FnArg::Typed(pat)) => Ok(Some((*pat.ty).clone())),
        Some(other) => Err(syn::Error::new_spanned(
            other,
            "tool functions take no `self`",
        )),
    }
}

fn returns_result(output: &ReturnType) -> bool {
    match output {
        ReturnType::Type(_, ty) => match &**ty {
            Type::Path(path) => path
                .path
                .segments
                .last()
                .is_some_and(|segment| segment.ident == "Result"),
            _ => false,
        },
        ReturnType::Default => false,
    }
}

fn result_ok_type(output: &ReturnType) -> Option<Type> {
    match output {
        ReturnType::Type(_, ty) => match &**ty {
            Type::Path(path) => {
                let segment = path.path.segments.last()?;
                if segment.ident != "Result" {
                    return Some((**ty).clone());
                }
                match &segment.arguments {
                    syn::PathArguments::AngleBracketed(args) => {
                        args.args.iter().find_map(|arg| match arg {
                            syn::GenericArgument::Type(ty) => Some(ty.clone()),
                            _ => None,
                        })
                    }
                    _ => None,
                }
            }
            other => Some(other.clone()),
        },
        ReturnType::Default => None,
    }
}

pub fn expand_tool(
    attr: TokenStream,
    item: TokenStream,
    kind: ToolKind,
) -> syn::Result<TokenStream> {
    let options = parse_options(attr, kind)?;
    let function: ItemFn = syn::parse2(item)?;
    if function.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            function.sig.fn_token,
            "tool functions must be `async fn`",
        ));
    }
    let description = doc_description(&function.attrs).ok_or_else(|| {
        syn::Error::new_spanned(
            &function.sig.ident,
            "tools need a description: add a `///` doc comment above the function",
        )
    })?;
    let fn_name = &function.sig.ident;
    let mut args = function.sig.inputs.iter();
    let input_ty = input_type(args.next())?;
    let ctx = ctx_style(args.next())?;
    if args.next().is_some() {
        return Err(syn::Error::new_spanned(
            &function.sig.inputs,
            "tool functions take at most an input and a context argument",
        ));
    }
    let is_result = returns_result(&function.sig.output);
    let ok_type = result_ok_type(&function.sig.output);
    let ctx_ty = match kind {
        ToolKind::Inline => quote!(dyn ::adam::ToolContext),
        ToolKind::Workflow => quote!(dyn ::adam::WorkflowToolContext),
    };
    let ctx_arg = match ctx {
        CtxStyle::None => quote!(),
        CtxStyle::Ref => quote!(, &*__ctx),
        CtxStyle::Arc => quote!(, __ctx),
    };
    let parse_input = match &input_ty {
        Some(ty) => quote!(let __input: #ty = ::adam::__private::parse_tool_input(__input)?;),
        None => quote!(let _ = __input;),
    };
    let input_arg = if input_ty.is_some() {
        quote!(__input)
    } else {
        quote!()
    };
    let call = if input_ty.is_some() {
        quote!(#fn_name(#input_arg #ctx_arg))
    } else {
        let ctx_only = match ctx {
            CtxStyle::None => quote!(),
            CtxStyle::Ref => quote!(&*__ctx),
            CtxStyle::Arc => quote!(__ctx),
        };
        quote!(#fn_name(#ctx_only))
    };
    let unwrap = if is_result {
        quote!(let __output = #call.await.map_err(::adam::__private::tool_error)?;)
    } else {
        quote!(let __output = #call.await;)
    };
    let outcome = if options.streaming {
        quote!(::adam::__private::stream_outcome(__output))
    } else {
        quote!(::adam::__private::value_outcome(__output))
    };
    let execute_body = quote! {
        ::std::sync::Arc::new(|__input: ::adam::JsonValue, __ctx: ::std::sync::Arc<#ctx_ty>| {
            ::std::boxed::Box::pin(async move {
                #parse_input
                #unwrap
                #outcome
            }) as ::adam::BoxFuture<'static, ::std::result::Result<::adam::ToolOutcome, ::adam::ToolError>>
        })
    };
    let input_schema = match &input_ty {
        Some(ty) => quote!(::adam::__private::input_schema::<#ty>()),
        None => quote!(::adam::__private::empty_object_schema()),
    };
    let output_schema = match (options.output_schema, options.streaming, &ok_type) {
        (Some(false), _, _) | (_, true, _) | (_, _, None) => quote!(::std::option::Option::None),
        (_, false, Some(ty)) => {
            quote!(::std::option::Option::Some(::adam::__private::output_schema::<#ty>()))
        }
    };
    let approval = match &options.approval {
        Some(expr) => quote!(::std::option::Option::Some(::adam::Approval::from(#expr))),
        None => quote!(::std::option::Option::None),
    };
    let approval_key = match &options.approval_key {
        Some(expr) => quote!(::std::option::Option::Some(::std::sync::Arc::new(#expr))),
        None => quote!(::std::option::Option::None),
    };
    let label = match &options.label {
        Some(Expr::Lit(lit)) => match &lit.lit {
            Lit::Str(template) => {
                quote!(::std::option::Option::Some(::adam::__private::template_label(#template)))
            }
            _ => {
                return Err(syn::Error::new_spanned(
                    lit,
                    "label is a template string or a path",
                ));
            }
        },
        Some(expr) => quote!(::std::option::Option::Some(::adam::ToolLabel {
            start: ::std::option::Option::Some(::std::sync::Arc::new(#expr)),
            ..::std::default::Default::default()
        })),
        None => quote!(::std::option::Option::None),
    };
    let available = match &options.available_in_subagents {
        Some(expr) => quote!(::std::option::Option::Some(#expr)),
        None => quote!(::std::option::Option::None),
    };
    let to_model_output = match &options.to_model_output {
        Some(expr) => {
            quote!(::std::option::Option::Some(::adam::__private::to_model_output(#expr)))
        }
        None => quote!(::std::option::Option::None),
    };
    let execution = match kind {
        ToolKind::Inline => quote!(::adam::ToolExecution::Inline(__execute)),
        ToolKind::Workflow => {
            let variant = if options.background {
                quote!(Background)
            } else {
                quote!(Workflow)
            };
            quote!(::adam::ToolExecution::#variant {
                workflow_id: ::adam::__private::workflow_id(env!("CARGO_PKG_NAME"), module_path!()),
                execute: __execute,
            })
        }
    };
    let execute_ty = match kind {
        ToolKind::Inline => quote!(::adam::ToolExecuteFn),
        ToolKind::Workflow => quote!(::adam::WorkflowToolExecuteFn),
    };
    let fn_tokens = function.to_token_stream();
    let description_lit = syn::LitStr::new(&description, Span::call_site());
    Ok(quote! {
        #fn_tokens

        pub fn __adam_default() -> ::adam::Export {
            let __execute: #execute_ty = #execute_body;
            let mut __definition = ::adam::ToolDefinition::new(
                #description_lit,
                #input_schema,
                ::adam::__private::noop_execute(),
            );
            __definition.execution = #execution;
            __definition.output_schema = #output_schema;
            __definition.approval = #approval;
            __definition.approval_key = #approval_key;
            __definition.label = #label;
            __definition.available_in_subagents = #available;
            __definition.to_model_output = #to_model_output;
            ::adam::Export::Tool(::std::sync::Arc::new(__definition))
        }
    })
}
