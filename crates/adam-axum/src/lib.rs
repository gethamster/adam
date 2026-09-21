//! `adam-axum`: embed an adam agent inside an existing axum/tower application.
//!
//! eve ships four "framework adapter" packages that let a Next.js, Nuxt, SvelteKit, or Vercel
//! host app reach an eve agent: `packages/eve/src/public/{next,nuxt,sveltekit,vercel}/*`. Reading
//! them (`next/server.ts`, `nuxt/{module,routing,dev-server}.ts`, `sveltekit/{index,routing,
//! dev-server}.ts`, `vercel/index.ts`) shows they do not forward HTTP requests in-process at all:
//! because an eve agent is a *separate* Node process (eve's own Nitro server), each adapter's real
//! job is spawning or discovering that process and configuring the host framework's own dev-server
//! proxy (Vite's `server.proxy`, Nitro's `routeRules` proxy rule) or, on Vercel, a sibling Build
//! Output service + edge route, to point `/eve/v1/**` at it. None of that has an adam counterpart:
//! decision 3 in the plan makes adam a single binary, so an agent embedded in a host app is the
//! *same process* as the host, not a subprocess to proxy to. Decision 12 spells out the
//! replacement directly: "framework adapters... become `adam-axum` (mount the router as a tower
//! service)". This crate is that mount point: it takes the already-resolved [`adam_host::HostConfig`]
//! and hands back an [`axum::Router`] (or a boxed [`tower::Service`]) the embedding app nests into
//! its own router at whatever path it chooses, preserving eve's `/eve/v1/*` route shapes and the
//! leased NDJSON streaming semantics [`adam_host::build_router`] already implements — this crate
//! adds no request handling of its own, only composition.
//!
//! | eve source | adam module |
//! |---|---|
//! | `public/next/index.ts`, `public/next/server.ts` (spawn/discover + Next.js rewrites) | [`router()`] (no subprocess: same binary) |
//! | `public/nuxt/module.ts`, `public/nuxt/routing.ts`, `public/nuxt/dev-server.ts` (Vite dev proxy) | [`nest_at`] |
//! | `public/sveltekit/index.ts`, `public/sveltekit/routing.ts`, `public/sveltekit/dev-server.ts` | [`nest_at`] |
//! | `public/vercel/index.ts` (sibling Vercel service + edge route composition) | out of scope: adam has no Vercel deploy target (plan: "self-hosted... No Vercel dependency") |
//! | (no eve counterpart: JS has no generic `tower::Service`) | [`service::AdamService`], [`service::into_tower_service`] |

pub mod nest;
pub mod router;
pub mod service;

pub use nest::nest_at;
pub use router::{BoxError, build, router};
pub use service::{AdamService, BoxedAdamService, into_tower_service};
