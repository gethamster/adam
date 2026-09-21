//! The `trunk`-built static bundle (`index.html`, the wasm-bindgen glue JS, the `.wasm` binary,
//! and any hashed stylesheet trunk emits), embedded into whatever native binary depends on this
//! crate — `adam-host`, over `adam_host::static_bundle::serve_static_bundle::<adam_web::assets::Assets>(mount_path)`.
//!
//! This works on every target (embedding happens at *compile time* of whichever crate derives
//! [`rust_embed::RustEmbed`], reading `dist/` off disk — it needs no browser and no wasm32
//! target), which is why it lives in the crate's always-compiled half alongside
//! [`crate::agent_bridge`] rather than behind `#[cfg(target_arch = "wasm32")]`.
//!
//! `dist/` starts out holding only a `.gitkeep` placeholder so a native build (this crate's own
//! tests, or `adam-host` embedding it) never depends on `trunk` having run first; running `trunk
//! build` (see the crate's `Trunk.toml`) populates it with the real bundle. The `debug-embed`
//! feature is enabled so a debug build re-reads `dist/` from disk on every `Assets::get` call
//! instead of baking in whatever was there at the last `cargo build` — handy for `adam dev`
//! iterating on the UI without a full host rebuild; release builds always embed the bytes.

use rust_embed::RustEmbed;

#[derive(RustEmbed)]
#[folder = "dist/"]
pub struct Assets;
