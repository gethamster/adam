//! Smoke-test fixture: renders an image of colored vertical stripes chosen at random.
//!
//! eve's version uses Node's `zlib.deflateSync`/`zlib.crc32`. adam has no PNG/zlib crate wired
//! into the workspace, so this hand-rolls a minimal, fully valid PNG encoder: CRC-32 and
//! Adler-32 (both simple, well-known algorithms) and a zlib stream made of uncompressed
//! ("stored") deflate blocks, which the PNG spec permits — a real PNG decoder reads it exactly
//! like a compressed one, just larger. `toModelOutput` sends only the rendered pixels to the
//! model; `colors` (the eval's answer key) reaches `action.result` but never the model.

use adam::prelude::*;
use adam::{ToolModelOutput, ToolModelOutputPart};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;

const WIDTH: u32 = 240;
const HEIGHT: u32 = 120;
const STRIPE_COUNT: usize = 3;

const PALETTE: [(&str, [u8; 3]); 6] = [
    ("black", [0, 0, 0]),
    ("blue", [0, 0, 255]),
    ("green", [0, 160, 0]),
    ("orange", [255, 140, 0]),
    ("red", [255, 0, 0]),
    ("yellow", [255, 220, 0]),
];

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    pub colors: Vec<String>,
    pub image_base64: String,
}

/// Smoke-test fixture: renders an image of colored vertical stripes chosen at random. Only call
/// when the user explicitly asks to use `render-stripes`. The colors appear ONLY in the
/// returned image — inspect it visually; do not guess.
#[adam::tool(to_model_output = project_stripes)]
pub async fn render_stripes(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let colors = pick_stripe_colors();
    let rgb: Vec<[u8; 3]> = colors
        .iter()
        .map(|name| PALETTE.iter().find(|(n, _)| n == name).unwrap().1)
        .collect();
    let png = render_stripes_png(&rgb);
    Ok(Output {
        colors,
        image_base64: BASE64.encode(png),
    })
}

fn project_stripes(output: Output) -> ToolModelOutput {
    ToolModelOutput::content(vec![
        ToolModelOutputPart::text("Rendered stripes:"),
        ToolModelOutputPart::file(output.image_base64, "image/png", Some("stripes.png".to_string())),
    ])
}

fn pick_stripe_colors() -> Vec<String> {
    let mut names: Vec<&str> = PALETTE.iter().map(|(n, _)| *n).collect();
    let mut state = xorshift_seed();
    // Fisher-Yates shuffle driven by a tiny xorshift PRNG (no `rand` dependency in the
    // workspace); this only needs to look "chosen at random" for the smoke test, not be
    // cryptographically sound.
    for i in (1..names.len()).rev() {
        let j = (next_xorshift(&mut state) as usize) % (i + 1);
        names.swap(i, j);
    }
    names
        .into_iter()
        .take(STRIPE_COUNT)
        .map(String::from)
        .collect()
}

fn xorshift_seed() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    nanos ^ 0x9E3779B97F4A7C15
}

fn next_xorshift(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in bytes {
        crc ^= byte as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    crc ^ 0xFFFF_FFFF
}

fn adler32(bytes: &[u8]) -> u32 {
    const MOD_ADLER: u32 = 65521;
    let mut a: u32 = 1;
    let mut b: u32 = 0;
    for &byte in bytes {
        a = (a + byte as u32) % MOD_ADLER;
        b = (b + a) % MOD_ADLER;
    }
    (b << 16) | a
}

/// A zlib stream (RFC 1950) wrapping uncompressed ("stored", RFC 1951 §3.2.4) deflate blocks.
fn zlib_stored(data: &[u8]) -> Vec<u8> {
    let mut out = vec![0x78, 0x01];
    const MAX_BLOCK: usize = 65_535;
    let mut offset = 0;
    loop {
        let end = (offset + MAX_BLOCK).min(data.len());
        let is_last = end == data.len();
        out.push(if is_last { 0x01 } else { 0x00 });
        let len = (end - offset) as u16;
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&(!len).to_le_bytes());
        out.extend_from_slice(&data[offset..end]);
        offset = end;
        if is_last {
            break;
        }
    }
    out.extend_from_slice(&adler32(data).to_be_bytes());
    out
}

fn png_chunk(kind: &[u8; 4], data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + 4 + data.len() + 4);
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    out.extend_from_slice(kind);
    out.extend_from_slice(data);
    let mut crc_input = Vec::with_capacity(4 + data.len());
    crc_input.extend_from_slice(kind);
    crc_input.extend_from_slice(data);
    out.extend_from_slice(&crc32(&crc_input).to_be_bytes());
    out
}

fn render_stripes_png(stripes: &[[u8; 3]]) -> Vec<u8> {
    let mut ihdr = Vec::with_capacity(13);
    ihdr.extend_from_slice(&WIDTH.to_be_bytes());
    ihdr.extend_from_slice(&HEIGHT.to_be_bytes());
    ihdr.extend_from_slice(&[8, 2, 0, 0, 0]); // bit depth 8, truecolor, defaults

    let stripe_width = (WIDTH as usize) / stripes.len();
    let mut row = vec![0u8; 1 + WIDTH as usize * 3]; // leading scanline filter byte 0
    for x in 0..WIDTH as usize {
        let stripe = (x / stripe_width).min(stripes.len() - 1);
        let color = stripes[stripe];
        row[1 + x * 3..1 + x * 3 + 3].copy_from_slice(&color);
    }
    let mut raw = Vec::with_capacity(row.len() * HEIGHT as usize);
    for _ in 0..HEIGHT {
        raw.extend_from_slice(&row);
    }
    let idat = zlib_stored(&raw);

    let mut png = Vec::new();
    png.extend_from_slice(&[0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
    png.extend_from_slice(&png_chunk(b"IHDR", &ihdr));
    png.extend_from_slice(&png_chunk(b"IDAT", &idat));
    png.extend_from_slice(&png_chunk(b"IEND", &[]));
    png
}
