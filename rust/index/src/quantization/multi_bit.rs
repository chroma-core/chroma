//! 4-bit RaBitQ quantization.
//!
//! Uses a ray-walk algorithm to find the optimal grid point in
//! {±0.5, ±1.5, ±2.5, ±3.5, ±4.5, ±5.5, ±6.5, ±7.5}^dim that maximises
//! cosine similarity with the data residual.

use std::mem::size_of;

use bitpacking::{BitPacker, BitPacker8x};
use chroma_distance::DistanceFunction;
use simsimd::SpatialSimilarity;

use bytemuck::{Pod, Zeroable};

use super::Code;
use super::{rabitq_distance_code, rabitq_distance_query};

/// Byte header for 4-bit quantized codes. 12 bytes.
#[repr(C)]
#[derive(Copy, Clone, Pod, Zeroable)]
pub(super) struct CodeHeader4Bit {
    pub correction: f32,
    pub norm: f32,
    pub radial: f32,
}

// ── Code<4, T> ────────────────────────────────────────────────────────────────

impl<T> Code<4, T> {
    const BITS: u8 = 4;
    const CEIL: u8 = 8; // 1 << (BITS - 1)
    const GRID_OFFSET: f32 = 0.5;

    /// Wraps existing bytes as a 4-bit code.
    pub fn new(bytes: T) -> Self {
        Self(bytes)
    }

    /// Packed byte length for a given dimension.
    pub fn packed_len(dim: usize) -> usize {
        padded_dim_4bit(dim) * 4 / 8
    }

    /// Total byte size of the code buffer for a given dimension.
    pub fn size(dim: usize) -> usize {
        size_of::<CodeHeader4Bit>() + Self::packed_len(dim)
    }

    /// Unpacks 4-bit packed codes to grid values in
    /// {-7.5, ..., -0.5, +0.5, ..., +7.5}^dim.
    #[cfg(test)]
    fn unpack_grid_from(packed: &[u8], dim: usize) -> Vec<f32> {
        let bitpacker = BitPacker8x::new();
        let mut codes = vec![0u32; padded_dim_4bit(dim)];
        for (i, chunk) in codes.chunks_mut(BitPacker8x::BLOCK_LEN).enumerate() {
            let offset = i * BitPacker8x::compressed_block_size(Self::BITS);
            bitpacker.decompress(&packed[offset..], chunk, Self::BITS);
        }
        let offset = f32::from(Self::CEIL) - Self::GRID_OFFSET;
        codes[..dim].iter().map(|&c| c as f32 - offset).collect()
    }
}

impl<T: AsRef<[u8]>> Code<4, T> {
    fn header(&self) -> CodeHeader4Bit {
        bytemuck::pod_read_unaligned(&self.0.as_ref()[..size_of::<CodeHeader4Bit>()])
    }

    /// Packed quantization codes (excluding the header).
    fn packed(&self) -> &[u8] {
        &self.0.as_ref()[size_of::<CodeHeader4Bit>()..]
    }

    /// Estimates distance from data vector `d` to query `q`.
    ///
    /// Computes `⟨g, r_q⟩` directly from the `BitPacker8x` 4-bit packed
    /// nibbles without allocating or decompressing intermediate buffers.
    pub fn distance_query(
        &self,
        distance_fn: &DistanceFunction,
        r_q: &[f32],
        c_norm: f32,
        c_dot_q: f32,
        q_norm: f32,
    ) -> f32 {
        let g_dot_r_q = dot_query_4bit(self.packed(), r_q);
        let h = self.header();
        rabitq_distance_query(
            g_dot_r_q,
            h.correction,
            h.norm,
            h.radial,
            c_norm,
            c_dot_q,
            q_norm,
            distance_fn,
        )
    }

    /// Estimates distance between two 4-bit quantized codes.
    ///
    /// Computes `⟨g_a, g_b⟩` directly from the packed 4-bit nibbles via the
    /// exact integer identity:
    /// `4 · ⟨g_a, g_b⟩ = 4 · Σ(a_i · b_i) − 30 · (Σ a_i + Σ b_i) + 225 · dim`.
    pub fn distance_code(
        &self,
        other: &Code<4, impl AsRef<[u8]>>,
        distance_fn: &DistanceFunction,
        c_norm: f32,
        dim: usize,
    ) -> f32 {
        let g_a_dot_g_b = dot_code_4bit(self.packed(), other.packed(), dim);
        let ha = self.header();
        let hb = other.header();
        rabitq_distance_code(
            g_a_dot_g_b,
            ha.correction,
            ha.norm,
            ha.radial,
            hb.correction,
            hb.norm,
            hb.radial,
            c_norm,
            distance_fn,
        )
    }
}

impl Code<4, Vec<u8>> {
    /// Quantizes a data vector relative to its cluster centroid (4-bit ray-walk).
    pub fn quantize(embedding: &[f32], centroid: &[f32]) -> Self {
        let dim = embedding.len().min(centroid.len());
        let mut r = Vec::with_capacity(dim);
        let mut max_abs = f32::EPSILON;
        let mut sum_abs = 0.0f32;
        for (&e, &c) in embedding.iter().zip(centroid) {
            let diff = e - c;
            r.push(diff);
            let abs = diff.abs();
            if abs > max_abs {
                max_abs = abs;
            }
            sum_abs += abs;
        }

        let norm = (f32::dot(&r, &r).unwrap_or(0.0) as f32).sqrt();
        let radial = f32::dot(&r, centroid).unwrap_or(0.0) as f32;

        // Early return for near-zero residual
        if dim == 0 || norm < f32::EPSILON {
            let mut bytes = vec![0u8; Self::size(dim)];
            bytes[..size_of::<CodeHeader4Bit>()].copy_from_slice(bytemuck::bytes_of(
                &CodeHeader4Bit {
                    correction: 1.0,
                    norm,
                    radial,
                },
            ));
            return Self(bytes);
        }

        // Multi-bit ray-walk: find optimal grid point maximizing cosine similarity.
        // max_t is when the largest magnitude component reaches max code.
        let max_t = (f32::from(Self::CEIL) - 1.0 + f32::EPSILON) / max_abs;

        // Collect critical t values and sort by (t, dimension).
        // Pack (t.to_bits(), i) into u64: every emitted t = g / |r[i]| is
        // positive and non-NaN (sign bit 0), so unsigned u64 order matches
        // stable f32::total_cmp order with half the memory and no merge-sort
        // scratch allocation.
        assert!(
            dim <= u32::MAX as usize,
            "4-bit RaBitQ dimension {} exceeds u32::MAX",
            dim
        );
        let mut total_crit = 0usize;
        for &val in &r {
            total_crit += (max_t * val.abs()) as u8 as usize;
        }
        let mut critical_ts = Vec::with_capacity(total_crit);
        for (i, &val) in r.iter().enumerate() {
            let abs = val.abs();
            let count = (max_t * abs) as u8;
            let idx = i as u64;
            for g in 1..=count {
                let t_bits = (f32::from(g) / abs).to_bits() as u64;
                critical_ts.push((t_bits << 32) | idx);
            }
        }
        if critical_ts.len() <= 128 || critical_ts.len() > u32::MAX as usize {
            critical_ts.sort_unstable();
        } else {
            radix_sort_by_high_u32(&mut critical_ts);
        }

        // Initialize grid point at t=0: all codes=0, grid values=sign(r[i])*0.5
        let mut code = vec![0u8; dim];
        let mut g_l2 = dim as f32 * Self::GRID_OFFSET * Self::GRID_OFFSET;
        let mut g_dot_r = sum_abs * Self::GRID_OFFSET;

        // Walk along ray, maximizing g_dot_r / sqrt(g_l2) / norm via
        // overflow-free f64 cross-multiplication:
        //   g_dot_r^2 * best_g_l2 > best_g_dot_r^2 * g_l2
        // avoiding per-step sqrt and two f32 divisions.
        let mut best_g_dot_r_sq = -1.0f64;
        let mut best_g_l2 = 1.0f64;
        let mut best_t_bits = 0u32;

        for key in critical_ts {
            let i = (key & 0xFFFF_FFFF) as usize;
            let next_c = code[i] + 1;
            code[i] = next_c;
            g_l2 += 2.0 * f32::from(next_c);
            g_dot_r += r[i].abs();

            let gd = f64::from(g_dot_r);
            let gl = f64::from(g_l2);
            let g_dot_r_sq = gd * gd;
            if g_dot_r_sq * best_g_l2 > best_g_dot_r_sq * gl {
                best_g_dot_r_sq = g_dot_r_sq;
                best_g_l2 = gl;
                best_t_bits = (key >> 32) as u32;
            }
        }
        let best_t = f32::from_bits(best_t_bits);

        // Reconstruct codes from best_t, compute correction = ⟨g, r⟩ / ‖r‖
        // inline, and pack each 256-element block directly into the final buffer.
        // At best_t, we crossed integer g = best_t * |r[i]| and entered cell g + 0.5.
        // For positive r[i]: grid = g + 0.5, stored code = g + CEIL
        // For negative r[i]: grid = -(g + 0.5), stored code = CEIL - 1 - g
        let header_len = size_of::<CodeHeader4Bit>();
        let mut bytes = vec![0u8; Self::size(dim)];
        let bitpacker = BitPacker8x::new();
        let compressed_block_bytes = BitPacker8x::compressed_block_size(Self::BITS);
        let offset = f32::from(Self::CEIL) - Self::GRID_OFFSET;
        let mut block = [0u32; BitPacker8x::BLOCK_LEN];
        let mut g_dot_r_total = 0.0f64;

        for (block_idx, r_chunk) in r.chunks(BitPacker8x::BLOCK_LEN).enumerate() {
            for (dst, &val) in block.iter_mut().zip(r_chunk) {
                let g = (best_t * val.abs()) as u32;
                let c = if val >= 0.0 {
                    g + u32::from(Self::CEIL)
                } else {
                    u32::from(Self::CEIL) - 1 - g
                };
                *dst = c;
                g_dot_r_total += f64::from(c as f32 - offset) * f64::from(val);
            }
            if r_chunk.len() < BitPacker8x::BLOCK_LEN {
                block[r_chunk.len()..].fill(0);
            }
            let off = header_len + block_idx * compressed_block_bytes;
            bitpacker.compress(&block, &mut bytes[off..], Self::BITS);
        }

        let correction = (g_dot_r_total as f32) / norm;
        bytes[..header_len].copy_from_slice(bytemuck::bytes_of(&CodeHeader4Bit {
            correction,
            norm,
            radial,
        }));
        Self(bytes)
    }
}

/// Stable 4-pass 8-bit LSB radix sort on the upper 32 bits (`key >> 32`) of
/// packed `(t_bits << 32) | idx` entries.
///
/// Because `t = g / |r[i]|` spans at most a factor of 7 (`CEIL - 1`), upper
/// exponent bytes are frequently constant; any pass where all keys fall in a
/// single bucket is skipped in O(1). Stability preserves insertion order (`idx`)
/// on equal `t_bits`, matching stable `sort_by(|a, b| a.0.total_cmp(&b.0))`.
fn radix_sort_by_high_u32(keys: &mut Vec<u64>) {
    let n = keys.len();
    if n <= 1 {
        return;
    }
    debug_assert!(n <= u32::MAX as usize);
    let n_u32 = n as u32;

    let mut counts = [[0u32; 256]; 4];
    for &k in keys.iter() {
        let hi = (k >> 32) as u32;
        counts[0][(hi & 0xFF) as usize] += 1;
        counts[1][((hi >> 8) & 0xFF) as usize] += 1;
        counts[2][((hi >> 16) & 0xFF) as usize] += 1;
        counts[3][(hi >> 24) as usize] += 1;
    }

    let first_hi = (keys[0] >> 32) as u32;
    let mut scratch = vec![0u64; n];
    let mut src_is_keys = true;

    for (pass, bucket_counts) in counts.iter().enumerate() {
        let shift = 32 + pass * 8;
        let first_byte = ((first_hi >> (pass * 8)) & 0xFF) as usize;
        if bucket_counts[first_byte] == n_u32 {
            continue;
        }

        let mut offsets = [0u32; 256];
        let mut acc = 0u32;
        for (dst, &c) in offsets.iter_mut().zip(bucket_counts.iter()) {
            *dst = acc;
            acc += c;
        }

        let (src, dst): (&[u64], &mut [u64]) = if src_is_keys {
            (keys.as_slice(), scratch.as_mut_slice())
        } else {
            (scratch.as_slice(), keys.as_mut_slice())
        };
        for &k in src {
            let b = ((k >> shift) & 0xFF) as usize;
            let pos = offsets[b] as usize;
            dst[pos] = k;
            offsets[b] += 1;
        }
        src_is_keys = !src_is_keys;
    }

    if !src_is_keys {
        *keys = scratch;
    }
}

// ── Direct packed 4-bit inner product kernels ─────────────────────────────────
//
// `BitPacker8x` at 4 bits packs each 256-element block (128 bytes) as four
// consecutive 32-byte groups (64 elements per group). Within group `g`, the
// 32 bytes hold 8 little-endian `u32` lane words (`lane ∈ 0..8`), and nibble
// `k ∈ 0..8` of word `lane` stores coordinate `64 * g + 8 * k + lane`.
//
// Consequently:
// - Every full 64-element group occupies a contiguous 32-byte slice whose
//   64 nibbles are a fixed bijection of coordinates `64*g .. 64*g + 64`.
//   Because both operands of `distance_code` share the same bijection, we can
//   accumulate `Σ a_i·b_i` and `Σ (a_i + b_i)` directly on packed bytes
//   without decompressing.
// - For `distance_query`, loading the 8 `u32` words of group `g` gives each
//   nibble tier `k ∈ 0..8` already in lane order matching `r_q[64*g + 8*k .. +8]`.

/// Loads the 8 little-endian `u32` lane words of a single 32-byte `BitPacker8x`
/// group (`group_bytes.len() >= 32`).
#[inline(always)]
fn load_bp8x_group_words(group_bytes: &[u8]) -> [u32; 8] {
    let mut w = [0u32; 8];
    for (lane, word) in w.iter_mut().enumerate() {
        let off = lane * 4;
        *word = u32::from_le_bytes([
            group_bytes[off],
            group_bytes[off + 1],
            group_bytes[off + 2],
            group_bytes[off + 3],
        ]);
    }
    w
}

/// Accumulates `Σ a_j·b_j` and `Σ (a_j + b_j)` over the `rem = dim % 64`
/// tail elements inside the single 32-byte group `full_groups`.
#[inline]
fn dot_code_4bit_tail(
    packed_a: &[u8],
    packed_b: &[u8],
    full_groups: usize,
    rem: usize,
) -> (u64, u64) {
    if rem == 0 {
        return (0, 0);
    }
    let base = full_groups * 32;
    let wa = load_bp8x_group_words(&packed_a[base..base + 32]);
    let wb = load_bp8x_group_words(&packed_b[base..base + 32]);

    let mut dot_ab: u32 = 0;
    let mut sum_ab: u32 = 0;
    let full_tiers = rem / 8;
    for k in 0..full_tiers {
        let shift = (k * 4) as u32;
        for lane in 0..8 {
            let a = (wa[lane] >> shift) & 0x0F;
            let b = (wb[lane] >> shift) & 0x0F;
            dot_ab += a * b;
            sum_ab += a + b;
        }
    }
    let last_lanes = rem % 8;
    if last_lanes > 0 {
        let shift = (full_tiers * 4) as u32;
        for lane in 0..last_lanes {
            let a = (wa[lane] >> shift) & 0x0F;
            let b = (wb[lane] >> shift) & 0x0F;
            dot_ab += a * b;
            sum_ab += a + b;
        }
    }
    (u64::from(dot_ab), u64::from(sum_ab))
}

/// Accumulates `Σ (c_j − 7.5)·r_q[j]` over the `rem = dim % 64` tail elements
/// inside the single 32-byte group `full_groups`.
#[inline]
fn dot_query_4bit_tail(packed: &[u8], r_q_tail: &[f32], full_groups: usize) -> f32 {
    let rem = r_q_tail.len();
    if rem == 0 {
        return 0.0;
    }
    let base = full_groups * 32;
    let w = load_bp8x_group_words(&packed[base..base + 32]);

    let mut acc = [0.0f32; 8];
    let full_tiers = rem / 8;
    for (k, rq_chunk) in r_q_tail[..full_tiers * 8]
        .as_chunks::<8>()
        .0
        .iter()
        .enumerate()
    {
        let shift = (k * 4) as u32;
        for lane in 0..8 {
            let g = ((w[lane] >> shift) & 0x0F) as f32 - 7.5;
            acc[lane] += g * rq_chunk[lane];
        }
    }
    let last_lanes = rem % 8;
    if last_lanes > 0 {
        let shift = (full_tiers * 4) as u32;
        let rq_rem = &r_q_tail[full_tiers * 8..];
        for lane in 0..last_lanes {
            let g = ((w[lane] >> shift) & 0x0F) as f32 - 7.5;
            acc[lane] += g * rq_rem[lane];
        }
    }
    ((acc[0] + acc[1]) + (acc[2] + acc[3])) + ((acc[4] + acc[5]) + (acc[6] + acc[7]))
}

/// Computes `⟨g_a, g_b⟩` directly from packed 4-bit `BitPacker8x` codes.
#[inline]
fn dot_code_4bit(packed_a: &[u8], packed_b: &[u8], dim: usize) -> f32 {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 detected at runtime; `dot_code_4bit_avx2` asserts
            // slice lengths before any raw pointer load.
            return unsafe { dot_code_4bit_avx2(packed_a, packed_b, dim) };
        }
    }

    dot_code_4bit_portable(packed_a, packed_b, dim)
}

fn dot_code_4bit_portable(packed_a: &[u8], packed_b: &[u8], dim: usize) -> f32 {
    let full_groups = dim / 64;
    let full_bytes = full_groups * 32;
    let mut dot_ab: u64 = 0;
    let mut sum_ab: u64 = 0;

    for (ca, cb) in packed_a[..full_bytes]
        .as_chunks::<32>()
        .0
        .iter()
        .zip(packed_b[..full_bytes].as_chunks::<32>().0.iter())
    {
        let mut g_dot: u32 = 0;
        let mut g_sum: u32 = 0;
        for (&a, &b) in ca.iter().zip(cb.iter()) {
            let lo_a = u32::from(a & 0x0F);
            let hi_a = u32::from(a >> 4);
            let lo_b = u32::from(b & 0x0F);
            let hi_b = u32::from(b >> 4);
            g_dot += lo_a * lo_b + hi_a * hi_b;
            g_sum += lo_a + hi_a + lo_b + hi_b;
        }
        dot_ab += u64::from(g_dot);
        sum_ab += u64::from(g_sum);
    }

    let (tail_dot, tail_sum) = dot_code_4bit_tail(packed_a, packed_b, full_groups, dim % 64);
    dot_ab += tail_dot;
    sum_ab += tail_sum;

    let dot_4x = 4 * (dot_ab as i64) - 30 * (sum_ab as i64) + 225 * (dim as i64);
    (dot_4x as f64 * 0.25) as f32
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn dot_code_4bit_avx2(packed_a: &[u8], packed_b: &[u8], dim: usize) -> f32 {
    use std::arch::x86_64::*;

    let full_groups = dim / 64;
    assert!(packed_a.len() >= full_groups * 32 && packed_b.len() >= full_groups * 32);

    let mask = _mm256_set1_epi8(0x0F);
    let ones16 = _mm256_set1_epi16(1);
    let zero = _mm256_setzero_si256();

    let mut total_dot_ab: u64 = 0;
    let mut total_sum_ab: u64 = 0;

    // Batch at most 65_536 groups (~4M dims) so the i32 lane accumulators
    // (at most +1800 per group) cannot overflow.
    let mut g = 0usize;
    while g < full_groups {
        let batch_end = (g + 65_536).min(full_groups);
        let mut acc_dot = _mm256_setzero_si256();
        let mut acc_sum = _mm256_setzero_si256();

        while g < batch_end {
            let off = g * 32;
            // SAFETY: `g < full_groups` and `packed_{a,b}.len() >= full_groups * 32`.
            let va = _mm256_loadu_si256(packed_a.as_ptr().add(off).cast::<__m256i>());
            let vb = _mm256_loadu_si256(packed_b.as_ptr().add(off).cast::<__m256i>());

            let lo_a = _mm256_and_si256(va, mask);
            let hi_a = _mm256_and_si256(_mm256_srli_epi16::<4>(va), mask);
            let lo_b = _mm256_and_si256(vb, mask);
            let hi_b = _mm256_and_si256(_mm256_srli_epi16::<4>(vb), mask);

            // Nibbles are in 0..=15 (nonnegative in both u8 and i8):
            // maddubs produces i16 lane sums <= 450, lo + hi <= 900,
            // madd_epi16 with 1 widens to i32 lane sums <= 1800 per group.
            let p_lo = _mm256_maddubs_epi16(lo_a, lo_b);
            let p_hi = _mm256_maddubs_epi16(hi_a, hi_b);
            let p = _mm256_add_epi16(p_lo, p_hi);
            acc_dot = _mm256_add_epi32(acc_dot, _mm256_madd_epi16(p, ones16));

            // Per byte, lo_a + hi_a + lo_b + hi_b <= 60 < 255 (no u8 overflow).
            let sum_bytes =
                _mm256_add_epi8(_mm256_add_epi8(lo_a, hi_a), _mm256_add_epi8(lo_b, hi_b));
            acc_sum = _mm256_add_epi64(acc_sum, _mm256_sad_epu8(sum_bytes, zero));
            g += 1;
        }

        let mut dot_lanes = [0i32; 8];
        let mut sum_lanes = [0u64; 4];
        _mm256_storeu_si256(dot_lanes.as_mut_ptr().cast::<__m256i>(), acc_dot);
        _mm256_storeu_si256(sum_lanes.as_mut_ptr().cast::<__m256i>(), acc_sum);
        for v in dot_lanes {
            total_dot_ab += v as u64;
        }
        for v in sum_lanes {
            total_sum_ab += v;
        }
    }

    let (tail_dot, tail_sum) = dot_code_4bit_tail(packed_a, packed_b, full_groups, dim % 64);
    total_dot_ab += tail_dot;
    total_sum_ab += tail_sum;

    let dot_4x = 4 * (total_dot_ab as i64) - 30 * (total_sum_ab as i64) + 225 * (dim as i64);
    (dot_4x as f64 * 0.25) as f32
}

/// Computes `⟨g, r_q⟩` directly from packed 4-bit `BitPacker8x` codes.
#[inline]
fn dot_query_4bit(packed: &[u8], r_q: &[f32]) -> f32 {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
            // SAFETY: AVX2 and FMA detected at runtime; `dot_query_4bit_avx2`
            // asserts slice lengths before any raw pointer load.
            return unsafe { dot_query_4bit_avx2(packed, r_q) };
        }
    }

    dot_query_4bit_portable(packed, r_q)
}

fn dot_query_4bit_portable(packed: &[u8], r_q: &[f32]) -> f32 {
    let dim = r_q.len();
    let full_groups = dim / 64;
    let mut acc = [0.0f32; 8];

    for (p_chunk, rq_group) in packed[..full_groups * 32]
        .as_chunks::<32>()
        .0
        .iter()
        .zip(r_q[..full_groups * 64].as_chunks::<64>().0.iter())
    {
        let w = load_bp8x_group_words(p_chunk);
        for (k, rq_chunk) in rq_group.as_chunks::<8>().0.iter().enumerate() {
            let shift = (k * 4) as u32;
            for lane in 0..8 {
                let g = ((w[lane] >> shift) & 0x0F) as f32 - 7.5;
                acc[lane] += g * rq_chunk[lane];
            }
        }
    }

    let full_sum =
        ((acc[0] + acc[1]) + (acc[2] + acc[3])) + ((acc[4] + acc[5]) + (acc[6] + acc[7]));
    full_sum + dot_query_4bit_tail(packed, &r_q[full_groups * 64..], full_groups)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn dot_query_4bit_avx2(packed: &[u8], r_q: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let dim = r_q.len();
    let full_groups = dim / 64;
    assert!(packed.len() >= full_groups * 32);

    let mask = _mm256_set1_epi32(0x0F);
    let v_off = _mm256_set1_ps(7.5);
    let mut acc0 = _mm256_setzero_ps();
    let mut acc1 = _mm256_setzero_ps();
    let mut acc2 = _mm256_setzero_ps();
    let mut acc3 = _mm256_setzero_ps();

    let packed_ptr = packed.as_ptr();
    let rq_ptr = r_q.as_ptr();

    for g in 0..full_groups {
        // SAFETY: `g < full_groups`, `packed.len() >= full_groups * 32`, and
        // `r_q.len() >= full_groups * 64`.
        let w = _mm256_loadu_si256(packed_ptr.add(g * 32).cast::<__m256i>());
        let q_base = rq_ptr.add(g * 64);

        let g0 = _mm256_sub_ps(_mm256_cvtepi32_ps(_mm256_and_si256(w, mask)), v_off);
        acc0 = _mm256_fmadd_ps(g0, _mm256_loadu_ps(q_base), acc0);

        let g1 = _mm256_sub_ps(
            _mm256_cvtepi32_ps(_mm256_and_si256(_mm256_srli_epi32::<4>(w), mask)),
            v_off,
        );
        acc1 = _mm256_fmadd_ps(g1, _mm256_loadu_ps(q_base.add(8)), acc1);

        let g2 = _mm256_sub_ps(
            _mm256_cvtepi32_ps(_mm256_and_si256(_mm256_srli_epi32::<8>(w), mask)),
            v_off,
        );
        acc2 = _mm256_fmadd_ps(g2, _mm256_loadu_ps(q_base.add(16)), acc2);

        let g3 = _mm256_sub_ps(
            _mm256_cvtepi32_ps(_mm256_and_si256(_mm256_srli_epi32::<12>(w), mask)),
            v_off,
        );
        acc3 = _mm256_fmadd_ps(g3, _mm256_loadu_ps(q_base.add(24)), acc3);

        let g4 = _mm256_sub_ps(
            _mm256_cvtepi32_ps(_mm256_and_si256(_mm256_srli_epi32::<16>(w), mask)),
            v_off,
        );
        acc0 = _mm256_fmadd_ps(g4, _mm256_loadu_ps(q_base.add(32)), acc0);

        let g5 = _mm256_sub_ps(
            _mm256_cvtepi32_ps(_mm256_and_si256(_mm256_srli_epi32::<20>(w), mask)),
            v_off,
        );
        acc1 = _mm256_fmadd_ps(g5, _mm256_loadu_ps(q_base.add(40)), acc1);

        let g6 = _mm256_sub_ps(
            _mm256_cvtepi32_ps(_mm256_and_si256(_mm256_srli_epi32::<24>(w), mask)),
            v_off,
        );
        acc2 = _mm256_fmadd_ps(g6, _mm256_loadu_ps(q_base.add(48)), acc2);

        let g7 = _mm256_sub_ps(_mm256_cvtepi32_ps(_mm256_srli_epi32::<28>(w)), v_off);
        acc3 = _mm256_fmadd_ps(g7, _mm256_loadu_ps(q_base.add(56)), acc3);
    }

    let merged = _mm256_add_ps(_mm256_add_ps(acc0, acc1), _mm256_add_ps(acc2, acc3));
    let mut lanes = [0.0f32; 8];
    _mm256_storeu_ps(lanes.as_mut_ptr(), merged);
    let full_sum = ((lanes[0] + lanes[1]) + (lanes[2] + lanes[3]))
        + ((lanes[4] + lanes[5]) + (lanes[6] + lanes[7]));
    full_sum + dot_query_4bit_tail(packed, &r_q[full_groups * 64..], full_groups)
}

/// Padded dimension for 4-bit codes (multiple of BitPacker8x::BLOCK_LEN = 256).
fn padded_dim_4bit(dim: usize) -> usize {
    dim.div_ceil(BitPacker8x::BLOCK_LEN) * BitPacker8x::BLOCK_LEN
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use simsimd::SpatialSimilarity;

    use super::*;
    use crate::quantization::Code;

    #[test]
    fn test_attributes() {
        let embedding = (0..300).map(|i| i as f32).collect::<Vec<_>>();
        let centroid = (0..300).map(|i| i as f32 * 0.5).collect::<Vec<_>>();

        let code = Code::<4>::quantize(&embedding, &centroid);

        let h = code.header();
        assert!(h.correction.is_finite());
        assert!(h.norm.is_finite());
        assert!(h.radial.is_finite());

        // Verify norm is ‖r‖ = ‖embedding - centroid‖
        let r = embedding
            .iter()
            .zip(&centroid)
            .map(|(e, c)| e - c)
            .collect::<Vec<_>>();
        let expected_norm = (f32::dot(&r, &r).unwrap_or(0.0) as f32).sqrt();
        assert!((h.norm - expected_norm).abs() < f32::EPSILON);

        // Verify radial is ⟨r, c⟩
        let expected_radial = f32::dot(&r, &centroid).unwrap_or(0.0) as f32;
        assert!((h.radial - expected_radial).abs() < f32::EPSILON);

        // Verify buffer size
        assert_eq!(code.as_ref().len(), Code::<4>::size(embedding.len()));
    }

    #[test]
    fn test_size() {
        // Exactly one block (256)
        assert_eq!(Code::<4>::packed_len(256), 256 * 4 / 8); // 128 bytes
        assert_eq!(Code::<4>::size(256), 12 + 128); // 3 floats + packed

        // Non-aligned (300) - should pad to 512
        assert_eq!(Code::<4>::packed_len(300), 512 * 4 / 8); // 256 bytes
        assert_eq!(Code::<4>::size(300), 12 + 256);

        // Two blocks (512)
        assert_eq!(Code::<4>::packed_len(512), 512 * 4 / 8); // 256 bytes
        assert_eq!(Code::<4>::size(512), 12 + 256);
    }

    #[test]
    fn test_zero_residual() {
        let embedding = (0..300).map(|i| i as f32).collect::<Vec<_>>();

        // Exactly zero residual
        let code = Code::<4>::quantize(&embedding, &embedding);
        assert_eq!(code.header().correction, 1.0);
        assert!(code.header().norm < f32::EPSILON);

        // Near-zero residual
        let centroid = embedding.iter().map(|x| x + 1e-10).collect::<Vec<_>>();
        let code = Code::<4>::quantize(&embedding, &centroid);
        assert_eq!(code.header().correction, 1.0);
        assert!(code.header().norm < f32::EPSILON);
    }

    /// Tests that grid points quantize exactly using distance_query.
    ///
    /// When an embedding lies exactly on a grid point and we query with itself,
    /// cosine distance should be zero (within floating point tolerance).
    #[test]
    fn test_grid_points() {
        let centroid = vec![0.0; 4];
        let c_norm = 0.0;

        // All 16 grid values for BITS=4: -7.5, -6.5, ..., 6.5, 7.5
        let grid: Vec<f32> = (0..16).map(|c| c as f32 - 7.5).collect();

        for &g0 in &grid {
            for &g1 in &grid {
                for &g2 in &grid {
                    for &g3 in &grid {
                        let embedding = vec![g0, g1, g2, g3];
                        let embedding_norm =
                            (f32::dot(&embedding, &embedding).unwrap_or(0.0) as f32).sqrt();

                        if embedding_norm < f32::EPSILON {
                            continue;
                        }

                        let code = Code::<4>::quantize(&embedding, &centroid);
                        let dist = code.distance_query(
                            &DistanceFunction::Cosine,
                            &embedding,
                            c_norm,
                            0.0,
                            embedding_norm,
                        );
                        assert!(
                            dist.abs() < 4.0 * f32::EPSILON,
                            "Grid point {:?} should have zero cosine self-distance, got {}",
                            embedding,
                            dist
                        );
                    }
                }
            }
        }
    }

    /// BITS=4: P95 relative error bound 1.0%, observed ~0.65% (code), ~0.45% (query)
    #[test]
    fn test_error_bound_bits_4() {
        for k in [1.0, 2.0, 4.0] {
            assert_error_bound_4bit(1024, k, 128);
        }
    }

    fn assert_error_bound_4bit(dim: usize, k: f32, n_vectors: usize) {
        let mut rng = StdRng::seed_from_u64(42);
        let centroid = (0..dim).map(|_| rng.gen_range(-k..k)).collect::<Vec<_>>();
        let c_norm = (f32::dot(&centroid, &centroid).unwrap_or(0.0) as f32).sqrt();
        let vectors = (0..n_vectors)
            .map(|_| {
                centroid
                    .iter()
                    .map(|c| c + rng.gen_range(-k..k))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let codes = vectors
            .iter()
            .map(|v| Code::<4>::quantize(v, &centroid))
            .collect::<Vec<_>>();

        let max_p95_rel_error = 0.16 / 16.0;
        let n_vectors = vectors.len();

        for distance_fn in [
            DistanceFunction::Cosine,
            DistanceFunction::Euclidean,
            DistanceFunction::InnerProduct,
        ] {
            let mut rel_errors_code = Vec::new();
            let mut rel_errors_query = Vec::new();

            for i in 0..n_vectors {
                for j in (i + 1)..n_vectors {
                    let exact = match distance_fn {
                        DistanceFunction::Cosine => {
                            SpatialSimilarity::cos(&vectors[i], &vectors[j]).unwrap_or(0.0) as f32
                        }
                        DistanceFunction::Euclidean => {
                            SpatialSimilarity::l2sq(&vectors[i], &vectors[j]).unwrap_or(0.0) as f32
                        }
                        DistanceFunction::InnerProduct => {
                            1.0 - SpatialSimilarity::dot(&vectors[i], &vectors[j]).unwrap_or(0.0)
                                as f32
                        }
                    };

                    let estimated_code =
                        codes[i].distance_code(&codes[j], &distance_fn, c_norm, dim);
                    rel_errors_code
                        .push((exact - estimated_code).abs() / exact.abs().max(f32::EPSILON));

                    let q = &vectors[j];
                    let q_norm = (f32::dot(q, q).unwrap_or(0.0) as f32).sqrt();
                    let c_dot_q = f32::dot(&centroid, q).unwrap_or(0.0) as f32;
                    let r_q: Vec<f32> = centroid.iter().zip(q).map(|(c, q)| q - c).collect();
                    let estimated_query =
                        codes[i].distance_query(&distance_fn, &r_q, c_norm, c_dot_q, q_norm);
                    rel_errors_query
                        .push((exact - estimated_query).abs() / exact.abs().max(f32::EPSILON));
                }
            }

            rel_errors_code.sort_by(|a, b| a.total_cmp(b));
            rel_errors_query.sort_by(|a, b| a.total_cmp(b));
            let p95_code = rel_errors_code[rel_errors_code.len() * 95 / 100];
            let p95_query = rel_errors_query[rel_errors_query.len() * 95 / 100];

            assert!(
                p95_code < max_p95_rel_error,
                "{:?}: distance_code P95 rel error {:.4} exceeds bound {:.4}",
                distance_fn,
                p95_code,
                max_p95_rel_error
            );
            assert!(
                p95_query < max_p95_rel_error,
                "{:?}: distance_query P95 rel error {:.4} exceeds bound {:.4}",
                distance_fn,
                p95_query,
                max_p95_rel_error
            );
        }
    }

    #[test]
    fn test_bp8x_4bit_layout_matches_decompress() {
        let bitpacker = BitPacker8x::new();
        let mut rng = StdRng::seed_from_u64(0xB980_0004);
        for _ in 0..32 {
            let input: Vec<u32> = (0..BitPacker8x::BLOCK_LEN)
                .map(|_| rng.gen_range(0..16))
                .collect();
            let mut packed = vec![0u8; BitPacker8x::compressed_block_size(4)];
            bitpacker.compress(&input, &mut packed, 4);

            for g in 0..4 {
                let w = load_bp8x_group_words(&packed[g * 32..g * 32 + 32]);
                for k in 0..8 {
                    for (lane, &word) in w.iter().enumerate() {
                        let coord = g * 64 + k * 8 + lane;
                        let got = (word >> (k * 4)) & 0x0F;
                        assert_eq!(got, input[coord], "mismatch at coord {}", coord);
                    }
                }
            }
        }
    }

    #[test]
    fn test_direct_dot_kernels_match_unpacked_across_dims() {
        let mut rng = StdRng::seed_from_u64(0xC0DE_4B17);
        let dims = [
            0, 1, 4, 7, 8, 9, 15, 16, 31, 32, 63, 64, 65, 127, 128, 129, 255, 256, 257, 300, 384,
            768, 1024, 1536,
        ];

        for dim in dims {
            let centroid: Vec<f32> = (0..dim).map(|_| rng.gen_range(-2.0..2.0)).collect();
            let a: Vec<f32> = centroid
                .iter()
                .map(|c| c + rng.gen_range(-3.0..3.0))
                .collect();
            let b: Vec<f32> = centroid
                .iter()
                .map(|c| c + rng.gen_range(-3.0..3.0))
                .collect();
            let r_q: Vec<f32> = (0..dim).map(|_| rng.gen_range(-5.0..5.0)).collect();

            let code_a = Code::<4>::quantize(&a, &centroid);
            let code_b = Code::<4>::quantize(&b, &centroid);

            let g_a = Code::<4, Vec<u8>>::unpack_grid_from(code_a.packed(), dim);
            let g_b = Code::<4, Vec<u8>>::unpack_grid_from(code_b.packed(), dim);

            // Code-to-code inner product must be exact (0 ULP) against unpacked reference
            // for both the dispatched kernel and the portable fallback.
            let ref_code = f32::dot(&g_a, &g_b).unwrap_or(0.0) as f32;
            let got_code = dot_code_4bit(code_a.packed(), code_b.packed(), dim);
            let got_code_portable = dot_code_4bit_portable(code_a.packed(), code_b.packed(), dim);
            assert_eq!(
                got_code, ref_code,
                "dot_code_4bit mismatch at dim={}: got {} vs ref {}",
                dim, got_code, ref_code
            );
            assert_eq!(
                got_code_portable, ref_code,
                "dot_code_4bit_portable mismatch at dim={}: got {} vs ref {}",
                dim, got_code_portable, ref_code
            );

            // Code-to-query inner product: allow only small floating-point reassociation drift.
            let ref_query = g_a
                .iter()
                .zip(&r_q)
                .map(|(&g, &q)| f64::from(g) * f64::from(q))
                .sum::<f64>();
            let scale = g_a
                .iter()
                .zip(&r_q)
                .map(|(&g, &q)| f64::from(g.abs()) * f64::from(q.abs()))
                .sum::<f64>()
                .max(1.0);
            let tol = 1e-5 * scale;

            let got_query = dot_query_4bit(code_a.packed(), &r_q);
            let got_query_portable = dot_query_4bit_portable(code_a.packed(), &r_q);
            assert!(
                (f64::from(got_query) - ref_query).abs() <= tol,
                "dot_query_4bit mismatch at dim={}: got {} vs ref {}",
                dim,
                got_query,
                ref_query
            );
            assert!(
                (f64::from(got_query_portable) - ref_query).abs() <= tol,
                "dot_query_4bit_portable mismatch at dim={}: got {} vs ref {}",
                dim,
                got_query_portable,
                ref_query
            );
        }
    }

    #[test]
    fn test_radix_sort_by_high_u32_matches_stable_order() {
        let mut rng = StdRng::seed_from_u64(0x5017_0064);
        for len in [0usize, 1, 2, 129, 513, 4096] {
            // Mix wide exponents and deliberate duplicate upper-32 keys to verify stability.
            let mut keys: Vec<u64> = (0..len)
                .map(|i| {
                    let t: f32 = if i % 7 == 0 {
                        1.5_f32
                    } else {
                        rng.gen_range(1e-6_f32..1e6_f32)
                    };
                    ((t.to_bits() as u64) << 32) | (i as u64)
                })
                .collect();
            let mut expected = keys.clone();
            expected.sort_unstable();

            radix_sort_by_high_u32(&mut keys);
            assert_eq!(keys, expected, "radix sort mismatch at len={}", len);
        }
    }

    #[test]
    fn test_quantize_edge_cases_and_large_magnitude() {
        // Empty vector
        let empty = Code::<4>::quantize(&[], &[]);
        assert_eq!(empty.as_ref().len(), Code::<4>::size(0));
        assert_eq!(empty.header().correction, 1.0);
        assert_eq!(
            empty.distance_code(&empty, &DistanceFunction::InnerProduct, 0.0, 0),
            1.0
        );
        assert_eq!(
            empty.distance_query(&DistanceFunction::InnerProduct, &[], 0.0, 0.0, 0.0),
            1.0
        );

        // Large-magnitude residuals (~1e12) where f32 g_dot_r^2 would overflow:
        // f64 cross-multiplication must stay finite and produce an accurate code.
        let dim = 384;
        let centroid = vec![0.0f32; dim];
        let large: Vec<f32> = (0..dim)
            .map(|i| {
                let sign = if i % 2 == 0 { 1.0 } else { -1.0 };
                sign * (1.0e12_f32 + (i as f32) * 1.0e9_f32)
            })
            .collect();
        let code = Code::<4>::quantize(&large, &centroid);
        let h = code.header();
        assert!(h.correction.is_finite() && h.correction > 0.0);
        assert!(h.norm.is_finite() && h.norm > 0.0);
        let self_cos = code.distance_query(&DistanceFunction::Cosine, &large, 0.0, 0.0, h.norm);
        assert!(
            self_cos.is_finite() && self_cos.abs() < 0.02,
            "large-magnitude self cosine distance should be near 0, got {}",
            self_cos
        );

        // All-negative residuals
        let neg: Vec<f32> = (0..128).map(|i| -0.1 - (i as f32) * 0.05).collect();
        let neg_norm = (f32::dot(&neg, &neg).unwrap_or(0.0) as f32).sqrt();
        let neg_code = Code::<4>::quantize(&neg, &vec![0.0; 128]);
        let neg_cos = neg_code.distance_query(&DistanceFunction::Cosine, &neg, 0.0, 0.0, neg_norm);
        assert!(
            neg_cos.abs() < 0.02,
            "all-negative self cosine distance should be near 0, got {}",
            neg_cos
        );
    }
}
