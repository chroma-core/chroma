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

    const GRID_CENTER: f32 = Self::CEIL as f32 - Self::GRID_OFFSET;
    /// One 32-byte SIMD word in a 4-bit `BitPacker8x` block stores 64 codes
    /// (8 interleaved 32-bit lanes, 8 nibbles per lane).
    const GROUP_ELEMS: usize = 64;
    const GROUP_BYTES: usize = 32;

    /// Computes `⟨g, r_q⟩` without heap allocation.
    fn dot_grid_query(packed: &[u8], r_q: &[f32]) -> f32 {
        if r_q.is_empty() {
            return 0.0;
        }
        #[cfg(target_arch = "x86_64")]
        {
            if std::arch::is_x86_feature_detected!("avx2")
                && std::arch::is_x86_feature_detected!("fma")
            {
                let full_groups = r_q.len() / Self::GROUP_ELEMS;
                assert!(packed.len() >= full_groups * Self::GROUP_BYTES);
                // SAFETY: `avx2` and `fma` verified at runtime; `packed` length asserted above.
                return unsafe { x86::dot_grid_query_avx2(packed, r_q, Self::GRID_CENTER) };
            }
        }
        dot_grid_query_scalar(packed, r_q, Self::GRID_CENTER)
    }

    /// Computes `⟨g_a, g_b⟩` without heap allocation.
    ///
    /// Each 32-byte group in a 4-bit `BitPacker8x` block is a fixed bijection
    /// of 64 4-bit codes onto 64 aligned nibbles, so `Σ c_a*c_b`, `Σ c_a`, and
    /// `Σ c_b` are permutation-invariant and can be accumulated directly over
    /// packed bytes without decompressing. Any trailing `< 64` tail elements
    /// are decompressed onto the stack.
    fn dot_grid_code(packed_a: &[u8], packed_b: &[u8], dim: usize) -> f32 {
        if dim == 0 {
            return 0.0;
        }
        let full_groups = dim / Self::GROUP_ELEMS;
        let full_bytes = full_groups * Self::GROUP_BYTES;
        let done = full_groups * Self::GROUP_ELEMS;
        let rem = dim - done;

        let (mut sum_ab, mut sum_a, mut sum_b) = if full_bytes > 0 {
            dot_packed_4bit_nibbles(&packed_a[..full_bytes], &packed_b[..full_bytes])
        } else {
            (0i64, 0i64, 0i64)
        };

        if rem > 0 {
            let block_idx = done / BitPacker8x::BLOCK_LEN;
            let in_block = done % BitPacker8x::BLOCK_LEN;
            let offset = block_idx * BitPacker8x::compressed_block_size(Self::BITS);
            let bitpacker = BitPacker8x::new();
            let mut codes_a = [0u32; BitPacker8x::BLOCK_LEN];
            let mut codes_b = [0u32; BitPacker8x::BLOCK_LEN];
            bitpacker.decompress(&packed_a[offset..], &mut codes_a, Self::BITS);
            bitpacker.decompress(&packed_b[offset..], &mut codes_b, Self::BITS);
            for i in 0..rem {
                let a = codes_a[in_block + i] as i64;
                let b = codes_b[in_block + i] as i64;
                sum_ab += a * b;
                sum_a += a;
                sum_b += b;
            }
        }

        // g_a[i] * g_b[i] = (c_a[i] - 7.5) * (c_b[i] - 7.5)
        //                 = (4 * c_a[i] * c_b[i] - 30 * (c_a[i] + c_b[i]) + 225) / 4
        let total_4x = 4 * sum_ab - 30 * (sum_a + sum_b) + 225 * (dim as i64);
        (total_4x as f32) * 0.25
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
    /// For 4-bit codes, `⟨g, r_q⟩` is computed without heap allocation by
    /// fusing 4-bit unpacking with the dot product against the query residual.
    pub fn distance_query(
        &self,
        distance_fn: &DistanceFunction,
        r_q: &[f32],
        c_norm: f32,
        c_dot_q: f32,
        q_norm: f32,
    ) -> f32 {
        let g_dot_r_q = Self::dot_grid_query(self.packed(), r_q);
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

    pub fn distance_code(
        &self,
        other: &Code<4, impl AsRef<[u8]>>,
        distance_fn: &DistanceFunction,
        c_norm: f32,
        dim: usize,
    ) -> f32 {
        let g_a_dot_g_b = Self::dot_grid_code(self.packed(), other.packed(), dim);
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
        let r = embedding
            .iter()
            .zip(centroid)
            .map(|(e, c)| e - c)
            .collect::<Vec<_>>();
        let dim = r.len();
        let norm = (f32::dot(&r, &r).unwrap_or(0.0) as f32).sqrt();
        let radial = f32::dot(&r, centroid).unwrap_or(0.0) as f32;

        // Early return for near-zero residual
        if dim == 0 || norm < f32::EPSILON {
            let mut bytes = Vec::with_capacity(Self::size(dim));
            bytes.extend_from_slice(bytemuck::bytes_of(&CodeHeader4Bit {
                correction: 1.0,
                norm,
                radial,
            }));
            bytes.resize(Self::size(dim), 0);
            return Self(bytes);
        }

        // Multi-bit ray-walk: find optimal grid point maximizing cosine similarity.
        // max_t is when the largest magnitude component reaches max code.
        let r_abs = r.iter().copied().map(f32::abs).collect::<Vec<_>>();
        let max_t = (f32::from(Self::CEIL) - 1.0 + f32::EPSILON)
            / r_abs.iter().copied().fold(f32::EPSILON, f32::max);

        // Collect critical t values: (t, dimension)
        let mut critical_ts = r_abs
            .iter()
            .enumerate()
            .flat_map(|(i, val)| (1..=(max_t * val) as u8).map(move |g| (f32::from(g) / val, i)))
            .collect::<Vec<_>>();
        critical_ts.sort_by(|(t1, _), (t2, _)| t1.total_cmp(t2));

        // Initialize grid point at t=0: all codes=0, grid values=sign(r[i])*0.5
        let mut code = vec![0u32; dim];
        let mut g_l2 = dim as f32 * Self::GRID_OFFSET * Self::GRID_OFFSET;
        let mut g_dot_r = r_abs.iter().sum::<f32>() * Self::GRID_OFFSET;

        // Walk along ray, track best cosine similarity
        let mut best_cosine = -1.0;
        let mut best_t = 0.0;

        for (t, i) in critical_ts {
            code[i] += 1;
            g_l2 += 2.0 * code[i] as f32;
            g_dot_r += r_abs[i];

            let cosine = g_dot_r / g_l2.sqrt() / norm;
            if cosine > best_cosine {
                best_cosine = cosine;
                best_t = t;
            }
        }

        // Reconstruct codes from best_t.
        // At best_t, we crossed integer g = best_t * |r[i]| and entered cell g + 0.5.
        // For positive r[i]: grid = g + 0.5, stored code = g + CEIL
        // For negative r[i]: grid = -(g + 0.5), stored code = CEIL - 1 - g
        for (code, val) in code.iter_mut().zip(&r) {
            let g = (best_t * val.abs()) as u32;
            *code = if *val >= 0.0 {
                g + Self::CEIL as u32
            } else {
                Self::CEIL as u32 - 1 - g
            };
        }

        // Compute correction factor: ⟨g, n⟩ = ⟨g, r⟩ / ‖r‖
        let offset = f32::from(Self::CEIL) - Self::GRID_OFFSET;
        let g = code.iter().map(|&c| c as f32 - offset).collect::<Vec<_>>();
        let correction = f32::dot(&g, &r).unwrap_or(0.0) as f32 / norm;

        // Pad to multiple of BLOCK_LEN and pack using bitpacking.
        code.resize(padded_dim_4bit(dim), 0);
        let bitpacker = BitPacker8x::new();
        let mut packed = vec![0u8; Self::packed_len(dim)];
        for (i, chunk) in code.chunks(BitPacker8x::BLOCK_LEN).enumerate() {
            let off = i * BitPacker8x::compressed_block_size(Self::BITS);
            bitpacker.compress(chunk, &mut packed[off..], Self::BITS);
        }

        let mut bytes = Vec::with_capacity(Self::size(dim));
        bytes.extend_from_slice(bytemuck::bytes_of(&CodeHeader4Bit {
            correction,
            norm,
            radial,
        }));
        bytes.extend_from_slice(&packed);
        Self(bytes)
    }
}

/// Padded dimension for 4-bit codes (multiple of BitPacker8x::BLOCK_LEN = 256).
fn padded_dim_4bit(dim: usize) -> usize {
    dim.div_ceil(BitPacker8x::BLOCK_LEN) * BitPacker8x::BLOCK_LEN
}

fn dot_grid_query_scalar(packed: &[u8], r_q: &[f32], grid_center: f32) -> f32 {
    let bitpacker = BitPacker8x::new();
    let block_bytes = BitPacker8x::compressed_block_size(4);
    let mut codes = [0u32; BitPacker8x::BLOCK_LEN];
    let mut acc = 0.0f32;
    for (block_idx, q_chunk) in r_q.chunks(BitPacker8x::BLOCK_LEN).enumerate() {
        let offset = block_idx * block_bytes;
        bitpacker.decompress(&packed[offset..], &mut codes, 4);
        for (&c, &q) in codes[..q_chunk.len()].iter().zip(q_chunk.iter()) {
            acc += (c as f32 - grid_center) * q;
        }
    }
    acc
}

fn dot_packed_4bit_nibbles(a: &[u8], b: &[u8]) -> (i64, i64, i64) {
    assert_eq!(a.len(), b.len());
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("avx512bw")
            && std::arch::is_x86_feature_detected!("avx512vnni")
        {
            // SAFETY: `avx512bw` and `avx512vnni` verified at runtime.
            return unsafe { x86::dot_packed_4bit_avx512vnni(a, b) };
        }
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: `avx2` verified at runtime.
            return unsafe { x86::dot_packed_4bit_avx2(a, b) };
        }
    }
    dot_packed_4bit_scalar(a, b)
}

fn dot_packed_4bit_scalar(a: &[u8], b: &[u8]) -> (i64, i64, i64) {
    let mut sum_ab = 0i64;
    let mut sum_a = 0i64;
    let mut sum_b = 0i64;
    for (&ba, &bb) in a.iter().zip(b.iter()) {
        let la = (ba & 0x0F) as i64;
        let lb = (bb & 0x0F) as i64;
        let ha = (ba >> 4) as i64;
        let hb = (bb >> 4) as i64;
        sum_ab += la * lb + ha * hb;
        sum_a += la + ha;
        sum_b += lb + hb;
    }
    (sum_ab, sum_a, sum_b)
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    use bitpacking::{BitPacker, BitPacker8x};

    use super::dot_packed_4bit_scalar;

    /// Fused register-level 4-bit `BitPacker8x` unpack + FMA dot product.
    ///
    /// Each 32-byte word of a 4-bit `BitPacker8x` block stores 64 codes in 8
    /// interleaved 32-bit lanes (8 nibbles per lane at shifts 0, 4, ..., 28).
    #[target_feature(enable = "avx2", enable = "fma")]
    pub(super) unsafe fn dot_grid_query_avx2(packed: &[u8], r_q: &[f32], grid_center: f32) -> f32 {
        let mask = _mm256_set1_epi32(0x0F);
        let v_center = _mm256_set1_ps(grid_center);
        let mut acc0 = _mm256_setzero_ps();
        let mut acc1 = _mm256_setzero_ps();
        let mut acc2 = _mm256_setzero_ps();
        let mut acc3 = _mm256_setzero_ps();

        let full_groups = r_q.len() / 64;
        let bp = packed.as_ptr();
        let qp = r_q.as_ptr();

        for g in 0..full_groups {
            let w = _mm256_loadu_si256(bp.add(g * 32) as *const __m256i);
            let qbase = qp.add(g * 64);

            let c0 = _mm256_and_si256(w, mask);
            let c1 = _mm256_and_si256(_mm256_srli_epi32::<4>(w), mask);
            let c2 = _mm256_and_si256(_mm256_srli_epi32::<8>(w), mask);
            let c3 = _mm256_and_si256(_mm256_srli_epi32::<12>(w), mask);
            acc0 = _mm256_fmadd_ps(
                _mm256_sub_ps(_mm256_cvtepi32_ps(c0), v_center),
                _mm256_loadu_ps(qbase),
                acc0,
            );
            acc1 = _mm256_fmadd_ps(
                _mm256_sub_ps(_mm256_cvtepi32_ps(c1), v_center),
                _mm256_loadu_ps(qbase.add(8)),
                acc1,
            );
            acc2 = _mm256_fmadd_ps(
                _mm256_sub_ps(_mm256_cvtepi32_ps(c2), v_center),
                _mm256_loadu_ps(qbase.add(16)),
                acc2,
            );
            acc3 = _mm256_fmadd_ps(
                _mm256_sub_ps(_mm256_cvtepi32_ps(c3), v_center),
                _mm256_loadu_ps(qbase.add(24)),
                acc3,
            );

            let c4 = _mm256_and_si256(_mm256_srli_epi32::<16>(w), mask);
            let c5 = _mm256_and_si256(_mm256_srli_epi32::<20>(w), mask);
            let c6 = _mm256_and_si256(_mm256_srli_epi32::<24>(w), mask);
            let c7 = _mm256_srli_epi32::<28>(w);
            acc0 = _mm256_fmadd_ps(
                _mm256_sub_ps(_mm256_cvtepi32_ps(c4), v_center),
                _mm256_loadu_ps(qbase.add(32)),
                acc0,
            );
            acc1 = _mm256_fmadd_ps(
                _mm256_sub_ps(_mm256_cvtepi32_ps(c5), v_center),
                _mm256_loadu_ps(qbase.add(40)),
                acc1,
            );
            acc2 = _mm256_fmadd_ps(
                _mm256_sub_ps(_mm256_cvtepi32_ps(c6), v_center),
                _mm256_loadu_ps(qbase.add(48)),
                acc2,
            );
            acc3 = _mm256_fmadd_ps(
                _mm256_sub_ps(_mm256_cvtepi32_ps(c7), v_center),
                _mm256_loadu_ps(qbase.add(56)),
                acc3,
            );
        }

        let mut scalar_tail = 0.0f32;
        let done = full_groups * 64;
        if done < r_q.len() {
            let block_idx = done / BitPacker8x::BLOCK_LEN;
            let in_block = done % BitPacker8x::BLOCK_LEN;
            let offset = block_idx * BitPacker8x::compressed_block_size(4);
            let bitpacker = BitPacker8x::new();
            let mut codes = [0u32; BitPacker8x::BLOCK_LEN];
            bitpacker.decompress(&packed[offset..], &mut codes, 4);
            let rem = r_q.len() - done;
            for i in 0..rem {
                scalar_tail += (codes[in_block + i] as f32 - grid_center) * r_q[done + i];
            }
        }

        let sum256 = _mm256_add_ps(_mm256_add_ps(acc0, acc1), _mm256_add_ps(acc2, acc3));
        let lo = _mm256_castps256_ps128(sum256);
        let hi = _mm256_extractf128_ps::<1>(sum256);
        let s128 = _mm_add_ps(lo, hi);
        let s64 = _mm_add_ps(s128, _mm_movehl_ps(s128, s128));
        let s32 = _mm_add_ss(s64, _mm_shuffle_ps::<0x55>(s64, s64));
        _mm_cvtss_f32(s32) + scalar_tail
    }

    #[target_feature(enable = "avx512bw", enable = "avx512vnni")]
    pub(super) unsafe fn dot_packed_4bit_avx512vnni(a: &[u8], b: &[u8]) -> (i64, i64, i64) {
        let len = a.len().min(b.len());
        let ap = a.as_ptr();
        let bp = b.as_ptr();

        let mask = _mm512_set1_epi8(0x0F);
        let zero = _mm512_setzero_si512();
        let mut sum_ab_total = 0i64;
        let mut sum_a_v = _mm512_setzero_si512();
        let mut sum_b_v = _mm512_setzero_si512();

        // Flush i32 dot accumulators every 65,536 bytes (max lane sum <= 1024 * 2 * 4 * 225 << i32::MAX).
        let mut i = 0usize;
        while i + 64 <= len {
            let chunk_end = (i + 65536).min(len & !63);
            let mut acc_ab = _mm512_setzero_si512();
            while i < chunk_end {
                let va = _mm512_loadu_si512(ap.add(i) as *const _);
                let vb = _mm512_loadu_si512(bp.add(i) as *const _);

                let la = _mm512_and_si512(va, mask);
                let lb = _mm512_and_si512(vb, mask);
                let ha = _mm512_and_si512(_mm512_srli_epi16::<4>(va), mask);
                let hb = _mm512_and_si512(_mm512_srli_epi16::<4>(vb), mask);

                acc_ab = _mm512_dpbusd_epi32(acc_ab, la, lb);
                acc_ab = _mm512_dpbusd_epi32(acc_ab, ha, hb);

                sum_a_v = _mm512_add_epi64(sum_a_v, _mm512_sad_epu8(la, zero));
                sum_a_v = _mm512_add_epi64(sum_a_v, _mm512_sad_epu8(ha, zero));
                sum_b_v = _mm512_add_epi64(sum_b_v, _mm512_sad_epu8(lb, zero));
                sum_b_v = _mm512_add_epi64(sum_b_v, _mm512_sad_epu8(hb, zero));
                i += 64;
            }
            sum_ab_total += _mm512_reduce_add_epi32(acc_ab) as i64;
        }

        let mut sum_a_total = _mm512_reduce_add_epi64(sum_a_v);
        let mut sum_b_total = _mm512_reduce_add_epi64(sum_b_v);

        if i < len {
            let (tab, ta, tb) = dot_packed_4bit_avx2(&a[i..len], &b[i..len]);
            sum_ab_total += tab;
            sum_a_total += ta;
            sum_b_total += tb;
        }
        (sum_ab_total, sum_a_total, sum_b_total)
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn dot_packed_4bit_avx2(a: &[u8], b: &[u8]) -> (i64, i64, i64) {
        let len = a.len().min(b.len());
        let ap = a.as_ptr();
        let bp = b.as_ptr();

        let mask = _mm256_set1_epi8(0x0F);
        let ones16 = _mm256_set1_epi16(1);
        let zero = _mm256_setzero_si256();
        let mut sum_ab_total = 0i64;
        let mut sum_a_v = _mm256_setzero_si256();
        let mut sum_b_v = _mm256_setzero_si256();

        // Each iter adds at most 2 * (15*15 + 15*15) = 900 per i16 lane; 32 iters <= 28,800 < i16::MAX.
        let mut i = 0usize;
        while i + 32 <= len {
            let chunk_end = (i + 32 * 32).min(len & !31);
            let mut acc16 = _mm256_setzero_si256();
            while i < chunk_end {
                let va = _mm256_loadu_si256(ap.add(i) as *const __m256i);
                let vb = _mm256_loadu_si256(bp.add(i) as *const __m256i);

                let la = _mm256_and_si256(va, mask);
                let lb = _mm256_and_si256(vb, mask);
                let ha = _mm256_and_si256(_mm256_srli_epi16::<4>(va), mask);
                let hb = _mm256_and_si256(_mm256_srli_epi16::<4>(vb), mask);

                acc16 = _mm256_add_epi16(acc16, _mm256_maddubs_epi16(la, lb));
                acc16 = _mm256_add_epi16(acc16, _mm256_maddubs_epi16(ha, hb));

                sum_a_v = _mm256_add_epi64(sum_a_v, _mm256_sad_epu8(la, zero));
                sum_a_v = _mm256_add_epi64(sum_a_v, _mm256_sad_epu8(ha, zero));
                sum_b_v = _mm256_add_epi64(sum_b_v, _mm256_sad_epu8(lb, zero));
                sum_b_v = _mm256_add_epi64(sum_b_v, _mm256_sad_epu8(hb, zero));
                i += 32;
            }
            let acc32 = _mm256_madd_epi16(acc16, ones16);
            let mut buf = [0i32; 8];
            _mm256_storeu_si256(buf.as_mut_ptr() as *mut __m256i, acc32);
            sum_ab_total += buf.iter().map(|&x| x as i64).sum::<i64>();
        }

        let mut sa = [0i64; 4];
        let mut sb = [0i64; 4];
        _mm256_storeu_si256(sa.as_mut_ptr() as *mut __m256i, sum_a_v);
        _mm256_storeu_si256(sb.as_mut_ptr() as *mut __m256i, sum_b_v);
        let mut sum_a_total = sa.iter().sum::<i64>();
        let mut sum_b_total = sb.iter().sum::<i64>();

        if i < len {
            let (tab, ta, tb) = dot_packed_4bit_scalar(&a[i..len], &b[i..len]);
            sum_ab_total += tab;
            sum_a_total += ta;
            sum_b_total += tb;
        }
        (sum_ab_total, sum_a_total, sum_b_total)
    }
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

    fn reference_unpack_grid(packed: &[u8], dim: usize) -> Vec<f32> {
        let bitpacker = BitPacker8x::new();
        let mut codes = vec![0u32; padded_dim_4bit(dim)];
        for (i, chunk) in codes.chunks_mut(BitPacker8x::BLOCK_LEN).enumerate() {
            let offset = i * BitPacker8x::compressed_block_size(4);
            bitpacker.decompress(&packed[offset..], chunk, 4);
        }
        let offset = Code::<4, Vec<u8>>::GRID_CENTER;
        codes[..dim].iter().map(|&c| c as f32 - offset).collect()
    }

    #[test]
    fn test_fused_dot_kernels_match_reference_across_dims() {
        let mut rng = StdRng::seed_from_u64(1337);
        for dim in [
            0usize, 1, 4, 7, 15, 31, 63, 64, 65, 127, 128, 129, 255, 256, 257, 384, 511, 768, 1024,
            1536, 3072,
        ] {
            let centroid: Vec<f32> = (0..dim).map(|_| rng.gen_range(-2.0..2.0)).collect();
            let v_a: Vec<f32> = centroid
                .iter()
                .map(|c| c + rng.gen_range(-2.0..2.0))
                .collect();
            let v_b: Vec<f32> = centroid
                .iter()
                .map(|c| c + rng.gen_range(-2.0..2.0))
                .collect();
            let r_q: Vec<f32> = (0..dim).map(|_| rng.gen_range(-2.0..2.0)).collect();

            let code_a = Code::<4>::quantize(&v_a, &centroid);
            let code_b = Code::<4>::quantize(&v_b, &centroid);

            let g_a = reference_unpack_grid(code_a.packed(), dim);
            let g_b = reference_unpack_grid(code_b.packed(), dim);

            let ref_query: f32 = g_a.iter().zip(&r_q).map(|(g, q)| g * q).sum();
            let got_query = Code::<4, Vec<u8>>::dot_grid_query(code_a.packed(), &r_q);
            let tol_q = 1e-4 * (dim as f32).sqrt().max(1.0);
            assert!(
                (got_query - ref_query).abs() <= tol_q,
                "dim={dim}: query dot mismatch got={got_query} ref={ref_query}"
            );

            let ref_code: f32 = g_a.iter().zip(&g_b).map(|(a, b)| a * b).sum();
            let got_code = Code::<4, Vec<u8>>::dot_grid_code(code_a.packed(), code_b.packed(), dim);
            assert_eq!(
                got_code, ref_code,
                "dim={dim}: exact code dot mismatch got={got_code} ref={ref_code}"
            );
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_x86_simd_tiers_match_scalar() {
        let mut rng = StdRng::seed_from_u64(9001);
        for dim in [64usize, 128, 192, 256, 384, 768, 1536, 4096] {
            let centroid: Vec<f32> = (0..dim).map(|_| rng.gen_range(-1.0..1.0)).collect();
            let v_a: Vec<f32> = centroid
                .iter()
                .map(|c| c + rng.gen_range(-1.0..1.0))
                .collect();
            let v_b: Vec<f32> = centroid
                .iter()
                .map(|c| c + rng.gen_range(-1.0..1.0))
                .collect();
            let r_q: Vec<f32> = (0..dim).map(|_| rng.gen_range(-1.0..1.0)).collect();

            let code_a = Code::<4>::quantize(&v_a, &centroid);
            let code_b = Code::<4>::quantize(&v_b, &centroid);
            let pa = code_a.packed();
            let pb = code_b.packed();
            let full_bytes = (dim / 64) * 32;

            let scalar_q = dot_grid_query_scalar(pa, &r_q, Code::<4, Vec<u8>>::GRID_CENTER);
            if std::arch::is_x86_feature_detected!("avx2")
                && std::arch::is_x86_feature_detected!("fma")
            {
                let avx2_q =
                    unsafe { x86::dot_grid_query_avx2(pa, &r_q, Code::<4, Vec<u8>>::GRID_CENTER) };
                assert!(
                    (avx2_q - scalar_q).abs() <= 1e-3,
                    "dim={dim}: avx2 query {avx2_q} != scalar {scalar_q}"
                );
            }

            let scalar_c = dot_packed_4bit_scalar(&pa[..full_bytes], &pb[..full_bytes]);
            if std::arch::is_x86_feature_detected!("avx2") {
                let avx2_c =
                    unsafe { x86::dot_packed_4bit_avx2(&pa[..full_bytes], &pb[..full_bytes]) };
                assert_eq!(avx2_c, scalar_c, "dim={dim}: avx2 code dot mismatch");
            }
            if std::arch::is_x86_feature_detected!("avx512bw")
                && std::arch::is_x86_feature_detected!("avx512vnni")
            {
                let vnni_c = unsafe {
                    x86::dot_packed_4bit_avx512vnni(&pa[..full_bytes], &pb[..full_bytes])
                };
                assert_eq!(vnni_c, scalar_c, "dim={dim}: avx512vnni code dot mismatch");
            }
        }
    }
}
