pub mod distance;
pub mod distance_avx;
pub mod distance_avx512;
pub mod distance_neon;
pub mod distance_sse;
pub mod types;

#[cfg(all(
    target_feature = "avx512f",
    target_feature = "avx512dq",
    target_feature = "avx512bw",
    target_feature = "avx512vl",
    target_feature = "fma"
))]
pub use distance_avx512::*;

#[cfg(all(target_feature = "avx", target_feature = "fma"))]
pub use distance_avx::*;

#[cfg(target_feature = "neon")]
pub use distance_neon::*;

#[cfg(all(target_feature = "sse", not(target_feature = "avx")))]
pub use distance_sse::*;
pub use types::*;

pub fn normalize(vector: &[f32]) -> Vec<f32> {
    let squared_norm = vector.iter().map(|x| x * x).sum::<f32>();
    // Keep the existing fast path when neither overflow nor the accumulated
    // rounding of subnormal squares can significantly affect the result.
    if squared_norm.is_finite() && squared_norm >= f32::MIN_POSITIVE * vector.len() as f32 {
        let norm = squared_norm.sqrt();
        return vector.iter().map(|x| x / (norm + 1e-32)).collect();
    }

    // Accumulate in f64 so squaring any finite f32 cannot overflow or underflow.
    let norm = vector
        .iter()
        .map(|&x| {
            let x = f64::from(x);
            x * x
        })
        .sum::<f64>()
        .sqrt();
    if norm == 0.0 {
        return vector.to_vec();
    }
    vector
        .iter()
        .map(|&x| (f64::from(x) / norm) as f32)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::normalize;

    fn assert_normalized(input: &[f32], expected: &[f32]) {
        let normalized = normalize(input);
        assert_eq!(normalized.len(), expected.len());
        for (&actual, &expected) in normalized.iter().zip(expected) {
            assert!(
                (actual - expected).abs() < 1e-6,
                "normalizing {input:?}: expected {expected}, got {actual}"
            );
        }
    }

    #[test]
    fn normalize_large_finite_vectors() {
        for scale in [1.5e19, 3e19, 1e20, f32::MAX] {
            assert_normalized(&[scale, 0.0, 0.0, 0.0], &[1.0, 0.0, 0.0, 0.0]);
            assert_normalized(&[-scale, 0.0], &[-1.0, 0.0]);
        }
    }

    #[test]
    fn normalize_preserves_cosine_distances_for_large_queries() {
        let query = normalize(&[1e20, 0.0, 0.0, 0.0]);
        let cosine = super::DistanceFunction::Cosine;
        assert!((cosine.distance(&query, &[1.0, 0.0, 0.0, 0.0])).abs() < 1e-6);
        assert!((cosine.distance(&query, &[-1.0, 0.0, 0.0, 0.0]) - 2.0).abs() < 1e-6);
    }

    #[test]
    fn normalize_when_norm_exceeds_f32_range() {
        let component = 0.5_f32.sqrt();
        assert_normalized(&[f32::MAX, -f32::MAX], &[component, -component]);
    }

    #[test]
    fn normalize_small_finite_vectors() {
        for scale in [1e-20, 1e-26, 1e-35] {
            assert_normalized(&[3.0 * scale, -4.0 * scale], &[0.6, -0.8]);
        }
    }

    #[test]
    fn normalize_subnormal_vectors() {
        let smallest = f32::from_bits(1);
        let component = 0.5_f32.sqrt();
        assert_normalized(&[smallest, -smallest], &[component, -component]);
    }

    #[test]
    fn normalize_ordinary_vectors() {
        assert_normalized(&[3.0, -4.0], &[0.6, -0.8]);
        assert_normalized(&[1.0, 0.0], &[1.0, 0.0]);
    }

    #[test]
    fn normalize_zero_and_empty_vectors() {
        assert_eq!(normalize(&[0.0, 0.0]), vec![0.0, 0.0]);
        assert!(normalize(&[]).is_empty());
    }
}
