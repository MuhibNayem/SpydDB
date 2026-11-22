//! Vectorized comparison and aggregation kernels with a portable scalar
//! fallback.
//!
//! Comparison kernels produce one byte per row (`1` for true, `0` for false).
//! Nulls are removed by the caller before a comparison kernel sees the row.
//! Aggregation kernels take the column values and a presence mask (one byte
//! per row, non-zero when the row belongs to the aggregate), so a null or a
//! filtered row is skipped without copying the column.
//!
//! Every public entry point dispatches to the instruction set that the CPU
//! supports and otherwise runs the same loop in portable Rust. The
//! aggregation kernels accumulate in four lanes and combine the lanes in
//! order, and the scalar fallback uses the same four lanes, so a result never
//! depends on the vector width of the machine that computed it.

use crate::expr::CompareOp;

/// Compare signed values, returning one byte per row.
pub(crate) fn compare_i64(values: &[i64], op: CompareOp, constant: i64) -> Vec<u8> {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, all pointers come from the slice,
        // and the tail is handled by the scalar loop.
        return unsafe { compare_i64_avx2(values, op, constant) };
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    if std::arch::is_aarch64_feature_detected!("neon") {
        // SAFETY: the feature is checked, all pointers come from the slice,
        // and the tail is handled by the scalar loop.
        return unsafe { compare_i64_neon(values, op, constant) };
    }
    compare_i64_scalar(values, op, constant)
}

/// Compare unsigned values, returning one byte per row.
pub(crate) fn compare_u64(values: &[u64], op: CompareOp, constant: u64) -> Vec<u8> {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, all pointers come from the slice,
        // and the tail is handled by the scalar loop.
        return unsafe { compare_u64_avx2(values, op, constant) };
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    if std::arch::is_aarch64_feature_detected!("neon") {
        // SAFETY: the feature is checked, all pointers come from the slice,
        // and the tail is handled by the scalar loop.
        return unsafe { compare_u64_neon(values, op, constant) };
    }
    compare_u64_scalar(values, op, constant)
}

pub(crate) fn compare_f64(values: &[f64], op: CompareOp, constant: f64) -> Vec<u8> {
    if values.iter().any(|value| value.is_nan()) || constant.is_nan() {
        return compare_f64_scalar(values, op, constant);
    }
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, all pointers come from the slice,
        // and the tail is handled by the scalar loop.
        return unsafe { compare_f64_avx2(values, op, constant) };
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    if std::arch::is_aarch64_feature_detected!("neon") {
        // SAFETY: the feature is checked, all pointers come from the slice,
        // and the tail is handled by the scalar loop.
        return unsafe { compare_f64_neon(values, op, constant) };
    }
    compare_f64_scalar(values, op, constant)
}

pub(crate) fn compare_i64_scalar(values: &[i64], op: CompareOp, constant: i64) -> Vec<u8> {
    values
        .iter()
        .map(|value| u8::from(op.holds(value.cmp(&constant))))
        .collect()
}

pub(crate) fn compare_u64_scalar(values: &[u64], op: CompareOp, constant: u64) -> Vec<u8> {
    values
        .iter()
        .map(|value| u8::from(op.holds(value.cmp(&constant))))
        .collect()
}

pub(crate) fn compare_f64_scalar(values: &[f64], op: CompareOp, constant: f64) -> Vec<u8> {
    values
        .iter()
        .map(|value| u8::from(op.holds(crate::types::compare_floats(*value, constant))))
        .collect()
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn compare_i64_avx2(values: &[i64], op: CompareOp, constant: i64) -> Vec<u8> {
    use std::arch::x86_64::*;
    let mut out = Vec::with_capacity(values.len());
    let vector = _mm256_set1_epi64x(constant);
    let chunks = values.len() / 4;
    for index in 0..chunks {
        let base = index * 4;
        let loaded = unsafe { _mm256_loadu_si256(values.as_ptr().add(base).cast()) };
        let mask = unsafe { compare_i64_mask(loaded, vector, op) };
        let bits = _mm256_movemask_pd(_mm256_castsi256_pd(mask)) as u32;
        for lane in 0..4 {
            out.push(((bits >> lane) & 1) as u8);
        }
    }
    for value in &values[chunks * 4..] {
        out.push(u8::from(op.holds(value.cmp(&constant))));
    }
    out
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn compare_u64_avx2(values: &[u64], op: CompareOp, constant: u64) -> Vec<u8> {
    use std::arch::x86_64::*;
    let mut out = Vec::with_capacity(values.len());
    let sign = _mm256_set1_epi64x(i64::MIN);
    let vector = _mm256_xor_si256(_mm256_set1_epi64x(constant as i64), sign);
    let chunks = values.len() / 4;
    for index in 0..chunks {
        let base = index * 4;
        let loaded =
            unsafe { _mm256_xor_si256(_mm256_loadu_si256(values.as_ptr().add(base).cast()), sign) };
        let mask = unsafe { compare_i64_mask(loaded, vector, op) };
        let bits = _mm256_movemask_pd(_mm256_castsi256_pd(mask)) as u32;
        for lane in 0..4 {
            out.push(((bits >> lane) & 1) as u8);
        }
    }
    for value in &values[chunks * 4..] {
        out.push(u8::from(op.holds(value.cmp(&constant))));
    }
    out
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn compare_f64_avx2(values: &[f64], op: CompareOp, constant: f64) -> Vec<u8> {
    use std::arch::x86_64::*;
    let mut out = Vec::with_capacity(values.len());
    let vector = _mm256_set1_pd(constant);
    let chunks = values.len() / 4;
    for index in 0..chunks {
        let base = index * 4;
        let loaded = unsafe { _mm256_loadu_pd(values.as_ptr().add(base)) };
        let mask = match op {
            CompareOp::Equal => _mm256_cmp_pd(loaded, vector, _CMP_EQ_OQ),
            CompareOp::NotEqual => _mm256_cmp_pd(loaded, vector, _CMP_NEQ_OQ),
            CompareOp::Less => _mm256_cmp_pd(loaded, vector, _CMP_LT_OQ),
            CompareOp::LessEqual => _mm256_cmp_pd(loaded, vector, _CMP_LE_OQ),
            CompareOp::Greater => _mm256_cmp_pd(loaded, vector, _CMP_GT_OQ),
            CompareOp::GreaterEqual => _mm256_cmp_pd(loaded, vector, _CMP_GE_OQ),
        };
        let bits = _mm256_movemask_pd(mask) as u32;
        for lane in 0..4 {
            out.push(((bits >> lane) & 1) as u8);
        }
    }
    for value in &values[chunks * 4..] {
        out.push(match value.partial_cmp(&constant) {
            Some(order) => u8::from(op.holds(order)),
            None => 0,
        });
    }
    out
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn compare_i64_mask(
    values: std::arch::x86_64::__m256i,
    constant: std::arch::x86_64::__m256i,
    op: CompareOp,
) -> std::arch::x86_64::__m256i {
    use std::arch::x86_64::*;
    match op {
        CompareOp::Equal => _mm256_cmpeq_epi64(values, constant),
        CompareOp::NotEqual => {
            let equal = _mm256_cmpeq_epi64(values, constant);
            _mm256_xor_si256(equal, _mm256_set1_epi64x(-1))
        }
        CompareOp::Less => _mm256_cmpgt_epi64(constant, values),
        CompareOp::LessEqual => {
            let greater = _mm256_cmpgt_epi64(values, constant);
            _mm256_xor_si256(greater, _mm256_set1_epi64x(-1))
        }
        CompareOp::Greater => _mm256_cmpgt_epi64(values, constant),
        CompareOp::GreaterEqual => {
            let less = _mm256_cmpgt_epi64(constant, values);
            _mm256_xor_si256(less, _mm256_set1_epi64x(-1))
        }
    }
}

// --------------------------------------------------------------- aarch64 NEON
//
// NEON is part of the AArch64 baseline, but the kernel is still gated at
// compile time (no `neon` target feature, no kernel) and at run time (a CPU
// that does not report NEON keeps the scalar loop), mirroring the AVX2
// dispatch above. The `f64` kernel expects no NaN, exactly like the AVX2 one:
// the public wrapper takes the scalar loop for a NaN constant or column.

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
#[target_feature(enable = "neon")]
unsafe fn compare_i64_neon(values: &[i64], op: CompareOp, constant: i64) -> Vec<u8> {
    use std::arch::aarch64::*;
    let mut out = Vec::with_capacity(values.len());
    let vector = vdupq_n_s64(constant);
    let chunks = values.len() / 2;
    for index in 0..chunks {
        let base = index * 2;
        let loaded = unsafe { vld1q_s64(values.as_ptr().add(base)) };
        let mask = unsafe { compare_i64_neon_mask(loaded, vector, op) };
        let mut lanes = [0u64; 2];
        unsafe { vst1q_u64(lanes.as_mut_ptr(), mask) };
        out.push(u8::from(lanes[0] != 0));
        out.push(u8::from(lanes[1] != 0));
    }
    for value in &values[chunks * 2..] {
        out.push(u8::from(op.holds(value.cmp(&constant))));
    }
    out
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
#[target_feature(enable = "neon")]
unsafe fn compare_u64_neon(values: &[u64], op: CompareOp, constant: u64) -> Vec<u8> {
    use std::arch::aarch64::*;
    let mut out = Vec::with_capacity(values.len());
    let sign = vdupq_n_u64(1 << 63);
    let vector = vreinterpretq_s64_u64(veorq_u64(vdupq_n_u64(constant), sign));
    let chunks = values.len() / 2;
    for index in 0..chunks {
        let base = index * 2;
        let loaded = unsafe { vld1q_u64(values.as_ptr().add(base)) };
        let biased = vreinterpretq_s64_u64(veorq_u64(loaded, sign));
        let mask = unsafe { compare_i64_neon_mask(biased, vector, op) };
        let mut lanes = [0u64; 2];
        unsafe { vst1q_u64(lanes.as_mut_ptr(), mask) };
        out.push(u8::from(lanes[0] != 0));
        out.push(u8::from(lanes[1] != 0));
    }
    for value in &values[chunks * 2..] {
        out.push(u8::from(op.holds(value.cmp(&constant))));
    }
    out
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
#[target_feature(enable = "neon")]
unsafe fn compare_f64_neon(values: &[f64], op: CompareOp, constant: f64) -> Vec<u8> {
    use std::arch::aarch64::*;
    let mut out = Vec::with_capacity(values.len());
    let vector = vdupq_n_f64(constant);
    let chunks = values.len() / 2;
    for index in 0..chunks {
        let base = index * 2;
        let loaded = unsafe { vld1q_f64(values.as_ptr().add(base)) };
        let mask = match op {
            CompareOp::Equal => vceqq_f64(loaded, vector),
            CompareOp::NotEqual => veorq_u64(vceqq_f64(loaded, vector), vdupq_n_u64(u64::MAX)),
            CompareOp::Less => vcltq_f64(loaded, vector),
            CompareOp::LessEqual => vcleq_f64(loaded, vector),
            CompareOp::Greater => vcgtq_f64(loaded, vector),
            CompareOp::GreaterEqual => vcgeq_f64(loaded, vector),
        };
        let mut lanes = [0u64; 2];
        unsafe { vst1q_u64(lanes.as_mut_ptr(), mask) };
        out.push(u8::from(lanes[0] != 0));
        out.push(u8::from(lanes[1] != 0));
    }
    for value in &values[chunks * 2..] {
        out.push(match value.partial_cmp(&constant) {
            Some(order) => u8::from(op.holds(order)),
            None => 0,
        });
    }
    out
}

/// The lane mask of a signed comparison: all ones when the comparison holds.
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
#[target_feature(enable = "neon")]
unsafe fn compare_i64_neon_mask(
    values: std::arch::aarch64::int64x2_t,
    constant: std::arch::aarch64::int64x2_t,
    op: CompareOp,
) -> std::arch::aarch64::uint64x2_t {
    use std::arch::aarch64::*;
    let ones = vdupq_n_u64(u64::MAX);
    match op {
        CompareOp::Equal => vceqq_s64(values, constant),
        CompareOp::NotEqual => veorq_u64(vceqq_s64(values, constant), ones),
        CompareOp::Less => vcgtq_s64(constant, values),
        CompareOp::LessEqual => veorq_u64(vcgtq_s64(values, constant), ones),
        CompareOp::Greater => vcgtq_s64(values, constant),
        CompareOp::GreaterEqual => veorq_u64(vcgtq_s64(constant, values), ones),
    }
}

// -------------------------------------------------------------- aggregation
//
// A kernel reads one typed column and a presence mask. The mask lets a null
// or a row that a filter removed cost one byte instead of a copied value.
// `Sum` names the one case that a kernel cannot decide by itself: an integer
// total that leaves the accumulator, which the caller must recompute exactly.

/// The outcome of a sum kernel.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Sum<T> {
    /// No row was present, so the aggregate has no value.
    Empty,
    /// The sum of the present rows and how many values it added.
    Value { sum: T, count: u64 },
    /// The exact total leaves the kernel accumulator, so the caller must use
    /// its exact accumulator instead.
    Overflow,
}

/// The lane count of every aggregation kernel. The scalar fallback uses the
/// same lanes as AVX2 so that the two always produce the same bits.
const LANES: usize = 4;

/// Sum a signed column.
pub(crate) fn sum_i64(values: &[i64], present: &[u8]) -> Sum<i64> {
    debug_assert_eq!(values.len(), present.len());
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, and both pointers come from slices
        // that are as long as the kernel reads.
        return unsafe { sum_i64_avx2(values, present) };
    }
    sum_i64_scalar(values, present)
}

/// Sum an unsigned column.
pub(crate) fn sum_u64(values: &[u64], present: &[u8]) -> Sum<u64> {
    debug_assert_eq!(values.len(), present.len());
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, and both pointers come from slices
        // that are as long as the kernel reads.
        return unsafe { sum_u64_avx2(values, present) };
    }
    sum_u64_scalar(values, present)
}

/// Sum a finite `f64` column.
pub(crate) fn sum_f64(values: &[f64], present: &[u8]) -> Sum<f64> {
    debug_assert_eq!(values.len(), present.len());
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, and both pointers come from slices
        // that are as long as the kernel reads.
        return unsafe { sum_f64_avx2(values, present) };
    }
    sum_f64_scalar(values, present)
}

/// The smallest present value of a signed column.
pub(crate) fn min_i64(values: &[i64], present: &[u8]) -> Option<i64> {
    debug_assert_eq!(values.len(), present.len());
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, and both pointers come from slices
        // that are as long as the kernel reads.
        return unsafe { min_i64_avx2(values, present) };
    }
    min_i64_scalar(values, present)
}

/// The largest present value of a signed column.
pub(crate) fn max_i64(values: &[i64], present: &[u8]) -> Option<i64> {
    debug_assert_eq!(values.len(), present.len());
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, and both pointers come from slices
        // that are as long as the kernel reads.
        return unsafe { max_i64_avx2(values, present) };
    }
    max_i64_scalar(values, present)
}

/// The smallest present value of an unsigned column.
pub(crate) fn min_u64(values: &[u64], present: &[u8]) -> Option<u64> {
    debug_assert_eq!(values.len(), present.len());
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, and both pointers come from slices
        // that are as long as the kernel reads.
        return unsafe { min_u64_avx2(values, present) };
    }
    min_u64_scalar(values, present)
}

/// The largest present value of an unsigned column.
pub(crate) fn max_u64(values: &[u64], present: &[u8]) -> Option<u64> {
    debug_assert_eq!(values.len(), present.len());
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, and both pointers come from slices
        // that are as long as the kernel reads.
        return unsafe { max_u64_avx2(values, present) };
    }
    max_u64_scalar(values, present)
}

/// The smallest present value of a finite `f64` column.
pub(crate) fn min_f64(values: &[f64], present: &[u8]) -> Option<f64> {
    debug_assert_eq!(values.len(), present.len());
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, and both pointers come from slices
        // that are as long as the kernel reads.
        return unsafe { extreme_f64_avx2(values, present, f64::INFINITY, true) };
    }
    extreme_f64_scalar(values, present, f64::INFINITY, true)
}

/// The largest present value of a finite `f64` column.
pub(crate) fn max_f64(values: &[f64], present: &[u8]) -> Option<f64> {
    debug_assert_eq!(values.len(), present.len());
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, and both pointers come from slices
        // that are as long as the kernel reads.
        return unsafe { extreme_f64_avx2(values, present, f64::NEG_INFINITY, false) };
    }
    extreme_f64_scalar(values, present, f64::NEG_INFINITY, false)
}

/// How many rows of a presence mask are set.
pub(crate) fn count_present(present: &[u8]) -> u64 {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the feature is checked, and the pointer comes from a slice
        // that is as long as the kernel reads.
        return unsafe { count_present_avx2(present) };
    }
    count_present_scalar(present)
}

pub(crate) fn sum_i64_scalar(values: &[i64], present: &[u8]) -> Sum<i64> {
    let mut lanes = [0i64; LANES];
    let mut count = 0u64;
    for (index, value) in values.iter().enumerate() {
        if present[index] == 0 {
            continue;
        }
        let lane = index % LANES;
        let Some(next) = lanes[lane].checked_add(*value) else {
            return Sum::Overflow;
        };
        lanes[lane] = next;
        count += 1;
    }
    total_i64(lanes, count)
}

pub(crate) fn sum_u64_scalar(values: &[u64], present: &[u8]) -> Sum<u64> {
    let mut lanes = [0u64; LANES];
    let mut count = 0u64;
    for (index, value) in values.iter().enumerate() {
        if present[index] == 0 {
            continue;
        }
        let lane = index % LANES;
        let Some(next) = lanes[lane].checked_add(*value) else {
            return Sum::Overflow;
        };
        lanes[lane] = next;
        count += 1;
    }
    total_u64(lanes, count)
}

pub(crate) fn sum_f64_scalar(values: &[f64], present: &[u8]) -> Sum<f64> {
    let mut lanes = [0.0f64; LANES];
    let mut count = 0u64;
    for (index, value) in values.iter().enumerate() {
        // A masked-out row adds the identity so that the lanes see the same
        // additions as the vector kernel, which masks instead of skipping.
        let selected = if present[index] == 0 { 0.0 } else { *value };
        lanes[index % LANES] += selected;
        if present[index] != 0 {
            count += 1;
        }
    }
    total_f64(lanes, count)
}

pub(crate) fn min_i64_scalar(values: &[i64], present: &[u8]) -> Option<i64> {
    extreme_i64_scalar(values, present, i64::MAX, true)
}

pub(crate) fn max_i64_scalar(values: &[i64], present: &[u8]) -> Option<i64> {
    extreme_i64_scalar(values, present, i64::MIN, false)
}

pub(crate) fn min_u64_scalar(values: &[u64], present: &[u8]) -> Option<u64> {
    extreme_u64_scalar(values, present, u64::MAX, true)
}

pub(crate) fn max_u64_scalar(values: &[u64], present: &[u8]) -> Option<u64> {
    extreme_u64_scalar(values, present, 0, false)
}

pub(crate) fn count_present_scalar(present: &[u8]) -> u64 {
    present
        .iter()
        .fold(0u64, |count, byte| count + u64::from(*byte != 0))
}

#[cfg(test)]
pub(crate) fn min_f64_scalar(values: &[f64], present: &[u8]) -> Option<f64> {
    extreme_f64_scalar(values, present, f64::INFINITY, true)
}

#[cfg(test)]
pub(crate) fn max_f64_scalar(values: &[f64], present: &[u8]) -> Option<f64> {
    extreme_f64_scalar(values, present, f64::NEG_INFINITY, false)
}

fn total_i64(lanes: [i64; LANES], count: u64) -> Sum<i64> {
    let mut sum = 0i64;
    for lane in lanes {
        let Some(next) = sum.checked_add(lane) else {
            return Sum::Overflow;
        };
        sum = next;
    }
    finish_sum(sum, count)
}

fn total_u64(lanes: [u64; LANES], count: u64) -> Sum<u64> {
    let mut sum = 0u64;
    for lane in lanes {
        let Some(next) = sum.checked_add(lane) else {
            return Sum::Overflow;
        };
        sum = next;
    }
    finish_sum(sum, count)
}

fn total_f64(lanes: [f64; LANES], count: u64) -> Sum<f64> {
    let mut sum = 0.0;
    for lane in lanes {
        sum += lane;
    }
    finish_sum(sum, count)
}

fn finish_sum<T>(sum: T, count: u64) -> Sum<T> {
    if count == 0 {
        Sum::Empty
    } else {
        Sum::Value { sum, count }
    }
}

fn extreme_i64_scalar(values: &[i64], present: &[u8], identity: i64, minimum: bool) -> Option<i64> {
    let mut lanes = [identity; LANES];
    let mut count = 0u64;
    for (index, value) in values.iter().enumerate() {
        if present[index] == 0 {
            continue;
        }
        let lane = index % LANES;
        let replace = if minimum {
            *value < lanes[lane]
        } else {
            *value > lanes[lane]
        };
        if replace {
            lanes[lane] = *value;
        }
        count += 1;
    }
    if count == 0 {
        return None;
    }
    Some(reduce_i64(lanes, minimum))
}

fn reduce_i64(lanes: [i64; LANES], minimum: bool) -> i64 {
    let mut best = lanes[0];
    for lane in &lanes[1..] {
        let replace = if minimum { *lane < best } else { *lane > best };
        if replace {
            best = *lane;
        }
    }
    best
}

fn extreme_u64_scalar(values: &[u64], present: &[u8], identity: u64, minimum: bool) -> Option<u64> {
    let mut lanes = [identity; LANES];
    let mut count = 0u64;
    for (index, value) in values.iter().enumerate() {
        if present[index] == 0 {
            continue;
        }
        let lane = index % LANES;
        let replace = if minimum {
            *value < lanes[lane]
        } else {
            *value > lanes[lane]
        };
        if replace {
            lanes[lane] = *value;
        }
        count += 1;
    }
    if count == 0 {
        return None;
    }
    let mut best = lanes[0];
    for lane in &lanes[1..] {
        let replace = if minimum { *lane < best } else { *lane > best };
        if replace {
            best = *lane;
        }
    }
    Some(best)
}

fn extreme_f64_scalar(values: &[f64], present: &[u8], identity: f64, minimum: bool) -> Option<f64> {
    let mut lanes = [identity; LANES];
    let mut count = 0u64;
    for (index, value) in values.iter().enumerate() {
        if present[index] == 0 {
            continue;
        }
        let lane = index % LANES;
        let replace = if minimum {
            *value < lanes[lane]
        } else {
            *value > lanes[lane]
        };
        if replace {
            lanes[lane] = *value;
        }
        count += 1;
    }
    if count == 0 {
        return None;
    }
    let mut best = lanes[0];
    for lane in &lanes[1..] {
        let replace = if minimum { *lane < best } else { *lane > best };
        if replace {
            best = *lane;
        }
    }
    Some(best)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn presence_mask(present: &[u8], at: usize) -> std::arch::x86_64::__m256i {
    use std::arch::x86_64::*;
    let lane = |offset: usize| 0i64.wrapping_sub(i64::from(present[at + offset] != 0));
    _mm256_set_epi64x(lane(3), lane(2), lane(1), lane(0))
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sum_i64_avx2(values: &[i64], present: &[u8]) -> Sum<i64> {
    use std::arch::x86_64::*;
    let mut lanes = _mm256_setzero_si256();
    let mut count = 0u64;
    let chunks = values.len() / LANES;
    for index in 0..chunks {
        let base = index * LANES;
        let mask = unsafe { presence_mask(present, base) };
        let bits = _mm256_movemask_pd(_mm256_castsi256_pd(mask)) as u32;
        if bits == 0 {
            continue;
        }
        count += u64::from(bits.count_ones());
        let loaded = unsafe { _mm256_loadu_si256(values.as_ptr().add(base).cast()) };
        let selected = _mm256_and_si256(loaded, mask);
        let next = _mm256_add_epi64(lanes, selected);
        // A signed add overflowed when both operands share a bit that the
        // result does not.
        let crossed = _mm256_and_si256(
            _mm256_xor_si256(lanes, next),
            _mm256_xor_si256(selected, next),
        );
        if _mm256_movemask_pd(_mm256_castsi256_pd(crossed)) != 0 {
            return Sum::Overflow;
        }
        lanes = next;
    }
    let mut totals = [0i64; LANES];
    unsafe { _mm256_storeu_si256(totals.as_mut_ptr().cast(), lanes) };
    for (index, value) in values.iter().enumerate().skip(chunks * LANES) {
        if present[index] == 0 {
            continue;
        }
        let lane = index % LANES;
        let Some(next) = totals[lane].checked_add(*value) else {
            return Sum::Overflow;
        };
        totals[lane] = next;
        count += 1;
    }
    total_i64(totals, count)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sum_u64_avx2(values: &[u64], present: &[u8]) -> Sum<u64> {
    use std::arch::x86_64::*;
    let sign = _mm256_set1_epi64x(i64::MIN);
    let mut lanes = _mm256_setzero_si256();
    let mut count = 0u64;
    let chunks = values.len() / LANES;
    for index in 0..chunks {
        let base = index * LANES;
        let mask = unsafe { presence_mask(present, base) };
        let bits = _mm256_movemask_pd(_mm256_castsi256_pd(mask)) as u32;
        if bits == 0 {
            continue;
        }
        count += u64::from(bits.count_ones());
        let loaded = unsafe { _mm256_loadu_si256(values.as_ptr().add(base).cast()) };
        let selected = _mm256_and_si256(loaded, mask);
        let next = _mm256_add_epi64(lanes, selected);
        // An unsigned add overflowed when the result fell below an operand.
        let below = _mm256_cmpgt_epi64(
            _mm256_xor_si256(selected, sign),
            _mm256_xor_si256(next, sign),
        );
        if _mm256_movemask_pd(_mm256_castsi256_pd(below)) != 0 {
            return Sum::Overflow;
        }
        lanes = next;
    }
    let mut totals = [0u64; LANES];
    unsafe { _mm256_storeu_si256(totals.as_mut_ptr().cast(), lanes) };
    for (index, value) in values.iter().enumerate().skip(chunks * LANES) {
        if present[index] == 0 {
            continue;
        }
        let lane = index % LANES;
        let Some(next) = totals[lane].checked_add(*value) else {
            return Sum::Overflow;
        };
        totals[lane] = next;
        count += 1;
    }
    total_u64(totals, count)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sum_f64_avx2(values: &[f64], present: &[u8]) -> Sum<f64> {
    use std::arch::x86_64::*;
    let mut lanes = _mm256_setzero_pd();
    let mut count = 0u64;
    let chunks = values.len() / LANES;
    for index in 0..chunks {
        let base = index * LANES;
        let mask = unsafe { presence_mask(present, base) };
        count += u64::from((_mm256_movemask_pd(_mm256_castsi256_pd(mask)) as u32).count_ones());
        let loaded = unsafe { _mm256_loadu_pd(values.as_ptr().add(base)) };
        let selected = _mm256_and_pd(loaded, _mm256_castsi256_pd(mask));
        lanes = _mm256_add_pd(lanes, selected);
    }
    let mut totals = [0.0f64; LANES];
    unsafe { _mm256_storeu_pd(totals.as_mut_ptr(), lanes) };
    for (index, value) in values.iter().enumerate().skip(chunks * LANES) {
        let selected = if present[index] == 0 { 0.0 } else { *value };
        totals[index % LANES] += selected;
        if present[index] != 0 {
            count += 1;
        }
    }
    total_f64(totals, count)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn min_i64_avx2(values: &[i64], present: &[u8]) -> Option<i64> {
    unsafe { extreme_i64_avx2(values, present, i64::MAX, true) }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn max_i64_avx2(values: &[i64], present: &[u8]) -> Option<i64> {
    unsafe { extreme_i64_avx2(values, present, i64::MIN, false) }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn extreme_i64_avx2(
    values: &[i64],
    present: &[u8],
    identity: i64,
    minimum: bool,
) -> Option<i64> {
    use std::arch::x86_64::*;
    let identity_vector = _mm256_set1_epi64x(identity);
    let mut lanes = identity_vector;
    let mut count = 0u64;
    let chunks = values.len() / LANES;
    for index in 0..chunks {
        let base = index * LANES;
        let mask = unsafe { presence_mask(present, base) };
        let bits = _mm256_movemask_pd(_mm256_castsi256_pd(mask)) as u32;
        if bits == 0 {
            continue;
        }
        count += u64::from(bits.count_ones());
        let loaded = unsafe { _mm256_loadu_si256(values.as_ptr().add(base).cast()) };
        let selected = _mm256_blendv_epi8(identity_vector, loaded, mask);
        let take = if minimum {
            _mm256_cmpgt_epi64(lanes, selected)
        } else {
            _mm256_cmpgt_epi64(selected, lanes)
        };
        lanes = _mm256_blendv_epi8(lanes, selected, take);
    }
    let mut totals = [identity; LANES];
    unsafe { _mm256_storeu_si256(totals.as_mut_ptr().cast(), lanes) };
    for (index, value) in values.iter().enumerate().skip(chunks * LANES) {
        if present[index] == 0 {
            continue;
        }
        let lane = index % LANES;
        let replace = if minimum {
            *value < totals[lane]
        } else {
            *value > totals[lane]
        };
        if replace {
            totals[lane] = *value;
        }
        count += 1;
    }
    if count == 0 {
        return None;
    }
    Some(reduce_i64(totals, minimum))
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn min_u64_avx2(values: &[u64], present: &[u8]) -> Option<u64> {
    unsafe { extreme_u64_avx2(values, present, true) }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn max_u64_avx2(values: &[u64], present: &[u8]) -> Option<u64> {
    unsafe { extreme_u64_avx2(values, present, false) }
}

/// Signed comparison of unsigned lanes: every lane is biased by the sign bit
/// and unbias'ed before it leaves the kernel.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn extreme_u64_avx2(values: &[u64], present: &[u8], minimum: bool) -> Option<u64> {
    use std::arch::x86_64::*;
    let sign = _mm256_set1_epi64x(i64::MIN);
    let identity = if minimum { i64::MAX } else { i64::MIN };
    let identity_vector = _mm256_set1_epi64x(identity);
    let mut lanes = identity_vector;
    let mut count = 0u64;
    let chunks = values.len() / LANES;
    for index in 0..chunks {
        let base = index * LANES;
        let mask = unsafe { presence_mask(present, base) };
        let bits = _mm256_movemask_pd(_mm256_castsi256_pd(mask)) as u32;
        if bits == 0 {
            continue;
        }
        count += u64::from(bits.count_ones());
        let loaded = unsafe { _mm256_loadu_si256(values.as_ptr().add(base).cast()) };
        let biased = _mm256_xor_si256(loaded, sign);
        let selected = _mm256_blendv_epi8(identity_vector, biased, mask);
        let take = if minimum {
            _mm256_cmpgt_epi64(lanes, selected)
        } else {
            _mm256_cmpgt_epi64(selected, lanes)
        };
        lanes = _mm256_blendv_epi8(lanes, selected, take);
    }
    let mut biased = [identity; LANES];
    unsafe { _mm256_storeu_si256(biased.as_mut_ptr().cast(), lanes) };
    let mut totals = [0u64; LANES];
    for (slot, lane) in biased.iter().enumerate() {
        totals[slot] = (*lane as u64) ^ (1 << 63);
    }
    for (index, value) in values.iter().enumerate().skip(chunks * LANES) {
        if present[index] == 0 {
            continue;
        }
        let lane = index % LANES;
        let replace = if minimum {
            *value < totals[lane]
        } else {
            *value > totals[lane]
        };
        if replace {
            totals[lane] = *value;
        }
        count += 1;
    }
    if count == 0 {
        return None;
    }
    let mut best = totals[0];
    for lane in &totals[1..] {
        let replace = if minimum { *lane < best } else { *lane > best };
        if replace {
            best = *lane;
        }
    }
    Some(best)
}

#[cfg(all(test, target_arch = "x86_64"))]
#[target_feature(enable = "avx2")]
unsafe fn min_f64_avx2(values: &[f64], present: &[u8]) -> Option<f64> {
    unsafe { extreme_f64_avx2(values, present, f64::INFINITY, true) }
}

#[cfg(all(test, target_arch = "x86_64"))]
#[target_feature(enable = "avx2")]
unsafe fn max_f64_avx2(values: &[f64], present: &[u8]) -> Option<f64> {
    unsafe { extreme_f64_avx2(values, present, f64::NEG_INFINITY, false) }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn extreme_f64_avx2(
    values: &[f64],
    present: &[u8],
    identity: f64,
    minimum: bool,
) -> Option<f64> {
    use std::arch::x86_64::*;
    let identity_vector = _mm256_set1_pd(identity);
    let mut lanes = identity_vector;
    let mut count = 0u64;
    let chunks = values.len() / LANES;
    for index in 0..chunks {
        let base = index * LANES;
        let mask = unsafe { presence_mask(present, base) };
        let bits = _mm256_movemask_pd(_mm256_castsi256_pd(mask)) as u32;
        if bits == 0 {
            continue;
        }
        count += u64::from(bits.count_ones());
        let loaded = unsafe { _mm256_loadu_pd(values.as_ptr().add(base)) };
        let selected = _mm256_blendv_pd(identity_vector, loaded, _mm256_castsi256_pd(mask));
        let take = if minimum {
            _mm256_cmp_pd(selected, lanes, _CMP_LT_OQ)
        } else {
            _mm256_cmp_pd(selected, lanes, _CMP_GT_OQ)
        };
        lanes = _mm256_blendv_pd(lanes, selected, take);
    }
    let mut totals = [identity; LANES];
    unsafe { _mm256_storeu_pd(totals.as_mut_ptr(), lanes) };
    for (index, value) in values.iter().enumerate().skip(chunks * LANES) {
        if present[index] == 0 {
            continue;
        }
        let lane = index % LANES;
        let replace = if minimum {
            *value < totals[lane]
        } else {
            *value > totals[lane]
        };
        if replace {
            totals[lane] = *value;
        }
        count += 1;
    }
    if count == 0 {
        return None;
    }
    let mut best = totals[0];
    for lane in &totals[1..] {
        let replace = if minimum { *lane < best } else { *lane > best };
        if replace {
            best = *lane;
        }
    }
    Some(best)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn count_present_avx2(present: &[u8]) -> u64 {
    use std::arch::x86_64::*;
    let ones = _mm256_set1_epi8(1);
    let zero = _mm256_setzero_si256();
    let mut lanes = zero;
    let chunks = present.len() / 32;
    for index in 0..chunks {
        let base = index * 32;
        let loaded = unsafe { _mm256_loadu_si256(present.as_ptr().add(base).cast()) };
        // Any non-zero byte counts as one, which is also what the scalar loop
        // does for a mask that is not made of 0 and 1.
        let normalized = _mm256_min_epu8(loaded, ones);
        lanes = _mm256_add_epi64(lanes, _mm256_sad_epu8(normalized, zero));
    }
    let mut totals = [0u64; LANES];
    unsafe { _mm256_storeu_si256(totals.as_mut_ptr().cast(), lanes) };
    let mut count = 0u64;
    for total in totals {
        count += total;
    }
    for byte in &present[chunks * 32..] {
        if *byte != 0 {
            count += 1;
        }
    }
    count
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPS: [CompareOp; 6] = [
        CompareOp::Equal,
        CompareOp::NotEqual,
        CompareOp::Less,
        CompareOp::LessEqual,
        CompareOp::Greater,
        CompareOp::GreaterEqual,
    ];

    #[test]
    fn signed_kernels_match_the_scalar_loop() {
        let values: Vec<i64> = (-40..=40).collect();
        for op in OPS {
            for constant in [-40, -1, 0, 1, 40, 100] {
                assert_eq!(
                    compare_i64(&values, op, constant),
                    compare_i64_scalar(&values, op, constant),
                    "{op:?} {constant}"
                );
            }
        }
    }

    #[test]
    fn unsigned_kernels_match_the_scalar_loop() {
        let values: Vec<u64> = (0..=40).chain([u64::MAX - 2, u64::MAX]).collect();
        for op in OPS {
            for constant in [0, 1, 20, 40, u64::MAX - 1, u64::MAX] {
                assert_eq!(
                    compare_u64(&values, op, constant),
                    compare_u64_scalar(&values, op, constant),
                    "{op:?} {constant}"
                );
            }
        }
    }

    #[test]
    fn float_kernels_match_the_scalar_loop() {
        let values = [
            -40.0,
            -1.0,
            -0.0,
            0.0,
            1.0,
            40.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        for op in OPS {
            for constant in [-40.0, -1.0, 0.0, 1.0, 40.0, f64::NAN] {
                assert_eq!(
                    compare_f64(&values, op, constant),
                    compare_f64_scalar(&values, op, constant),
                    "{op:?} {constant}"
                );
            }
        }
    }

    #[test]
    fn a_short_tail_is_compared() {
        for length in 0..9 {
            let values: Vec<i64> = (0..length).map(|value| value as i64).collect();
            assert_eq!(
                compare_i64(&values, CompareOp::GreaterEqual, 3),
                compare_i64_scalar(&values, CompareOp::GreaterEqual, 3)
            );
        }
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    #[test]
    fn neon_comparison_kernels_match_the_scalar_loop() {
        if !std::arch::is_aarch64_feature_detected!("neon") {
            return;
        }
        for length in 0..=9 {
            let signed: Vec<i64> = (0..length).map(|value| value as i64 * 3 - 7).collect();
            let unsigned: Vec<u64> = (0..length)
                .map(|value| value as u64 * 5 + (u64::MAX - 2) * u64::from(value == 2))
                .collect();
            let average = length as f64 / 2.0;
            let floats: Vec<f64> = (0..length).map(|value| value as f64 - average).collect();
            for op in OPS {
                for constant in [-7, -1, 0, 1, 5, 100] {
                    // SAFETY: the CPU reports NEON, which is the feature the
                    // kernel is gated on, and the slices are read only.
                    let accelerated = unsafe { compare_i64_neon(&signed, op, constant) };
                    assert_eq!(
                        accelerated,
                        compare_i64_scalar(&signed, op, constant),
                        "signed {op:?} {constant} {length}"
                    );
                }
                for constant in [0, 1, 9, u64::MAX - 1, u64::MAX] {
                    // SAFETY: as above; the unsigned kernel compares the same
                    // slice through a sign-bit bias.
                    let accelerated = unsafe { compare_u64_neon(&unsigned, op, constant) };
                    assert_eq!(
                        accelerated,
                        compare_u64_scalar(&unsigned, op, constant),
                        "unsigned {op:?} {constant} {length}"
                    );
                }
                for constant in [-3.0, -0.5, 0.0, 1.5, 100.0, f64::INFINITY] {
                    // SAFETY: as above, and every value is finite so the
                    // kernel keeps the same three-valued answer as the scalar
                    // loop that the public wrapper would use.
                    let accelerated = unsafe { compare_f64_neon(&floats, op, constant) };
                    assert_eq!(
                        accelerated,
                        compare_f64_scalar(&floats, op, constant),
                        "float {op:?} {constant} {length}"
                    );
                }
            }
        }
    }

    fn presence(length: usize, absent: &[usize]) -> Vec<u8> {
        let mut present = vec![1u8; length];
        for index in absent {
            if *index < length {
                present[*index] = 0;
            }
        }
        present
    }

    fn patterns(length: usize) -> Vec<Vec<u8>> {
        let mut patterns = vec![vec![1u8; length], vec![0u8; length]];
        patterns.push(presence(length, &[0]));
        patterns.push(presence(length, &[length.saturating_sub(1)]));
        patterns.push((0..length).map(|index| u8::from(index % 3 != 0)).collect());
        patterns
    }

    fn signed_values(length: usize) -> Vec<i64> {
        (0..length)
            .map(|index| match index % 8 {
                0 => i64::MIN,
                1 => -1_000,
                2 => -1,
                3 => 0,
                4 => 1,
                5 => 7,
                6 => 1_000,
                _ => i64::MAX,
            })
            .collect()
    }

    fn unsigned_values(length: usize) -> Vec<u64> {
        (0..length)
            .map(|index| match index % 6 {
                0 => 0,
                1 => 1,
                2 => u64::MAX / 2,
                3 => u64::MAX - 1,
                4 => u64::MAX,
                _ => 42,
            })
            .collect()
    }

    fn float_values(length: usize) -> Vec<f64> {
        (0..length)
            .map(|index| match index % 7 {
                0 => -0.0,
                1 => 0.0,
                2 => -2.5,
                3 => 0.5,
                4 => 1.0,
                5 => 1e300,
                _ => -1e-300,
            })
            .collect()
    }

    #[test]
    fn aggregation_kernels_match_the_scalar_loop() {
        for length in 0..=21 {
            let signed = signed_values(length);
            let unsigned = unsigned_values(length);
            let floats = float_values(length);
            for present in patterns(length) {
                assert_eq!(
                    sum_i64(&signed, &present),
                    sum_i64_scalar(&signed, &present),
                    "sum i64 {length} {present:?}"
                );
                assert_eq!(
                    sum_u64(&unsigned, &present),
                    sum_u64_scalar(&unsigned, &present),
                    "sum u64 {length} {present:?}"
                );
                assert_eq!(
                    sum_f64(&floats, &present),
                    sum_f64_scalar(&floats, &present),
                    "sum f64 {length} {present:?}"
                );
                assert_eq!(
                    min_i64(&signed, &present),
                    min_i64_scalar(&signed, &present),
                    "min i64 {length} {present:?}"
                );
                assert_eq!(
                    max_i64(&signed, &present),
                    max_i64_scalar(&signed, &present),
                    "max i64 {length} {present:?}"
                );
                assert_eq!(
                    min_u64(&unsigned, &present),
                    min_u64_scalar(&unsigned, &present),
                    "min u64 {length} {present:?}"
                );
                assert_eq!(
                    max_u64(&unsigned, &present),
                    max_u64_scalar(&unsigned, &present),
                    "max u64 {length} {present:?}"
                );
                assert_eq!(
                    min_f64(&floats, &present),
                    min_f64_scalar(&floats, &present),
                    "min f64 {length} {present:?}"
                );
                assert_eq!(
                    max_f64(&floats, &present),
                    max_f64_scalar(&floats, &present),
                    "max f64 {length} {present:?}"
                );
                assert_eq!(
                    count_present(&present),
                    count_present_scalar(&present),
                    "count {length} {present:?}"
                );
            }
        }
    }

    #[test]
    fn an_empty_or_absent_column_has_no_aggregate() {
        assert_eq!(sum_i64(&[], &[]), Sum::Empty);
        assert_eq!(sum_u64(&[], &[]), Sum::Empty);
        assert_eq!(sum_f64(&[], &[]), Sum::Empty);
        assert_eq!(min_i64(&[], &[]), None);
        assert_eq!(max_f64(&[], &[]), None);
        assert_eq!(count_present(&[]), 0);
        let values = [1i64, 2, 3];
        let absent = [0u8; 3];
        assert_eq!(sum_i64(&values, &absent), Sum::Empty);
        assert_eq!(min_i64(&values, &absent), None);
        assert_eq!(count_present(&absent), 0);
    }

    #[test]
    fn an_integer_sum_reports_overflow_instead_of_wrapping() {
        let values = [i64::MAX, 0, 0, 0, 1];
        let present = [1u8; 5];
        assert_eq!(sum_i64(&values, &present), Sum::Overflow);
        assert_eq!(sum_i64_scalar(&values, &present), Sum::Overflow);
        let values = [u64::MAX, 0, 0, 0, 1];
        assert_eq!(sum_u64(&values, &present), Sum::Overflow);
        assert_eq!(sum_u64_scalar(&values, &present), Sum::Overflow);
    }

    #[test]
    fn an_integer_sum_is_exact_across_a_wide_value_range() {
        let values = [i64::MIN, 1, i64::MAX, -1, 0];
        let present = [1u8; 5];
        assert_eq!(sum_i64(&values, &present), Sum::Value { sum: -1, count: 5 });
        let values = [0u64, 1, u64::MAX - 2, 1];
        assert_eq!(
            sum_u64(&values, &[1; 4]),
            Sum::Value {
                sum: u64::MAX,
                count: 4
            }
        );
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn avx2_aggregation_kernels_match_the_scalar_loop() {
        if !std::arch::is_x86_feature_detected!("avx2") {
            return;
        }
        for length in 0..=21 {
            let signed = signed_values(length);
            let unsigned = unsigned_values(length);
            let floats = float_values(length);
            for present in patterns(length) {
                // SAFETY: the CPU reports AVX2, which is the feature every
                // kernel is gated on, and the slices are read only.
                unsafe {
                    assert_eq!(
                        sum_i64_avx2(&signed, &present),
                        sum_i64_scalar(&signed, &present)
                    );
                    assert_eq!(
                        sum_u64_avx2(&unsigned, &present),
                        sum_u64_scalar(&unsigned, &present)
                    );
                    assert_eq!(
                        sum_f64_avx2(&floats, &present),
                        sum_f64_scalar(&floats, &present)
                    );
                    assert_eq!(
                        min_i64_avx2(&signed, &present),
                        min_i64_scalar(&signed, &present)
                    );
                    assert_eq!(
                        max_i64_avx2(&signed, &present),
                        max_i64_scalar(&signed, &present)
                    );
                    assert_eq!(
                        min_u64_avx2(&unsigned, &present),
                        min_u64_scalar(&unsigned, &present)
                    );
                    assert_eq!(
                        max_u64_avx2(&unsigned, &present),
                        max_u64_scalar(&unsigned, &present)
                    );
                    assert_eq!(
                        min_f64_avx2(&floats, &present),
                        min_f64_scalar(&floats, &present)
                    );
                    assert_eq!(
                        max_f64_avx2(&floats, &present),
                        max_f64_scalar(&floats, &present)
                    );
                    assert_eq!(count_present_avx2(&present), count_present_scalar(&present));
                }
            }
        }
    }
}
