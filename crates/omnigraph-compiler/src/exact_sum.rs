//! The exact total of `sum` and `avg` (the query language RFC, section 2): a float
//! sum is the exact sum of its values, rounded once to `F64`, and a float
//! mean that exact sum divided by the count, rounded once. Either is a
//! function of the bag of values alone: the order rows arrive in, the
//! batches and partitions they arrive in, and how partial totals merge
//! change no bit of the answer. An integer mean divides its exact integer
//! total the same way.
//!
//! [`ExactSum`] holds its total in one of two forms, chosen by what it
//! holds and never by its caller, and both exact:
//!
//! - **A window**, the form every total starts in: a 128-bit integer times
//!   a power of two, inline in 32 bytes with the count. It holds the total
//!   while the values span fewer than about 125 bits, from the lowest bit of
//!   the smallest to the top of the total: values within a few dozen
//!   decades of each other, the common case, over any realistic count.
//! - **A long accumulator** (Kulisch), the window's one-way promotion when
//!   a value or a merged total does not fit it: a fixed-point integer wide
//!   enough for every finite `f64` and every sum of 2^64 of them, as 32-bit
//!   digits in seventy `i64` limbs (560 bytes, on the heap), so an addition
//!   touches three limbs and carries propagate every 2^30 additions.
//!
//! Merging two totals is exact in every pairing of the forms, so merging
//! partial totals is associative and commutative. Rounding happens once,
//! when the total is read, by one function ([`round`]) both forms feed
//! their digits to.

/// Each digit holds 32 bits.
const DIGIT: u32 = 32;
/// Bit 0 of the long accumulator weighs 2^-1074, the least subnormal.
const BIAS: i32 = 1074;
/// Bits of the long accumulator: the largest finite `f64` reaches bit
/// 2097, and 2^64 of them add 64 bits; the top limb holds the sign.
const LIMBS: usize = 70;
/// Additions between carry propagations: each adds less than 2^32 to a
/// limb, and a normalized limb is below 2^32, so 2^30 of them stay inside
/// an `i64`.
const PENDING: u32 = 1 << 30;
/// Zero digits a window's quotient keeps below the window: enough that its
/// round bit is always among them (the quotient's top is at most 64 bits
/// below the window's lowest bit, and 54 bits below that are kept).
const WINDOW_FRACTION: usize = 4;

/// Every value added was `-0.0`, so a zero total is `-0.0`, as IEEE 754
/// rounds a sum of negative zeros; any other zero total is `+0.0`.
const NEGATIVE_ZEROS_ONLY: u8 = 1;
/// A value added was not finite.
const NON_FINITE: u8 = 2;

/// The exact sum of a bag of finite floats and integers, and its count.
/// Two accumulators of one total can differ in form and limbs, so equality
/// is of their rounded answers, never derived.
#[derive(Clone)]
pub struct ExactSum {
    count: u64,
    total: Total,
}

#[derive(Clone)]
enum Total {
    /// `window * 2^scale`, the window an `i128` kept as two words so the
    /// form needs no 16-byte alignment.
    Window {
        window: [u64; 2],
        scale: i16,
        flags: u8,
    },
    Long(Box<Long>),
}

/// The long accumulator: `sum(limbs[i] * 2^(32 i)) * 2^-1074`.
#[derive(Clone)]
struct Long {
    limbs: [i64; LIMBS],
    pending: u32,
    flags: u8,
}

impl std::fmt::Debug for ExactSum {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExactSum")
            .field("count", &self.count)
            .field("long", &self.is_long())
            .field("sum", &self.sum())
            .finish()
    }
}

impl Default for ExactSum {
    fn default() -> Self {
        Self::new()
    }
}

/// A total whose rounding is not a finite `f64` (`E3`): its magnitude
/// rounds past the largest finite value, or a value added was not finite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotFinite;

/// A finite nonzero `f64` as `(mantissa, exponent)`, the value
/// `mantissa * 2^exponent`, the mantissa below 2^53.
fn decompose(bits: u64) -> (u64, i32) {
    let exponent = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & ((1 << 52) - 1);
    // A subnormal has no hidden bit and the position of the least normal.
    if exponent == 0 {
        (fraction, -BIAS)
    } else {
        (fraction | (1 << 52), exponent - 1 - BIAS)
    }
}

impl ExactSum {
    pub fn new() -> Self {
        Self {
            count: 0,
            total: Total::Window {
                window: [0, 0],
                scale: 0,
                flags: NEGATIVE_ZEROS_ONLY,
            },
        }
    }

    /// The number of values added.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// Whether the total has been promoted to the long accumulator.
    pub fn is_long(&self) -> bool {
        matches!(self.total, Total::Long(_))
    }

    /// The bytes this total holds outside itself: the long accumulator once
    /// promoted, nothing before.
    pub fn heap_bytes(&self) -> usize {
        match &self.total {
            Total::Window { .. } => 0,
            Total::Long(long) => std::mem::size_of_val(&**long),
        }
    }

    fn flags_mut(&mut self) -> &mut u8 {
        match &mut self.total {
            Total::Window { flags, .. } => flags,
            Total::Long(long) => &mut long.flags,
        }
    }

    fn flags(&self) -> u8 {
        match &self.total {
            Total::Window { flags, .. } => *flags,
            Total::Long(long) => long.flags,
        }
    }

    /// Add one float value.
    #[inline]
    pub fn add(&mut self, value: f64) {
        self.count += 1;
        let bits = value.to_bits();
        if bits != (-0.0_f64).to_bits() {
            *self.flags_mut() &= !NEGATIVE_ZEROS_ONLY;
        }
        if (bits >> 52) & 0x7ff == 0x7ff {
            *self.flags_mut() |= NON_FINITE;
            return;
        }
        if bits << 1 == 0 {
            return;
        }
        let (mantissa, exponent) = decompose(bits);
        let signed = if value < 0.0 {
            -i128::from(mantissa)
        } else {
            i128::from(mantissa)
        };
        self.add_window(signed, exponent);
    }

    /// Add every value of `values`.
    pub fn add_all(&mut self, values: &[f64]) {
        for &value in values {
            self.add(value);
        }
    }

    /// Add one integer value, exactly.
    pub fn add_integer(&mut self, value: i128) {
        self.count += 1;
        *self.flags_mut() &= !NEGATIVE_ZEROS_ONLY;
        if value != 0 {
            self.promote().add_integer(value);
        }
    }

    /// Add `addend * 2^exponent` to the total, promoting it when the window
    /// cannot hold the exact result.
    fn add_window(&mut self, addend: i128, exponent: i32) {
        if let Total::Window {
            window,
            scale,
            flags: _,
        } = &mut self.total
        {
            let current = i128::from_le_bytes(words_to_bytes(*window));
            if let Some((sum, at)) = window_sum(current, i32::from(*scale), addend, exponent) {
                *window = bytes_to_words(sum.to_le_bytes());
                *scale = at as i16;
                return;
            }
        }
        self.promote().add_window(addend, exponent);
    }

    /// The long accumulator, promoting the window into it first: one way.
    fn promote(&mut self) -> &mut Long {
        if let Total::Window {
            window,
            scale,
            flags,
        } = self.total
        {
            let mut long = Long::new(flags);
            long.add_window(
                i128::from_le_bytes(words_to_bytes(window)),
                i32::from(scale),
            );
            self.total = Total::Long(Box::new(long));
        }
        match &mut self.total {
            Total::Long(long) => long,
            Total::Window { .. } => unreachable!("promoted above"),
        }
    }

    /// Add another bag's total and count: the total of the two bags.
    pub fn merge(&mut self, other: &Self) {
        let flags = (self.flags() & other.flags() & NEGATIVE_ZEROS_ONLY)
            | ((self.flags() | other.flags()) & NON_FINITE);
        match &other.total {
            Total::Window { window, scale, .. } => {
                let value = i128::from_le_bytes(words_to_bytes(*window));
                if value != 0 {
                    self.add_window(value, i32::from(*scale));
                }
            }
            Total::Long(long) => self.promote().merge(long),
        }
        self.count += other.count;
        *self.flags_mut() = flags;
    }

    /// The sum rounded once to `F64`; `None` over no values.
    pub fn sum(&self) -> Result<Option<f64>, NotFinite> {
        self.ratio(1)
    }

    /// The mean, the exact sum divided by the count, rounded once to
    /// `F64`; `None` over no values.
    pub fn mean(&self) -> Result<Option<f64>, NotFinite> {
        self.ratio(self.count)
    }

    /// The exact sum divided by `divisor`, rounded once to the nearest
    /// `F64`, ties to even; `None` over no values.
    pub fn ratio(&self, divisor: u64) -> Result<Option<f64>, NotFinite> {
        if self.count == 0 {
            return Ok(None);
        }
        let flags = self.flags();
        if flags & NON_FINITE != 0 {
            return Err(NotFinite);
        }
        let negative_zeros_only = flags & NEGATIVE_ZEROS_ONLY != 0;
        let (negative, digits, base) = match &self.total {
            Total::Window { window, scale, .. } => {
                let value = i128::from_le_bytes(words_to_bytes(*window));
                let magnitude = value.unsigned_abs();
                let mut digits = vec![0_u64; WINDOW_FRACTION];
                digits.extend((0..4).map(|i| ((magnitude >> (32 * i)) & 0xffff_ffff) as u64));
                (
                    value < 0,
                    digits,
                    i32::from(*scale) - (WINDOW_FRACTION as i32) * DIGIT as i32,
                )
            }
            Total::Long(long) => {
                let (negative, digits) = long.digits();
                (negative, digits, -BIAS - DIGIT as i32)
            }
        };
        round(negative, digits, base, divisor, negative_zeros_only).map(Some)
    }

    /// The accumulator as bytes, for a partial total another process or
    /// partition merges ([`ExactSum::from_bytes`]). The first byte names
    /// the form: 0 a window (28 bytes in all), 1 a long accumulator.
    pub fn to_bytes(&self) -> Vec<u8> {
        match &self.total {
            Total::Window {
                window,
                scale,
                flags,
            } => {
                let mut out = Vec::with_capacity(28);
                out.push(0);
                out.extend(self.count.to_le_bytes());
                out.push(*flags);
                out.extend(scale.to_le_bytes());
                out.extend(words_to_bytes(*window));
                out
            }
            Total::Long(long) => {
                let mut long = (**long).clone();
                long.normalize();
                let mut out = Vec::with_capacity(10 + LIMBS * 8);
                out.push(1);
                out.extend(self.count.to_le_bytes());
                out.push(long.flags);
                for limb in long.limbs {
                    out.extend(limb.to_le_bytes());
                }
                out
            }
        }
    }

    /// The accumulator [`ExactSum::to_bytes`] wrote; `None` for bytes it
    /// did not write.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (&form, rest) = bytes.split_first()?;
        let count = u64::from_le_bytes(rest.get(..8)?.try_into().ok()?);
        let flags = *rest.get(8)?;
        if flags & !(NEGATIVE_ZEROS_ONLY | NON_FINITE) != 0 {
            return None;
        }
        let total = match form {
            0 if rest.len() == 27 => Total::Window {
                scale: i16::from_le_bytes(rest[9..11].try_into().ok()?),
                window: bytes_to_words(rest[11..27].try_into().ok()?),
                flags,
            },
            1 if rest.len() == 9 + LIMBS * 8 => {
                let mut long = Long::new(flags);
                for (limb, chunk) in long.limbs.iter_mut().zip(rest[9..].chunks_exact(8)) {
                    *limb = i64::from_le_bytes(chunk.try_into().ok()?);
                }
                Total::Long(Box::new(long))
            }
            _ => return None,
        };
        Some(Self { count, total })
    }
}

fn words_to_bytes(words: [u64; 2]) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&words[0].to_le_bytes());
    bytes[8..].copy_from_slice(&words[1].to_le_bytes());
    bytes
}

fn bytes_to_words(bytes: [u8; 16]) -> [u64; 2] {
    [
        u64::from_le_bytes(bytes[..8].try_into().unwrap()),
        u64::from_le_bytes(bytes[8..].try_into().unwrap()),
    ]
}

/// `current * 2^scale + addend * 2^exponent` as a window and its scale,
/// the lower of the two scales; `None` when the exact sum does not fit an
/// `i128`. A zero window takes the addend's scale.
fn window_sum(current: i128, scale: i32, addend: i128, exponent: i32) -> Option<(i128, i32)> {
    if current == 0 {
        return Some((addend, exponent));
    }
    // Shift the higher-scaled side down to the lower scale, if it fits.
    let shifted = |value: i128, by: i32| -> Option<i128> {
        if value == 0 {
            return Some(0);
        }
        let by = u32::try_from(by).ok()?;
        // One bit of room for the sign, one for the sum's carry.
        (by + 2 <= value.unsigned_abs().leading_zeros()).then(|| value << by)
    };
    let (a, b, at) = if exponent >= scale {
        (current, shifted(addend, exponent - scale)?, scale)
    } else {
        (shifted(current, scale - exponent)?, addend, exponent)
    };
    Some((a.checked_add(b)?, at))
}

impl Long {
    fn new(flags: u8) -> Self {
        Self {
            limbs: [0; LIMBS],
            pending: 0,
            flags,
        }
    }

    /// Add `value * 2^exponent`, the exponent at least -1074.
    fn add_window(&mut self, value: i128, exponent: i32) {
        let magnitude = value.unsigned_abs();
        let position = (exponent + BIAS) as u32;
        self.add_at(magnitude & u128::from(u64::MAX), position, value < 0);
        self.add_at(magnitude >> 64, position + 64, value < 0);
    }

    fn add_integer(&mut self, value: i128) {
        self.add_window(value, 0);
    }

    /// Add `magnitude * 2^(position - BIAS)`, negated when `negative`;
    /// `magnitude` is below 2^64.
    #[inline]
    fn add_at(&mut self, magnitude: u128, position: u32, negative: bool) {
        if magnitude == 0 {
            return;
        }
        if self.pending >= PENDING {
            self.normalize();
        }
        self.pending += 1;
        let limb = (position / DIGIT) as usize;
        let shifted = magnitude << (position % DIGIT);
        let sign = if negative { -1 } else { 1 };
        for (i, part) in [shifted, shifted >> 32, shifted >> 64]
            .into_iter()
            .enumerate()
        {
            let part = (part & 0xffff_ffff) as i64;
            if part != 0 {
                self.limbs[limb + i] += sign * part;
            }
        }
    }

    fn merge(&mut self, other: &Self) {
        let mut other = other.clone();
        other.normalize();
        self.normalize();
        for (limb, part) in self.limbs.iter_mut().zip(other.limbs) {
            *limb += part;
        }
        self.pending = 1;
    }

    /// Propagate carries: every limb but the top in `[0, 2^32)`, the top
    /// holding the sign.
    fn normalize(&mut self) {
        for i in 0..LIMBS - 1 {
            let carry = self.limbs[i] >> DIGIT;
            self.limbs[i] -= carry << DIGIT;
            self.limbs[i + 1] += carry;
        }
        self.pending = 0;
    }

    /// The total's sign and magnitude as 32-bit digits, least significant
    /// first, below one fractional digit: digit `d` weighs
    /// 2^(32 d - BIAS - 32).
    fn digits(&self) -> (bool, Vec<u64>) {
        let mut total = self.clone();
        total.normalize();
        let negative = total.limbs[LIMBS - 1] < 0;
        if negative {
            for limb in &mut total.limbs {
                *limb = -*limb;
            }
            total.normalize();
        }
        let mut digits = Vec::with_capacity(LIMBS + 1);
        digits.push(0_u64);
        digits.extend(total.limbs.iter().map(|&limb| limb as u64));
        (negative, digits)
    }
}

/// The one rounding of a total: the magnitude `digits` (32-bit digits,
/// least significant first, digit `d` weighing 2^(32 d + base)), negated
/// when `negative`, divided by `divisor` and rounded once to the nearest
/// `f64`, ties to even. The digits below the result's round bit must be
/// present (the caller's fractional digits); a quotient's remainder is a
/// sticky bit. A zero is `-0.0` when the total is a nonzero negative below
/// every subnormal, or an exact zero of negative zeros only.
fn round(
    negative: bool,
    mut digits: Vec<u64>,
    base: i32,
    divisor: u64,
    negative_zeros_only: bool,
) -> Result<f64, NotFinite> {
    let mut sticky = false;
    if divisor > 1 {
        let mut remainder = 0_u128;
        for digit in digits.iter_mut().rev() {
            let current = (remainder << DIGIT) | u128::from(*digit);
            *digit = (current / u128::from(divisor)) as u64;
            remainder = current % u128::from(divisor);
        }
        sticky = remainder != 0;
    }
    let Some(top) = digits.iter().rposition(|&d| d != 0) else {
        let zero = if sticky {
            negative
        } else {
            negative_zeros_only
        };
        return Ok(if zero { -0.0 } else { 0.0 });
    };
    let high = (top as i64) * i64::from(DIGIT) + i64::from(63 - digits[top].leading_zeros());
    let subnormal = i64::from(-BIAS - base);
    // The last kept bit: 53 bits below the leading one, never finer than
    // 2^-1074.
    let low = (high - 52).max(subnormal);
    let bit = |i: i64| (digits[(i / i64::from(DIGIT)) as usize] >> (i % i64::from(DIGIT))) & 1 == 1;
    let mut mantissa = 0_u64;
    for i in (low.max(0)..=high).rev() {
        mantissa = (mantissa << 1) | u64::from(bit(i));
    }
    if low < 0 {
        // Every bit is kept: the value is exact, at a finer scale.
        mantissa <<= -low;
    } else if low > 0 {
        let below = low - 1;
        let round = bit(below);
        let index = (below / i64::from(DIGIT)) as usize;
        sticky |= digits[..index].iter().any(|&d| d != 0)
            || digits[index] & ((1 << (below % i64::from(DIGIT))) - 1) != 0;
        if round && (sticky || mantissa & 1 == 1) {
            mantissa += 1;
        }
    }
    let exponent = low + i64::from(base);
    if exponent > 1023 {
        return Err(NotFinite);
    }
    let exponent = exponent as i32;
    let scale = if exponent >= -1022 {
        f64::from_bits(((exponent + 1023) as u64) << 52)
    } else {
        f64::from_bits(1_u64 << (exponent + BIAS))
    };
    // Exact: the mantissa has at most 54 bits only when it is 2^53, and the
    // product is the rounded value, which `f64` holds.
    let magnitude = mantissa as f64 * scale;
    if !magnitude.is_finite() {
        return Err(NotFinite);
    }
    Ok(if negative { -magnitude } else { magnitude })
}

/// Sample deviation of ascending finite values, or null below two values.
/// Subtract a nearby origin before rounding the mean. Scale the differences
/// by a power of two before squaring, without rounding the scaled values.
/// Across zero, zero itself is a safe origin
/// even when the distance between the endpoints overflows.
pub fn sample_stddev(values: &[f64]) -> Result<Option<f64>, NotFinite> {
    let n = values.len();
    if n < 2 {
        return Ok(None);
    }
    let (lo, hi) = (values[0], values[n - 1]);
    if lo == hi {
        return Ok(Some(0.0));
    }
    let (origin, range) = if lo < 0.0 && hi > 0.0 {
        (0.0, hi.max(-lo))
    } else {
        (lo, hi - lo)
    };
    // Retain just the exponent. The largest magnitude is then below two.
    // Use the smallest normal power of two for a subnormal range.
    let scale = f64::from_bits(range.to_bits() & (0x7ff_u64 << 52)).max(f64::MIN_POSITIVE);
    let normalized = || values.iter().map(|x| (x - origin) / scale);
    let mut total = ExactSum::new();
    for x in normalized() {
        total.add(x);
    }
    let mean = total.mean()?.expect("at least two values");
    let mut squares = ExactSum::new();
    for x in normalized() {
        let d = x - mean;
        squares.add(d * d);
    }
    let deviation = scale
        * squares
            .ratio((n - 1) as u64)?
            .expect("at least two values")
            .sqrt();
    if deviation.is_finite() {
        Ok(Some(deviation))
    } else {
        Err(NotFinite)
    }
}

/// Linear interpolation of ascending finite values at a fraction in [0, 1].
/// Across zero the weighted terms have opposite signs and cannot overflow.
pub fn interpolated_percentile(values: &[f64], p: f64) -> Option<f64> {
    let last = values.len().checked_sub(1)?;
    let index = p * last as f64;
    let at = (index.floor() as usize).min(last);
    let fraction = index.fract();
    let lower = values[at];
    if fraction == 0.0 {
        return Some(lower);
    }
    let upper = values[(at + 1).min(last)];
    Some(if lower < 0.0 && upper > 0.0 {
        lower * (1.0 - fraction) + upper * fraction
    } else {
        lower + (upper - lower) * fraction
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn sample_statistics_keep_the_range_and_the_low_bits() {
        use super::{interpolated_percentile, sample_stddev};
        assert_eq!(interpolated_percentile(&[-1e308, 1e308], 0.5), Some(0.0));
        assert_eq!(sample_stddev(&[1e308, 1e308]).unwrap(), Some(0.0));
        assert!(sample_stddev(&[-f64::MAX, f64::MAX]).is_err());
        for (pair, expected) in [
            ([1e-200, 2e-200], 1e-200 * std::f64::consts::FRAC_1_SQRT_2),
            ([1e16, 1e16 + 2.0], std::f64::consts::SQRT_2),
            ([-1e308, 1e308], 1e308 * std::f64::consts::SQRT_2),
        ] {
            let actual = sample_stddev(&pair).unwrap().unwrap();
            assert!((actual / expected - 1.0).abs() <= 2.0 * f64::EPSILON);
        }
    }

    use super::*;

    fn sum_of(values: &[f64]) -> Option<f64> {
        let mut total = ExactSum::new();
        values.iter().for_each(|&v| total.add(v));
        total.sum().unwrap()
    }

    fn mean_of(values: &[f64]) -> Option<f64> {
        let mut total = ExactSum::new();
        values.iter().for_each(|&v| total.add(v));
        total.mean().unwrap()
    }

    /// The exact sum rounded once, whatever order the values come in: the
    /// naive left-to-right sum of `1e16, 1.0, -1e16` is 0 or 1 by order.
    #[test]
    fn a_sum_is_exact_and_rounded_once() {
        for order in [[1e16, 1.0, -1e16], [1.0, 1e16, -1e16], [1e16, -1e16, 1.0]] {
            assert_eq!(sum_of(&order), Some(1.0), "{order:?}");
        }
        assert_eq!(sum_of(&[0.1, 0.2, 0.3]), Some(0.6));
        assert_eq!(sum_of(&[0.1; 10]), Some(1.0));
        // Cancellation far below the leading digits survives.
        assert_eq!(
            sum_of(&[1e308, 1e308, -1e308, -1e308, 5e-324]),
            Some(5e-324)
        );
        // A magnitude that passes `f64::MAX` only on the way is exact.
        assert_eq!(sum_of(&[f64::MAX, f64::MAX, -f64::MAX]), Some(f64::MAX));
        assert_eq!(sum_of(&[]), None);
        assert_eq!(
            sum_of(&[-0.0, -0.0]).map(f64::to_bits),
            Some((-0.0_f64).to_bits())
        );
        assert_eq!(
            sum_of(&[-0.0, 0.0]).map(f64::to_bits),
            Some(0.0_f64.to_bits())
        );
        assert_eq!(
            sum_of(&[1.5, -1.5]).map(f64::to_bits),
            Some(0.0_f64.to_bits())
        );
    }

    /// Ties round to even, once, from the exact value: `2^53 + 1` is a tie
    /// between `2^53` and `2^53 + 2`, and the bit below it decides.
    #[test]
    fn rounding_is_to_nearest_ties_to_even() {
        let big = 2_f64.powi(53);
        assert_eq!(sum_of(&[big, 1.0]), Some(big));
        assert_eq!(sum_of(&[big, 1.0, 2f64.powi(-60)]), Some(big + 2.0));
        assert_eq!(sum_of(&[big + 2.0, 1.0]), Some(big + 4.0));
        assert_eq!(sum_of(&[-big, -1.0]), Some(-big));
    }

    #[test]
    fn an_overflowing_or_non_finite_total_is_refused() {
        let mut total = ExactSum::new();
        total.add(f64::MAX);
        total.add(f64::MAX);
        assert_eq!(total.sum(), Err(NotFinite));
        // Its mean is finite.
        assert_eq!(total.mean(), Ok(Some(f64::MAX)));
        let mut total = ExactSum::new();
        total.add(f64::INFINITY);
        assert_eq!(total.sum(), Err(NotFinite));
    }

    #[test]
    fn a_mean_divides_the_exact_sum_once() {
        assert_eq!(mean_of(&[1e16, 1.0, -1e16]), Some(1.0 / 3.0));
        // The exact mean of the two doubles nearest 0.1 and 0.2 is above
        // the double nearest 0.15.
        assert_eq!(mean_of(&[0.1, 0.2]), Some(0.150_000_000_000_000_02));
        assert_eq!(mean_of(&[f64::MAX, f64::MAX]), Some(f64::MAX));
        // A third of the least subnormal rounds to zero of its sign.
        assert_eq!(
            mean_of(&[-5e-324, 0.0, 0.0]).map(f64::to_bits),
            Some((-0.0_f64).to_bits())
        );
        // Half the least subnormal is a tie, to the even zero.
        assert_eq!(
            mean_of(&[5e-324, 5e-324, 0.0, 0.0]).map(f64::to_bits),
            Some(0.0_f64.to_bits())
        );
        assert_eq!(mean_of(&[5e-324, 5e-324, 5e-324, 0.0]), Some(5e-324));
        // An integer mean divides its exact total once: the f64 of the sum
        // divided by the count would round twice.
        let values = [
            7_800_209_541_717_257_273_i128,
            8_450_268_427_494_381_941,
            5_534_025_776_941_066_067,
        ];
        let mut total = ExactSum::new();
        values.iter().for_each(|&v| total.add_integer(v));
        let twice = values.iter().sum::<i128>() as f64 / 3.0;
        assert_eq!(total.mean(), Ok(Some(7.261_501_248_717_568e18)));
        assert_ne!(total.mean(), Ok(Some(twice)));
    }

    /// Against an independent exact sum: values `k * 2^-20` with `|k| <
    /// 2^52` sum exactly as integers, and `i128 as f64` rounds once, so the
    /// scaled integer total is the answer; every order gives it.
    #[test]
    fn a_sum_matches_an_exact_integer_oracle_in_every_order() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..200 {
            let len = (next() % 64) as usize + 1;
            let ks: Vec<i64> = (0..len)
                .map(|_| (next() >> 12) as i64 - (1 << 51))
                .collect();
            let scale = 2_f64.powi(-20);
            let oracle = ks.iter().map(|&k| i128::from(k)).sum::<i128>() as f64 * scale;
            let mut values: Vec<f64> = ks.iter().map(|&k| k as f64 * scale).collect();
            for _ in 0..4 {
                assert_eq!(sum_of(&values), Some(oracle), "{values:?}");
                assert_eq!(long_of(&values).sum(), Ok(Some(oracle)), "{values:?}");
                let i = (next() % len as u64) as usize;
                let j = (next() % len as u64) as usize;
                values.swap(i, j);
                values.reverse();
            }
        }
    }

    /// Partial totals merge to the total of the whole bag, in any grouping,
    /// through their byte form too.
    #[test]
    fn partial_totals_merge_exactly() {
        let values = [1e16, 1.0, -1e16, 0.1, 3.5e-300, -2.25, 1e300, -1e300, 7.0];
        let whole = {
            let mut total = ExactSum::new();
            values.iter().for_each(|&v| total.add(v));
            total
        };
        for split in 0..=values.len() {
            let (left, right) = values.split_at(split);
            let mut a = ExactSum::new();
            left.iter().for_each(|&v| a.add(v));
            let mut b = ExactSum::new();
            right.iter().rev().for_each(|&v| b.add(v));
            let b = ExactSum::from_bytes(&b.to_bytes()).unwrap();
            let mut c = b.clone();
            c.merge(&a);
            a.merge(&b);
            assert_eq!(
                c.sum(),
                whole.sum(),
                "split at {split}, merged the other way"
            );
            assert_eq!(a.sum(), whole.sum(), "split at {split}");
            assert_eq!(a.mean(), whole.mean(), "split at {split}");
            assert_eq!(a.count(), values.len() as u64);
        }
        assert_eq!(whole.sum(), Ok(Some(0.1 + 5.75)));
    }

    /// A total forced into the long accumulator from its first value.
    fn long_of(values: &[f64]) -> ExactSum {
        let mut total = ExactSum::new();
        total.promote();
        values.iter().for_each(|&v| total.add(v));
        total
    }

    fn window_of(values: &[f64]) -> ExactSum {
        let mut total = ExactSum::new();
        values.iter().for_each(|&v| total.add(v));
        total
    }

    /// The rounded sum and mean as bits, so two answers compare exactly,
    /// a `-0.0` apart from a `0.0` included.
    fn answers(
        total: &ExactSum,
    ) -> (
        Result<Option<u64>, NotFinite>,
        Result<Option<u64>, NotFinite>,
    ) {
        let bits = |r: Result<Option<f64>, NotFinite>| r.map(|v| v.map(f64::to_bits));
        (bits(total.sum()), bits(total.mean()))
    }

    struct Random(u64);

    impl Random {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }

        /// A value of one of the shapes that stress a total: ordinary,
        /// huge, tiny and subnormal, an exact power of two, `-0.0`, or any
        /// finite bit pattern.
        fn value(&mut self) -> f64 {
            let sign = if self.next() & 1 == 1 { -1.0 } else { 1.0 };
            let unit = (self.next() >> 11) as f64 / (1_u64 << 53) as f64;
            match self.below(8) {
                0 | 1 => sign * unit * 10_f64.powi(self.below(13) as i32 - 6),
                2 => sign * unit * 1e300,
                3 => sign * f64::from_bits(self.below(1 << 52)),
                4 => sign * 2_f64.powi(self.below(2000) as i32 - 1000),
                5 => -0.0,
                6 => sign * (self.below(100_000) as f64) / 100.0,
                _ => loop {
                    let x = f64::from_bits(self.next());
                    if x.is_finite() {
                        break x;
                    }
                },
            }
        }

        /// A sequence: random values, with runs of one repeated value and
        /// cancelling pairs mixed in.
        fn sequence(&mut self) -> Vec<f64> {
            let len = self.below(80) as usize;
            let mut values = Vec::with_capacity(len * 2);
            while values.len() < len {
                let x = self.value();
                match self.below(4) {
                    0 => values.extend(std::iter::repeat_n(x, 1 + self.below(20) as usize)),
                    1 => values.extend([x, -x]),
                    _ => values.push(x),
                }
            }
            values
        }
    }

    /// The window and the long accumulator answer every bag alike, bit for
    /// bit, and so does every split of it merged in every pairing of the
    /// forms, directly and through bytes: window and window, window and
    /// long, long and window, long and long. Sequences mix huge, tiny,
    /// subnormal, repeated, cancelling and `-0.0` values, so many windows
    /// promote part-way through and some never do.
    #[test]
    fn both_forms_and_every_merge_answer_alike() {
        let mut random = Random(0x2545_f491_4f6c_dd1d);
        let (mut promoted, mut kept) = (0, 0);
        for _ in 0..3_000 {
            let values = random.sequence();
            let window = window_of(&values);
            let expected = answers(&window);
            if window.is_long() {
                promoted += 1;
            } else {
                kept += 1;
            }
            assert_eq!(answers(&long_of(&values)), expected, "{values:?}");
            let split = random.below(values.len() as u64 + 1) as usize;
            let (left, right) = values.split_at(split);
            let forms = |values: &[f64]| [window_of(values), long_of(values)];
            for a in forms(left) {
                for b in forms(right) {
                    let mut ab = a.clone();
                    ab.merge(&b);
                    assert_eq!(answers(&ab), expected, "{values:?} split at {split}");
                    let mut ba = ExactSum::from_bytes(&b.to_bytes()).unwrap();
                    ba.merge(&ExactSum::from_bytes(&a.to_bytes()).unwrap());
                    assert_eq!(answers(&ba), expected, "{values:?} split at {split}, bytes");
                    assert_eq!(ab.count(), values.len() as u64);
                }
            }
        }
        assert!(
            promoted > 300 && kept > 300,
            "{promoted} promoted, {kept} kept"
        );
    }

    /// A window holds ordinary data without promotion and promotes, one
    /// way, when a value falls outside its 127 bits; its memory is inline
    /// until then.
    #[test]
    fn a_window_promotes_only_when_it_must() {
        assert_eq!(std::mem::size_of::<ExactSum>(), 32);
        let mut total = ExactSum::new();
        for i in 0..1_000_000 {
            total.add(f64::from(i % 100_000) / 100.0);
        }
        assert!(!total.is_long());
        assert_eq!(total.heap_bytes(), 0);
        total.add(1e300);
        assert!(total.is_long());
        assert!(total.heap_bytes() >= 560);
        total.add(-1e300);
        assert!(total.is_long(), "promotion is one way");
        let mut window = ExactSum::new();
        for i in 0..1_000_000 {
            window.add(f64::from(i % 100_000) / 100.0);
        }
        assert_eq!(answers(&total).0, answers(&window).0);
    }
}
