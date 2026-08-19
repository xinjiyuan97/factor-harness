use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use thiserror::Error;

const MAX_SCALE: u8 = 18;

/// A signed fixed-point value stored as an exact `i64` number of units.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct FixedI64<const SCALE: u8>(i64);

impl<const SCALE: u8> FixedI64<SCALE> {
    /// Creates a value from its exact storage units.
    ///
    /// # Panics
    ///
    /// Panics when the compile-time scale is greater than 18.
    #[must_use]
    pub const fn from_raw(raw: i64) -> Self {
        assert!(SCALE <= MAX_SCALE, "fixed-point scale must be <= 18");
        Self(raw)
    }

    /// Returns the exact storage units.
    #[must_use]
    pub const fn raw(self) -> i64 {
        self.0
    }

    /// Returns the compile-time decimal scale.
    #[must_use]
    pub const fn scale() -> u8 {
        SCALE
    }

    /// Adds two values without losing precision.
    ///
    /// # Errors
    ///
    /// Returns [`FixedPointError::Overflow`] when the result does not fit `i64`.
    pub fn checked_add(self, other: Self) -> Result<Self, FixedPointError> {
        self.0
            .checked_add(other.0)
            .map(Self)
            .ok_or(FixedPointError::Overflow)
    }

    /// Subtracts two values without losing precision.
    ///
    /// # Errors
    ///
    /// Returns [`FixedPointError::Overflow`] when the result does not fit `i64`.
    pub fn checked_sub(self, other: Self) -> Result<Self, FixedPointError> {
        self.0
            .checked_sub(other.0)
            .map(Self)
            .ok_or(FixedPointError::Overflow)
    }

    /// Converts to another decimal scale and rejects lossy downscaling.
    ///
    /// # Errors
    ///
    /// Returns an error when the target scale is unsupported, the value overflows,
    /// or downscaling would lose precision.
    pub fn checked_rescale<const TARGET: u8>(self) -> Result<FixedI64<TARGET>, FixedPointError> {
        if TARGET > MAX_SCALE {
            return Err(FixedPointError::ScaleOutOfRange(TARGET));
        }

        let value = i128::from(self.0);
        let adjusted = if TARGET >= SCALE {
            let multiplier = power_of_ten(TARGET - SCALE)?;
            value
                .checked_mul(multiplier)
                .ok_or(FixedPointError::Overflow)?
        } else {
            let divisor = power_of_ten(SCALE - TARGET)?;
            if value % divisor != 0 {
                return Err(FixedPointError::PrecisionLoss);
            }
            value / divisor
        };

        let raw = i64::try_from(adjusted).map_err(|_| FixedPointError::Overflow)?;
        Ok(FixedI64::<TARGET>::from_raw(raw))
    }
}

impl<const SCALE: u8> fmt::Display for FixedI64<SCALE> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if SCALE == 0 {
            return self.0.fmt(formatter);
        }

        let value = i128::from(self.0);
        let factor = 10_i128.pow(u32::from(SCALE));
        let magnitude = value.abs();
        let integer = magnitude / factor;
        let fraction = magnitude % factor;
        let sign = if value < 0 { "-" } else { "" };
        write!(
            formatter,
            "{sign}{integer}.{fraction:0width$}",
            width = usize::from(SCALE)
        )
    }
}

impl<const SCALE: u8> Serialize for FixedI64<SCALE> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_i64(self.0)
    }
}

impl<'de, const SCALE: u8> Deserialize<'de> for FixedI64<SCALE> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        if SCALE > MAX_SCALE {
            return Err(de::Error::custom(FixedPointError::ScaleOutOfRange(SCALE)));
        }
        Ok(Self(i64::deserialize(deserializer)?))
    }
}

fn power_of_ten(exponent: u8) -> Result<i128, FixedPointError> {
    10_i128
        .checked_pow(u32::from(exponent))
        .ok_or(FixedPointError::Overflow)
}

/// Failure during exact fixed-point arithmetic.
#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
pub enum FixedPointError {
    /// The operation exceeded the storage range.
    #[error("fixed-point overflow")]
    Overflow,
    /// Rescaling would discard non-zero decimal places.
    #[error("fixed-point rescale would lose precision")]
    PrecisionLoss,
    /// `FixedI64` deliberately caps scale to fit practical stock-market values.
    #[error("fixed-point scale {0} is out of range; maximum is 18")]
    ScaleOutOfRange(u8),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_is_exact_for_positive_and_negative_values() {
        assert_eq!(FixedI64::<2>::from_raw(12_345).to_string(), "123.45");
        assert_eq!(FixedI64::<2>::from_raw(-5).to_string(), "-0.05");
        assert_eq!(FixedI64::<0>::from_raw(42).to_string(), "42");
        assert_eq!(
            FixedI64::<18>::from_raw(i64::MIN).to_string(),
            "-9.223372036854775808"
        );
    }

    #[test]
    fn rescale_is_exact_or_rejected() {
        let value = FixedI64::<2>::from_raw(123);
        assert_eq!(value.checked_rescale::<4>().unwrap().raw(), 12_300);
        assert_eq!(
            value.checked_rescale::<1>().unwrap_err(),
            FixedPointError::PrecisionLoss
        );
        assert_eq!(
            FixedI64::<2>::from_raw(120)
                .checked_rescale::<1>()
                .unwrap()
                .raw(),
            12
        );
    }

    #[test]
    fn serde_uses_storage_units() {
        let value = FixedI64::<8>::from_raw(1_234_000_000);
        assert_eq!(serde_json::to_string(&value).unwrap(), "1234000000");
        assert_eq!(
            serde_json::from_str::<FixedI64<8>>("1234000000").unwrap(),
            value
        );
    }
}
