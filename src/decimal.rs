//! `Decimal`: a decimal number as the exact plain string the API takes.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// The most digits a number may spell out once its exponent is written out (`1e5000` is refused, not turned into five thousand zeros).
const LONGEST: usize = 1000;

/// A decimal number as the exact plain string the API takes and answers: money, quantities and prices are strings on the wire, so
/// nothing is rounded on the way. There is no float constructor: `0.1 + 0.2` is spelled `"0.3"`.
///
/// It needs no crate: parse one (`"10.5".parse::<Decimal>()?`, which also writes `1.5e3` out as `1500`, never in scientific notation)
/// or make it from an integer, and hand it to a field with `.into()`:
///
/// ```
/// use traderspost::models::{CreateOrderInput, OrderSide, OrderType};
/// use traderspost::Decimal;
///
/// # fn main() -> Result<(), traderspost::DecimalError> {
/// let mut input = CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderType::Limit);
/// input.quantity = Some(Decimal::from(10).into());
/// input.limit_price = Some("189.50".parse::<Decimal>()?.into());
///
/// assert_eq!(input.limit_price.as_deref(), Some("189.50"));
/// # Ok(()) }
/// ```
///
/// Negative zero is written as zero (`-0.00` is `0.00`). The digits are kept as given: `1.50` stays `1.50`.
#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Decimal(String);

/// A text that is not a decimal number.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecimalError(String);

impl fmt::Display for DecimalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"{}\" is not a decimal number", self.0)
    }
}

impl std::error::Error for DecimalError {}

impl Decimal {
    /// The plain decimal string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for Decimal {
    type Err = DecimalError;

    /// `-12.50`, `0.001`, `1.5e3` (written out as `1500`), `1E-7` (`0.0000001`). Refused: nothing, a sign alone, `.5`, `5.`, `NaN`, `inf`,
    /// spaces, and an exponent that would need more than 1000 digits.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let fail = || DecimalError(text.chars().take(40).collect());
        let (negative, rest) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text.strip_prefix('+').unwrap_or(text)),
        };
        let (mantissa, exponent) = match rest.find(['e', 'E']) {
            Some(at) => (&rest[..at], Some(&rest[at + 1..])),
            None => (rest, None),
        };
        let (whole, fraction) = match mantissa.split_once('.') {
            Some((whole, fraction)) => (whole, Some(fraction)),
            None => (mantissa, None),
        };
        let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());

        if !digits(whole) || fraction.is_some_and(|fraction| !digits(fraction)) {
            return Err(fail());
        }

        let exponent: i64 = match exponent {
            None => 0,
            Some(exponent) => {
                let unsigned = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);

                if !digits(unsigned) || unsigned.len() > 6 {
                    return Err(fail());
                }

                exponent.parse().map_err(|_| fail())?
            }
        };
        let fraction = fraction.unwrap_or("");
        let all = format!("{whole}{fraction}");
        let point = whole.len() as i64 + exponent;
        let length = all.len() as i64;

        if point.abs().max(length) > LONGEST as i64 || (point > length && point - length > LONGEST as i64) {
            return Err(fail());
        }

        // The digits with the point moved, then without the zeros in front of the whole part.
        let (whole, fraction) = if point <= 0 {
            ("0".to_owned(), format!("{}{all}", "0".repeat((-point) as usize)))
        } else if point >= length {
            (format!("{all}{}", "0".repeat((point - length) as usize)), String::new())
        } else {
            (all[..point as usize].to_owned(), all[point as usize..].to_owned())
        };
        let whole = whole.trim_start_matches('0');
        let whole = if whole.is_empty() { "0" } else { whole };
        let zero = whole == "0" && fraction.bytes().all(|byte| byte == b'0');
        let sign = if negative && !zero { "-" } else { "" };

        Ok(Decimal(if fraction.is_empty() { format!("{sign}{whole}") } else { format!("{sign}{whole}.{fraction}") }))
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for Decimal {
    /// What `parse` makes of the text; a text that is not a number is kept as it is, and the API refuses it with a 422.
    fn from(text: &str) -> Self {
        text.parse().unwrap_or_else(|_| Decimal(text.to_owned()))
    }
}

impl From<String> for Decimal {
    fn from(text: String) -> Self {
        Decimal::from(text.as_str())
    }
}

impl From<Decimal> for String {
    fn from(decimal: Decimal) -> Self {
        decimal.0
    }
}

impl AsRef<str> for Decimal {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

macro_rules! from_integer {
    ($($type:ty),*) => {$(
        impl From<$type> for Decimal {
            fn from(number: $type) -> Self {
                Decimal(number.to_string())
            }
        }
    )*};
}

from_integer!(i8, i16, i32, i64, i128, isize, u8, u16, u32, u64, u128, usize);

#[cfg(test)]
mod tests {
    use super::*;

    fn plain(text: &str) -> String {
        text.parse::<Decimal>().unwrap().to_string()
    }

    #[test]
    fn a_decimal_is_the_exact_plain_string() {
        assert_eq!(plain("0.30000000000000004"), "0.30000000000000004", "no float rounding of 0.1 + 0.2");
        assert_eq!(plain("10.50"), "10.50", "the digits are kept");
        assert_eq!(plain("007.5"), "7.5");
        assert_eq!(plain("-12.5"), "-12.5");
        assert_eq!(plain("+3"), "3");
        assert_eq!(plain("123456789012345678901234567890.123456789012345678901234567890"), "123456789012345678901234567890.123456789012345678901234567890");
    }

    #[test]
    fn exponents_are_written_out_never_in_scientific_notation() {
        assert_eq!(plain("1e-7"), "0.0000001");
        assert_eq!(plain("1.5E+3"), "1500");
        assert_eq!(plain("2.5e1"), "25");
        assert_eq!(plain("12.34e-1"), "1.234");
        assert_eq!(plain("1e30"), format!("1{}", "0".repeat(30)));
        assert_eq!(plain("1e-30"), format!("0.{}1", "0".repeat(29)));
        assert_eq!(plain("5e0"), "5");
    }

    #[test]
    fn negative_zero_is_written_as_zero() {
        assert_eq!(plain("-0"), "0");
        assert_eq!(plain("-0.00"), "0.00");
        assert_eq!(plain("-0e5"), "0");
        assert_eq!(plain("-0.001"), "-0.001");
    }

    #[test]
    fn what_is_not_a_number_is_refused() {
        for bad in ["", "-", "+", ".5", "5.", "NaN", "inf", "1 ", " 1", "1e", "1e+", "--1", "1.2.3", "0x10", "1e5000", "1e-5000", "1,5"] {
            assert!(bad.parse::<Decimal>().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn it_is_made_from_integers_and_text_and_serializes_as_a_json_string() {
        assert_eq!(Decimal::from(-5_i64).to_string(), "-5");
        assert_eq!(Decimal::from(u128::MAX).to_string(), u128::MAX.to_string());
        assert_eq!(Decimal::from("1e3").to_string(), "1000");
        assert_eq!(Decimal::from("abc").to_string(), "abc", "the API refuses what is not a number");
        assert_eq!(String::from(Decimal::from(7)), "7");
        assert_eq!(serde_json::to_string(&Decimal::from("0.1")).unwrap(), "\"0.1\"");
        assert_eq!(serde_json::from_str::<Decimal>("\"2.50\"").unwrap().as_str(), "2.50");
    }
}
