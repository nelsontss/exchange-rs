//! Exact decimal parsing and tick-grid rounding for external price feeds.

const MAX_SCALE: u32 = 18;
const MAX_COEFFICIENT: u128 = u128::MAX / 10;

/// A positive symbol tick size used to round external decimal prices to ticks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TickGrid {
    coefficient: u128,
    scale: u32,
}

impl TickGrid {
    /// Parses a positive decimal tick string such as `0.01`.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let (coefficient, scale) = parse_decimal(raw)?;
        if coefficient == 0 {
            return Err("tick size must be positive".to_string());
        }
        Ok(Self { coefficient, scale })
    }

    /// Rounds an external price down to the nearest tick (used for bids).
    pub fn floor_ticks(&self, raw: &str) -> Result<i64, String> {
        self.convert(raw, Rounding::Floor)
    }

    /// Rounds an external price up to the nearest tick (used for asks).
    pub fn ceil_ticks(&self, raw: &str) -> Result<i64, String> {
        self.convert(raw, Rounding::Ceil)
    }

    fn convert(&self, raw: &str, rounding: Rounding) -> Result<i64, String> {
        let (price_coefficient, price_scale) = parse_decimal(raw)?;
        let (numerator, denominator) = if price_scale >= self.scale {
            let factor = pow10(price_scale - self.scale)?;
            let denominator = self
                .coefficient
                .checked_mul(factor)
                .ok_or_else(|| "tick conversion overflow".to_string())?;
            (price_coefficient, denominator)
        } else {
            let factor = pow10(self.scale - price_scale)?;
            let numerator = price_coefficient
                .checked_mul(factor)
                .ok_or_else(|| "price conversion overflow".to_string())?;
            (numerator, self.coefficient)
        };
        let ticks = match rounding {
            Rounding::Floor => numerator / denominator,
            Rounding::Ceil => {
                let adjusted = numerator
                    .checked_add(denominator - 1)
                    .ok_or_else(|| "price conversion overflow".to_string())?;
                adjusted / denominator
            }
        };
        i64::try_from(ticks).map_err(|_| "price is out of range".to_string())
    }
}

#[derive(Clone, Copy)]
enum Rounding {
    Floor,
    Ceil,
}

fn parse_decimal(raw: &str) -> Result<(u128, u32), String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err("empty decimal string".to_string());
    }
    let (whole, fraction) = match raw.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (raw, None),
    };
    if whole.is_empty() && fraction.is_none() {
        return Err("malformed decimal".to_string());
    }
    if !whole.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("malformed decimal".to_string());
    }
    if let Some(fraction) = fraction {
        if fraction.is_empty() || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err("malformed decimal".to_string());
        }
        if fraction.len() as u32 > MAX_SCALE {
            return Err("decimal has too many fractional digits".to_string());
        }
    }
    let scale = fraction.map_or(0, |fraction| fraction.len() as u32);
    let digits = match fraction {
        Some(fraction) => format!("{whole}{fraction}"),
        None => whole.to_string(),
    };
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Ok((0, scale));
    }
    if digits.len() > 38 {
        return Err("decimal is too large".to_string());
    }
    let coefficient = digits
        .parse::<u128>()
        .map_err(|_| "malformed decimal".to_string())?;
    if coefficient > MAX_COEFFICIENT {
        return Err("decimal is too large".to_string());
    }
    Ok((coefficient, scale))
}

fn pow10(exp: u32) -> Result<u128, String> {
    if exp > MAX_SCALE {
        return Err("decimal precision overflow".to_string());
    }
    10u128
        .checked_pow(exp)
        .ok_or_else(|| "decimal precision overflow".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounds_to_tick_grid() {
        let grid = TickGrid::parse("0.01").expect("grid");
        assert_eq!(grid.floor_ticks("60000.129").expect("floor"), 6_000_012);
        assert_eq!(grid.ceil_ticks("60000.129").expect("ceil"), 6_000_013);
        assert_eq!(grid.floor_ticks("60000.1200").expect("floor"), 6_000_012);
        assert_eq!(grid.ceil_ticks("60000.12").expect("ceil"), 6_000_012);
    }

    #[test]
    fn handles_coarse_and_non_power_of_ten_ticks() {
        let coarse = TickGrid::parse("0.25").expect("grid");
        assert_eq!(coarse.floor_ticks("100.50").expect("floor"), 402);
        assert_eq!(coarse.ceil_ticks("100.50").expect("ceil"), 402);
        assert_eq!(coarse.floor_ticks("100.51").expect("floor"), 402);
        assert_eq!(coarse.ceil_ticks("100.51").expect("ceil"), 403);
        assert!(coarse.floor_ticks("-1").is_err());
        assert!(coarse.floor_ticks("1e2").is_err());
        assert!(TickGrid::parse("0").is_err());
    }
}
