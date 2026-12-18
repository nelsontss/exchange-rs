//! Exact decimal-string <-> integer ticks/lots conversion and symbol metadata.
//!
//! Prices and quantities cross client boundaries as decimal strings while the
//! engine protocol uses integer ticks/lots. All arithmetic here is integer
//! arithmetic; no floating point is used for money.

use std::collections::BTreeMap;
use std::fmt;

const MAX_DECIMAL_SCALE: u32 = 18;

/// Failure while parsing or converting a decimal amount.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecimalError {
    /// The string is not an unsigned decimal string with bounded precision.
    Malformed,
    /// The amount is not an exact multiple of the symbol tick/lot size.
    OffUnit,
    /// The amount is too large to represent.
    Overflow,
}

impl fmt::Display for DecimalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Malformed => "invalid decimal string",
            Self::OffUnit => "decimal value is not on a symbol unit",
            Self::Overflow => "decimal value is out of range",
        })
    }
}

impl std::error::Error for DecimalError {}

/// A positive decimal unit such as a tick size or lot size.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecimalUnit {
    coefficient: u128,
    scale: u32,
}

impl DecimalUnit {
    fn parse(input: &str) -> Result<Self, String> {
        let (coefficient, scale) =
            parse_decimal(input).map_err(|error| format!("invalid decimal unit: {error:?}"))?;
        if coefficient == 0 {
            return Err("decimal unit must be positive".to_string());
        }
        Ok(Self { coefficient, scale })
    }

    fn decimal_to_units(self, value: &str) -> Result<u128, DecimalError> {
        let (value_coefficient, value_scale) = parse_decimal(value)?;
        let common_scale = value_scale.max(self.scale);
        let numerator = value_coefficient
            .checked_mul(pow10(common_scale - value_scale)?)
            .ok_or(DecimalError::Overflow)?;
        let denominator = self
            .coefficient
            .checked_mul(pow10(common_scale - self.scale)?)
            .ok_or(DecimalError::Overflow)?;
        if denominator == 0 {
            return Err(DecimalError::Malformed);
        }
        if !numerator.is_multiple_of(denominator) {
            return Err(DecimalError::OffUnit);
        }
        Ok(numerator / denominator)
    }

    fn format_units(self, units: u64) -> Result<String, DecimalError> {
        let coefficient = u128::from(units)
            .checked_mul(self.coefficient)
            .ok_or(DecimalError::Overflow)?;
        format_decimal(coefficient, self.scale)
    }
}

/// Tick and lot size for one symbol.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SymbolSpec {
    /// Price unit in ticks.
    pub tick: DecimalUnit,
    /// Quantity unit in lots.
    pub lot: DecimalUnit,
}

impl SymbolSpec {
    /// Parses tick and lot decimal strings, e.g. `"0.01"` and `"0.0001"`.
    pub fn from_strings(tick: &str, lot: &str) -> Result<Self, String> {
        Ok(Self {
            tick: DecimalUnit::parse(tick)?,
            lot: DecimalUnit::parse(lot)?,
        })
    }

    /// Converts a positive price decimal string to integer ticks.
    pub fn price_to_ticks(&self, price: &str) -> Result<i64, DecimalError> {
        let ticks = self.tick.decimal_to_units(price)?;
        if ticks == 0 {
            return Err(DecimalError::OffUnit);
        }
        i64::try_from(ticks).map_err(|_| DecimalError::Overflow)
    }

    /// Converts a non-negative quantity decimal string to integer lots.
    pub fn quantity_to_lots(&self, quantity: &str) -> Result<u64, DecimalError> {
        let lots = self.lot.decimal_to_units(quantity)?;
        u64::try_from(lots).map_err(|_| DecimalError::Overflow)
    }

    /// Formats integer ticks as a decimal string using the tick scale.
    pub fn format_price(&self, ticks: i64) -> Result<String, DecimalError> {
        let ticks = u64::try_from(ticks).map_err(|_| DecimalError::Malformed)?;
        self.tick.format_units(ticks)
    }

    /// Formats integer lots as a decimal string using the lot scale.
    pub fn format_quantity(&self, lots: u64) -> Result<String, DecimalError> {
        self.lot.format_units(lots)
    }
}

/// Symbol metadata configured in the gateway until the control plane exists.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SymbolSpecs {
    symbols: BTreeMap<String, SymbolSpec>,
}

impl SymbolSpecs {
    /// Parses `SYMBOL:TICK:LOT,...`, e.g. `BTC-USD:0.01:0.0001`.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let mut symbols = BTreeMap::new();
        let mut saw_entry = false;
        for entry in raw.split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            saw_entry = true;
            let mut fields = entry.split(':');
            let symbol = fields
                .next()
                .filter(|symbol| !symbol.is_empty())
                .ok_or_else(|| format!("missing symbol in `{entry}`"))?;
            let tick = fields
                .next()
                .ok_or_else(|| format!("missing tick size in `{entry}`"))?;
            let lot = fields
                .next()
                .ok_or_else(|| format!("missing lot size in `{entry}`"))?;
            if fields.next().is_some() {
                return Err(format!("too many fields in `{entry}`"));
            }
            if symbols.contains_key(symbol) {
                return Err(format!("duplicate symbol `{symbol}`"));
            }
            let spec = SymbolSpec::from_strings(tick, lot)
                .map_err(|error| format!("invalid symbol spec `{entry}`: {error}"))?;
            symbols.insert(symbol.to_string(), spec);
        }
        if !saw_entry {
            return Err("at least one symbol spec is required".to_string());
        }
        Ok(Self { symbols })
    }

    /// Looks up one symbol's tick/lot metadata.
    pub fn get(&self, symbol: &str) -> Option<&SymbolSpec> {
        self.symbols.get(symbol)
    }

    /// Iterates configured symbols and their metadata.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &SymbolSpec)> {
        self.symbols.iter()
    }
}

fn parse_decimal(input: &str) -> Result<(u128, u32), DecimalError> {
    if input.is_empty() {
        return Err(DecimalError::Malformed);
    }
    let (integer_part, fraction_part) = match input.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (input, ""),
    };
    if integer_part.is_empty()
        || !integer_part.bytes().all(|byte| byte.is_ascii_digit())
        || (input.contains('.')
            && (fraction_part.is_empty()
                || !fraction_part.bytes().all(|byte| byte.is_ascii_digit())))
    {
        return Err(DecimalError::Malformed);
    }
    if fraction_part.len() > MAX_DECIMAL_SCALE as usize {
        return Err(DecimalError::Overflow);
    }

    let mut coefficient: u128 = 0;
    for byte in integer_part.bytes().chain(fraction_part.bytes()) {
        let digit = u128::from(byte - b'0');
        coefficient = coefficient
            .checked_mul(10)
            .and_then(|value| value.checked_add(digit))
            .ok_or(DecimalError::Overflow)?;
    }

    let mut scale = fraction_part.len() as u32;
    while scale > 0 && coefficient.is_multiple_of(10) {
        coefficient /= 10;
        scale -= 1;
    }
    Ok((coefficient, scale))
}

fn pow10(exponent: u32) -> Result<u128, DecimalError> {
    if exponent > MAX_DECIMAL_SCALE {
        return Err(DecimalError::Overflow);
    }
    let mut value: u128 = 1;
    for _ in 0..exponent {
        value = value.checked_mul(10).ok_or(DecimalError::Overflow)?;
    }
    Ok(value)
}

fn format_decimal(coefficient: u128, scale: u32) -> Result<String, DecimalError> {
    let mut digits = coefficient.to_string();
    if scale == 0 {
        return Ok(digits);
    }
    let scale = usize::try_from(scale).map_err(|_| DecimalError::Overflow)?;
    if digits.len() <= scale {
        let mut padded = String::with_capacity(scale + 1);
        padded.push_str("0.");
        padded.extend(std::iter::repeat_n('0', scale - digits.len()));
        padded.push_str(&digits);
        return Ok(padded);
    }
    let split = digits.len() - scale;
    let fraction = digits.split_off(split);
    digits.push('.');
    digits.push_str(&fraction);
    Ok(digits)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn btc() -> SymbolSpec {
        SymbolSpec::from_strings("0.01", "0.0001").expect("btc spec")
    }

    #[test]
    fn converts_and_formats_decimal_strings_exactly() {
        let spec = btc();
        assert_eq!(spec.price_to_ticks("100.50"), Ok(10050));
        assert_eq!(spec.price_to_ticks("100.5"), Ok(10050));
        assert_eq!(spec.quantity_to_lots("1.5"), Ok(15_000));
        assert_eq!(spec.format_price(10050), Ok("100.50".to_string()));
        assert_eq!(spec.format_quantity(15_000), Ok("1.5000".to_string()));
    }

    #[test]
    fn rejects_off_tick_and_off_lot_amounts() {
        let spec = btc();
        assert_eq!(spec.price_to_ticks("100.505"), Err(DecimalError::OffUnit));
        assert_eq!(spec.quantity_to_lots("1.50001"), Err(DecimalError::OffUnit));
    }

    #[test]
    fn rejects_zero_price_and_negative_or_malformed_values() {
        let spec = btc();
        assert_eq!(spec.price_to_ticks("0"), Err(DecimalError::OffUnit));
        assert_eq!(spec.price_to_ticks("-1"), Err(DecimalError::Malformed));
        assert_eq!(spec.price_to_ticks("1e2"), Err(DecimalError::Malformed));
        assert_eq!(spec.price_to_ticks(".5"), Err(DecimalError::Malformed));
        assert_eq!(spec.quantity_to_lots("1."), Err(DecimalError::Malformed));
    }

    #[test]
    fn supports_non_power_of_ten_units() {
        let spec = SymbolSpec::from_strings("0.25", "10").expect("spec");
        assert_eq!(spec.price_to_ticks("100.50"), Ok(402));
        assert_eq!(spec.quantity_to_lots("20"), Ok(2));
        assert_eq!(spec.quantity_to_lots("25"), Err(DecimalError::OffUnit));
    }

    #[test]
    fn parses_symbol_config() {
        let specs = SymbolSpecs::parse("BTC-USD:0.01:0.0001, ETH-USD:0.01:0.001").expect("specs");
        assert!(specs.get("BTC-USD").is_some());
        assert!(specs.get("ETH-USD").is_some());
        assert!(specs.get("SOL-USD").is_none());
        assert!(SymbolSpecs::parse("").is_err());
        assert!(SymbolSpecs::parse("BTC-USD:0.01").is_err());
        assert!(SymbolSpecs::parse("BTC-USD:0:0.01").is_err());
        assert!(SymbolSpecs::parse("BTC-USD:0.01:0.01,BTC-USD:0.01:0.01").is_err());
    }
}
