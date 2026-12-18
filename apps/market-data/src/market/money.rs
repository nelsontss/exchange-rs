//! Temporary symbol tick/lot metadata and exact decimal formatting.

use std::collections::BTreeMap;

const MAX_SCALE: u32 = 18;

/// A positive decimal unit such as a tick size or lot size.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecimalUnit {
    coefficient: u128,
    scale: u32,
}

impl DecimalUnit {
    fn parse(input: &str) -> Result<Self, String> {
        if input.is_empty() {
            return Err("empty decimal unit".to_string());
        }
        let (integer, fraction) = match input.split_once('.') {
            Some((integer, fraction)) => (integer, fraction),
            None => (input, ""),
        };
        if integer.is_empty()
            || !integer.bytes().all(|byte| byte.is_ascii_digit())
            || (input.contains('.')
                && (fraction.is_empty() || !fraction.bytes().all(|byte| byte.is_ascii_digit())))
        {
            return Err(format!("invalid decimal unit `{input}`"));
        }
        if fraction.len() > MAX_SCALE as usize {
            return Err(format!("decimal unit `{input}` has too much precision"));
        }
        let mut coefficient: u128 = 0;
        for byte in integer.bytes().chain(fraction.bytes()) {
            coefficient = coefficient
                .checked_mul(10)
                .and_then(|value| value.checked_add(u128::from(byte - b'0')))
                .ok_or_else(|| format!("decimal unit `{input}` is too large"))?;
        }
        if coefficient == 0 {
            return Err(format!("decimal unit `{input}` must be positive"));
        }
        let mut scale = fraction.len() as u32;
        while scale > 0 && coefficient.is_multiple_of(10) {
            coefficient /= 10;
            scale -= 1;
        }
        Ok(Self { coefficient, scale })
    }

    fn format_units(self, units: u64) -> Result<String, String> {
        let coefficient = u128::from(units)
            .checked_mul(self.coefficient)
            .ok_or_else(|| "formatted value overflow".to_string())?;
        let mut digits = coefficient.to_string();
        if self.scale == 0 {
            return Ok(digits);
        }
        let scale = self.scale as usize;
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
}

/// Tick and lot sizes for one symbol.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SymbolSpec {
    tick: DecimalUnit,
    lot: DecimalUnit,
}

impl SymbolSpec {
    /// Parses tick and lot decimal strings.
    pub fn from_strings(tick: &str, lot: &str) -> Result<Self, String> {
        Ok(Self {
            tick: DecimalUnit::parse(tick)?,
            lot: DecimalUnit::parse(lot)?,
        })
    }

    /// Formats integer price ticks as a decimal string.
    pub fn format_price(&self, ticks: i64) -> Result<String, String> {
        let ticks = u64::try_from(ticks).map_err(|_| "negative price ticks".to_string())?;
        self.tick.format_units(ticks)
    }

    /// Formats integer quantity lots as a decimal string.
    pub fn format_quantity(&self, lots: u64) -> Result<String, String> {
        self.lot.format_units(lots)
    }
}

/// Symbol metadata configured in market-data until the control plane exists.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SymbolSpecs {
    symbols: BTreeMap<String, SymbolSpec>,
}

impl SymbolSpecs {
    /// Parses `SYMBOL:TICK:LOT,...`.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_ticks_and_lots() {
        let spec = SymbolSpec::from_strings("0.01", "0.0001").expect("spec");
        assert_eq!(spec.format_price(10_050).expect("price"), "100.50");
        assert_eq!(spec.format_quantity(15_000).expect("qty"), "1.5000");
        let spec = SymbolSpec::from_strings("0.25", "10").expect("spec");
        assert_eq!(spec.format_price(402).expect("price"), "100.50");
        assert_eq!(spec.format_quantity(3).expect("qty"), "30");
    }

    #[test]
    fn parses_symbols_config() {
        let specs = SymbolSpecs::parse("BTC-USD:0.01:0.0001,ETH-USD:0.01:0.001").expect("specs");
        assert!(specs.get("BTC-USD").is_some());
        assert!(specs.get("SOL-USD").is_none());
        assert!(SymbolSpecs::parse("").is_err());
        assert!(SymbolSpecs::parse("BTC-USD:0.01").is_err());
        assert!(SymbolSpecs::parse("BTC-USD:0:0.01").is_err());
    }
}
