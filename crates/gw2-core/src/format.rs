/// Format an amount in GW2 copper into human-readable `Xg Ys Zc`.
pub fn format_coins(copper: i64) -> String {
    let negative = copper < 0;
    let abs = copper.unsigned_abs();
    let gold = abs / 10_000;
    let silver = (abs % 10_000) / 100;
    let cop = abs % 100;

    let mut parts = Vec::new();
    if gold > 0 {
        parts.push(format!("{gold}g"));
    }
    if silver > 0 || gold > 0 {
        parts.push(format!("{silver:02}s"));
    }
    parts.push(format!("{cop:02}c"));

    let joined = if gold == 0 && silver == 0 {
        format!("{cop}c")
    } else if gold == 0 {
        format!("{silver}s {cop:02}c")
    } else {
        parts.join(" ")
    };

    if negative {
        format!("-{joined}")
    } else {
        joined
    }
}

/// Safely truncate a string on a UTF-8 character boundary.
pub fn truncate_text(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let truncated: String = s.chars().take(max_chars).collect();
    format!("{truncated}\n\n...[truncated]")
}

/// Format seconds played into a concise duration string (e.g. `412h 15m`).
pub fn format_playtime(seconds: u64) -> String {
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    format!("{hours}h {minutes}m")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_coins() {
        assert_eq!(format_coins(0), "0c");
        assert_eq!(format_coins(42), "42c");
        assert_eq!(format_coins(105), "1s 05c");
        assert_eq!(format_coins(123_456), "12g 34s 56c");
        assert_eq!(format_coins(-50_203), "-5g 02s 03c");
    }

    #[test]
    fn test_truncate_text() {
        assert_eq!(truncate_text("hello", 10), "hello");
        assert!(truncate_text("hello world", 5).starts_with("hello"));
    }
}
