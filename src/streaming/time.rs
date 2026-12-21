//! Reads the RFC 3339 times of the protocol (`2026-01-02T15:19:06.123Z`) into milliseconds, so the client can tell how long a session
//! lasts from the server's own clock (`expires_at` minus `ts`) and never needs the wall clock of the machine.

/// Milliseconds since the Unix epoch of an RFC 3339 time, or `None` when the text is not one.
pub(crate) fn parse_millis(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();

    if bytes.len() < 20 || bytes[4] != b'-' || bytes[7] != b'-' || !matches!(bytes[10], b'T' | b't' | b' ') || bytes[13] != b':' || bytes[16] != b':' {
        return None;
    }

    let number = |from: usize, to: usize| -> Option<i64> { text.get(from..to)?.parse::<i64>().ok() };
    let (year, month, day) = (number(0, 4)?, number(5, 7)?, number(8, 10)?);
    let (hour, minute, second) = (number(11, 13)?, number(14, 16)?, number(17, 19)?);

    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }

    let mut index = 19;
    let mut millis = 0;

    if bytes[index] == b'.' {
        let start = index + 1;
        index = start;

        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }

        if index == start {
            return None;
        }

        let digits = &text[start..index.min(start + 3)];
        millis = digits.parse::<i64>().ok()? * 10_i64.pow(3 - digits.len() as u32);
    }

    let offset = match bytes.get(index)? {
        b'Z' | b'z' if index + 1 == bytes.len() => 0,
        b'+' | b'-' if index + 6 == bytes.len() && bytes[index + 3] == b':' => {
            let sign = if bytes[index] == b'+' { 1 } else { -1 };
            sign * (number(index + 1, index + 3)? * 60 + number(index + 4, index + 6)?)
        }
        _ => return None,
    };

    let days = days_from_civil(year, month, day);

    Some(((days * 24 + hour) * 60 + minute - offset) * 60_000 + second * 1000 + millis)
}

/// Days since 1970-01-01 of a civil date (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let day_of_year = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;

    era * 146_097 + day_of_era - 719_468
}

#[cfg(test)]
mod tests {
    use super::parse_millis;

    #[test]
    fn reads_the_times_of_the_protocol() {
        assert_eq!(parse_millis("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_millis("2026-01-02T15:19:06.123Z"), Some(1_767_367_146_123));
        assert_eq!(parse_millis("2026-01-02T15:19:06+01:00"), Some(1_767_363_546_000));
        assert_eq!(parse_millis("2026-01-02T15:19:06.5Z"), Some(1_767_367_146_500));
        assert_eq!(parse_millis("tomorrow"), None);
        assert_eq!(parse_millis("2026-13-02T15:19:06Z"), None);
    }
}
