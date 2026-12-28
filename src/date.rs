//! 日付の計算（リファレンス 23章）。
//!
//! 日付は Arrow の Date32 と同じく「1970-01-01 からの日数」（i32）で持つ。
//! 年月日との変換は、グレゴリオ暦を過去にも延ばした暦（先発グレゴリオ暦）で行う
//! （Howard Hinnant の days_from_civil / civil_from_days のアルゴリズム）。

/// 年月日 → 1970-01-01 からの日数。存在しない日付（2月30日など）や i32 に収まらない日付は None
pub fn from_ymd(year: i64, month: i64, day: i64) -> Option<i32> {
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return None;
    }
    // 3月始まりの年にする（うるう日が年の最後に来るので計算が簡単になる）
    let y = if month <= 2 { year.checked_sub(1)? } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400); // 0..=399
    let mp = (month + 9) % 12; // 3月=0 … 2月=11
    let doy = (153 * mp + 2) / 5 + day - 1; // 0..=365
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // 0..=146096
    let days = era.checked_mul(146_097)?.checked_add(doe - 719_468)?;
    i32::try_from(days).ok()
}

/// 1970-01-01 からの日数 → (年, 月, 日)
pub fn to_ymd(days: i32) -> (i64, i64, i64) {
    civil(days as i64)
}

/// to_ymd の本体（i32 の範囲を少し超える日数も扱えるよう i64 で計算する）
fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + if month <= 2 { 1 } else { 0 };
    (year, month, day)
}

fn is_leap(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// その月の日数
pub fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// 曜日（1=日曜 〜 7=土曜。SAS の WEEKDAY 関数と同じ）。1970-01-01 は木曜
pub fn weekday(days: i32) -> i64 {
    (days as i64 + 4).rem_euclid(7) + 1
}

/// ISO 8601 の週番号（1〜53）。週は月曜始まりで、その年の最初の木曜日を含む週が第1週。
/// 年末・年始の日は、前年の第52・53週や翌年の第1週になることがある（例: 2027-01-01 は 2026 年の第53週）
pub fn iso_week(days: i32) -> i64 {
    let iso_wd = (days as i64 + 3).rem_euclid(7) + 1; // 1=月曜 〜 7=日曜（1970-01-01 は木曜=4）
    let thursday = days as i64 - iso_wd + 4; // 同じ週の木曜日。その年が週の属する年
    // 木曜日がその年の何日目か（0 始まり）。1月1日からの日数を、月ごとの日数を足して求める
    let (year, month, day) = civil(thursday);
    let doy: i64 = (1..month).map(|m| days_in_month(year, m)).sum::<i64>() + day - 1;
    doy / 7 + 1
}

/// 日付の定数の中身「YYYY-MM-DD」を読む（月・日は2桁）。書式の誤り・存在しない日付は None
pub fn parse_ymd(s: &str) -> Option<i32> {
    let b = s.as_bytes();
    if !s.is_ascii() || b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let num = |r: std::ops::Range<usize>| -> Option<i64> {
        let part = &s[r];
        part.bytes().all(|c| c.is_ascii_digit()).then(|| part.parse().ok())?
    };
    from_ymd(num(0..4)?, num(5..7)?, num(8..10)?)
}

/// 日付を「YYYY-MM-DD」で表す（式の表示用）
pub fn format_ymd(days: i32) -> String {
    let (y, m, d) = to_ymd(days);
    format!("{y:04}-{m:02}-{d:02}")
}

/// 1日あたりのマイクロ秒
pub const MICROS_PER_DAY: i64 = 86_400_000_000;

/// 秒より細かい部分を digits 桁の数で持つ日時を「YYYY-MM-DD HH:MM:SS[.細かい部分]」で表す
/// （細かい部分は 0 でなければ、末尾の 0 を除いて表す。例: .25）
fn format_datetime_with(value: i64, per_day: i64, digits: usize) -> String {
    let days = value.div_euclid(per_day);
    let rest = value.rem_euclid(per_day);
    let per_second = per_day / 86_400;
    let (seconds, fraction) = (rest / per_second, rest % per_second);
    let date = match i32::try_from(days) {
        Ok(d) => format_ymd(d),
        Err(_) => return format!("（範囲外の日時 {value}）"),
    };
    let time = format!("{:02}:{:02}:{:02}", seconds / 3600, seconds / 60 % 60, seconds % 60);
    if fraction == 0 {
        format!("{date} {time}")
    } else {
        let fraction = format!("{fraction:0digits$}");
        format!("{date} {time}.{}", fraction.trim_end_matches('0'))
    }
}

/// 日時（マイクロ秒）を「YYYY-MM-DD HH:MM:SS」で表す（秒より細かい部分があれば .123456 まで）
pub fn format_datetime(micros: i64) -> String {
    format_datetime_with(micros, MICROS_PER_DAY, 6)
}

/// 日時を「YYYY-MM-DD HH:MM:SS」の形の文字列から読む（spec §3.9）。読めない・無い日時なら None。
/// 日付と時刻の間は空白か T。秒は省略でき（00 秒）、秒より細かい部分はマイクロ秒（6桁）まで書ける
pub fn parse_datetime(s: &str) -> Option<i64> {
    let s = s.trim();
    let (date_part, time_part) = s.split_once([' ', 'T', 't'])?;
    let days = parse_ymd(date_part.trim())?;
    let time_part = time_part.trim();
    let (hms, fraction) = match time_part.split_once('.') {
        Some((hms, f)) if (1..=6).contains(&f.len()) && f.bytes().all(|c| c.is_ascii_digit()) => {
            (hms, format!("{f:0<6}").parse::<i64>().ok()?)
        }
        Some(_) => return None,
        None => (time_part, 0),
    };
    let parts: Vec<&str> = hms.split(':').collect();
    let num = |p: &str, max: i64| {
        (p.len() == 2 && p.bytes().all(|c| c.is_ascii_digit())).then(|| p.parse::<i64>().ok()).flatten().filter(|v| *v <= max)
    };
    let (h, m, sec) = match parts.as_slice() {
        [h, m] if fraction == 0 && !time_part.contains('.') => (num(h, 23)?, num(m, 59)?, 0),
        [h, m, sec] => (num(h, 23)?, num(m, 59)?, num(sec, 59)?),
        _ => return None,
    };
    Some(days as i64 * MICROS_PER_DAY + (h * 3600 + m * 60 + sec) * 1_000_000 + fraction)
}

/// 日時（マイクロ秒）の日付の部分（1970-01-01 からの日数）。日付の範囲を超えれば None
pub fn datetime_date(micros: i64) -> Option<i32> {
    i32::try_from(micros.div_euclid(MICROS_PER_DAY)).ok()
}

/// 日時（マイクロ秒）の時・分・秒（秒より細かい部分は切り捨て）
pub fn datetime_hms(micros: i64) -> (i64, i64, i64) {
    let seconds = micros.rem_euclid(MICROS_PER_DAY) / 1_000_000;
    (seconds / 3600, seconds / 60 % 60, seconds % 60)
}

/// ナノ秒の日時を「YYYY-MM-DD HH:MM:SS.123456789」で表す（パンドラの箱の例の表示用）
pub fn format_datetime_nanos(nanos: i64) -> String {
    format_datetime_with(nanos, MICROS_PER_DAY * 1_000, 9)
}

// ---------------------------------------------------------------------------
// 単位で進める・数える（intnx / intck。リファレンス 23章）
// ---------------------------------------------------------------------------

/// 日付の単位（grain= と同じ名前。週は ISO の月曜始まり）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

/// intnx の結果の位置
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Align {
    /// 単位の初め（月初など。SAS の 'b'）
    Begin,
    /// 単位の終わり（月末など。SAS の 'e'）
    End,
    /// 同じ日（無い日はその単位の末日。SAS の 's'）
    Same,
}

impl Unit {
    /// 単位の名前（grain= と同じ。SAS の 'qtr' も受け付ける）
    pub fn from_name(name: &str) -> Option<Unit> {
        Some(match name.to_ascii_lowercase().as_str() {
            "日" | "day" => Unit::Day,
            "週" | "week" => Unit::Week,
            "月" | "month" => Unit::Month,
            "四半期" | "quarter" | "qtr" => Unit::Quarter,
            "年" | "year" => Unit::Year,
            _ => return None,
        })
    }

    /// 1単位の月数（月・四半期・年）。日・週は None
    fn months(self) -> Option<i64> {
        match self {
            Unit::Month => Some(1),
            Unit::Quarter => Some(3),
            Unit::Year => Some(12),
            Unit::Day | Unit::Week => None,
        }
    }

    /// 日付が、1970-01-01 を含む単位から数えて何番目の単位にあるか
    fn index(self, days: i32) -> i64 {
        let d = days as i64;
        match self {
            Unit::Day => d,
            Unit::Week => (d + 3).div_euclid(7), // 1969-12-29（月曜）から始まる週を 0 番目とする
            _ => {
                let (y, m, _) = civil(d);
                (y * 12 + m - 1).div_euclid(self.months().unwrap())
            }
        }
    }

    /// 何番目の単位の初日。扱える範囲を超えれば None
    fn start(self, index: i64) -> Option<i32> {
        match self {
            Unit::Day => i32::try_from(index).ok(),
            Unit::Week => i32::try_from(index.checked_mul(7)?.checked_sub(3)?).ok(),
            _ => {
                let month0 = index.checked_mul(self.months().unwrap())?;
                from_ymd(month0.div_euclid(12), month0.rem_euclid(12) + 1, 1)
            }
        }
    }
}

impl Align {
    /// 位置の名前（日本語と SAS の書き方）
    pub fn from_name(name: &str) -> Option<Align> {
        Some(match name.to_ascii_lowercase().as_str() {
            "初" | "b" | "begin" | "beginning" => Align::Begin,
            "末" | "e" | "end" => Align::End,
            "同" | "s" | "same" => Align::Same,
            _ => return None,
        })
    }
}

/// 月数を足す。日はその月の末日を超えないようにする（1月31日 + 1か月 = 2月28日）。扱える範囲を超えれば None
fn add_months(days: i32, months: i64) -> Option<i32> {
    let (y, m, d) = to_ymd(days);
    let month0 = (y * 12 + m - 1).checked_add(months)?;
    let (y2, m2) = (month0.div_euclid(12), month0.rem_euclid(12) + 1);
    from_ymd(y2, m2, d.min(days_in_month(y2, m2)))
}

/// 単位を n 個進めた日付（SAS の INTNX）。扱える範囲を超えれば None
pub fn intnx(unit: Unit, days: i32, n: i64, align: Align) -> Option<i32> {
    match align {
        Align::Same => match unit.months() {
            Some(per) => add_months(days, n.checked_mul(per)?),
            None => {
                let step = if unit == Unit::Week { n.checked_mul(7)? } else { n };
                i32::try_from((days as i64).checked_add(step)?).ok()
            }
        },
        Align::Begin => unit.start(unit.index(days).checked_add(n)?),
        Align::End => {
            let next = unit.start(unit.index(days).checked_add(n)?.checked_add(1)?)?;
            next.checked_sub(1)
        }
    }
}

/// 開始から終了までの単位の数（SAS の INTCK）。
/// continuous が false なら区切りをまたいだ回数、true なら満でいくつか
/// （intnx(単位, 開始, k, 同) が終了を超えない最大の k。終了が開始より前なら負の向きで同じ）
pub fn intck(unit: Unit, from: i32, to: i32, continuous: bool) -> i64 {
    if !continuous {
        return unit.index(to) - unit.index(from);
    }
    let diff = to as i64 - from as i64;
    match unit.months() {
        None => {
            let per = if unit == Unit::Week { 7 } else { 1 };
            diff / per // 0 の向きに切り捨て
        }
        Some(per) => {
            let (y1, m1, _) = to_ymd(from);
            let (y2, m2, _) = to_ymd(to);
            let mut k = ((y2 * 12 + m2) - (y1 * 12 + m1)) / per;
            let shifted = |k: i64| add_months(from, k * per).map_or(diff.signum() * i64::MAX, |d| d as i64);
            if diff >= 0 {
                while k > 0 && shifted(k) > to as i64 {
                    k -= 1;
                }
            } else {
                while k < 0 && shifted(k) < to as i64 {
                    k += 1;
                }
            }
            k
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 年月日と日数の変換() {
        assert_eq!(from_ymd(1970, 1, 1), Some(0));
        assert_eq!(from_ymd(2026, 1, 1), Some(20_454));
        assert_eq!(from_ymd(1969, 12, 31), Some(-1));
        assert_eq!(from_ymd(2000, 2, 29), Some(11_016));
        // 往復: 1600 年〜2400 年の毎日
        let (start, end) = (from_ymd(1600, 1, 1).unwrap(), from_ymd(2400, 12, 31).unwrap());
        let mut prev = to_ymd(start - 1);
        for d in start..=end {
            let (y, m, dd) = to_ymd(d);
            assert_eq!(from_ymd(y, m, dd), Some(d));
            // 前の日の翌日になっていること
            let next_of_prev = if prev.2 < days_in_month(prev.0, prev.1) {
                (prev.0, prev.1, prev.2 + 1)
            } else if prev.1 < 12 {
                (prev.0, prev.1 + 1, 1)
            } else {
                (prev.0 + 1, 1, 1)
            };
            assert_eq!((y, m, dd), next_of_prev);
            prev = (y, m, dd);
        }
    }

    #[test]
    fn 存在しない日付() {
        assert_eq!(from_ymd(2026, 2, 29), None);
        assert_eq!(from_ymd(2100, 2, 29), None); // 100 で割り切れる年はうるう年でない
        assert!(from_ymd(2000, 2, 29).is_some()); // 400 で割り切れる年はうるう年
        assert_eq!(from_ymd(2026, 4, 31), None);
        assert_eq!(from_ymd(2026, 13, 1), None);
        assert_eq!(from_ymd(2026, 0, 1), None);
        assert_eq!(from_ymd(2026, 1, 0), None);
        assert_eq!(from_ymd(10_000_000, 1, 1), None); // i32 の日数に収まらない
    }

    #[test]
    fn 曜日() {
        assert_eq!(weekday(from_ymd(1970, 1, 1).unwrap()), 5); // 木曜
        assert_eq!(weekday(from_ymd(2026, 12, 18).unwrap()), 6); // 金曜
        assert_eq!(weekday(from_ymd(2026, 12, 20).unwrap()), 1); // 日曜
        assert_eq!(weekday(from_ymd(1969, 12, 31).unwrap()), 4); // 水曜
    }

    #[test]
    fn iso_の週番号() {
        let w = |y, m, d| iso_week(from_ymd(y, m, d).unwrap());
        assert_eq!(w(2026, 1, 1), 1); // 木曜なので第1週
        assert_eq!(w(2025, 12, 29), 1); // 月曜。2026 年の第1週
        assert_eq!(w(2026, 1, 4), 1); // 日曜
        assert_eq!(w(2026, 1, 5), 2); // 月曜
        assert_eq!(w(2026, 12, 31), 53); // 2026 年は木曜始まりなので53週ある
        assert_eq!(w(2027, 1, 3), 53); // 日曜。まだ 2026 年の第53週
        assert_eq!(w(2027, 1, 4), 1);
        assert_eq!(w(2021, 1, 1), 53); // 金曜。2020 年の第53週
        assert_eq!(w(2019, 12, 30), 1); // 月曜。2020 年の第1週
        assert_eq!(w(1970, 1, 1), 1);
    }

    #[test]
    fn 日付の定数の読み取り() {
        assert_eq!(parse_ymd("2026-01-01"), from_ymd(2026, 1, 1));
        assert_eq!(parse_ymd("2026-1-01"), None);
        assert_eq!(parse_ymd("2026/01/01"), None);
        assert_eq!(parse_ymd("2026-02-30"), None);
        assert_eq!(parse_ymd("２０２６-01-01"), None);
        assert_eq!(format_ymd(from_ymd(2026, 3, 5).unwrap()), "2026-03-05");
    }

    fn d(s: &str) -> i32 {
        parse_ymd(s).unwrap()
    }

    #[test]
    fn intnx_の位置() {
        let f = |u, s, n, a| format_ymd(intnx(u, d(s), n, a).unwrap());
        use Align::*;
        assert_eq!(f(Unit::Month, "2026-01-31", 1, Begin), "2026-02-01");
        assert_eq!(f(Unit::Month, "2026-12-15", 1, Begin), "2027-01-01"); // 12月の翌月
        assert_eq!(f(Unit::Month, "2026-01-31", 1, Same), "2026-02-28"); // 無い日は末日
        assert_eq!(f(Unit::Month, "2026-02-10", 0, End), "2026-02-28");
        assert_eq!(f(Unit::Month, "2024-02-10", 0, End), "2024-02-29");
        assert_eq!(f(Unit::Month, "2026-03-31", -1, Same), "2026-02-28");
        assert_eq!(f(Unit::Year, "2024-02-29", -1, Same), "2023-02-28");
        assert_eq!(f(Unit::Year, "2026-07-01", 0, End), "2026-12-31");
        assert_eq!(f(Unit::Quarter, "2026-05-20", 0, Begin), "2026-04-01");
        assert_eq!(f(Unit::Quarter, "2026-05-20", 1, End), "2026-09-30");
        assert_eq!(f(Unit::Quarter, "2026-05-20", 1, Same), "2026-08-20");
        // 週は月曜始まり（2026-12-19 は土曜）
        assert_eq!(f(Unit::Week, "2026-12-19", 0, Begin), "2026-12-14");
        assert_eq!(f(Unit::Week, "2026-12-19", 0, End), "2026-12-20");
        assert_eq!(f(Unit::Week, "2026-12-21", 0, Begin), "2026-12-21");
        assert_eq!(f(Unit::Week, "2026-12-19", 1, Same), "2026-12-26");
        assert_eq!(f(Unit::Day, "2026-12-31", 1, Begin), "2027-01-01");
        assert_eq!(f(Unit::Month, "1969-12-15", 1, Begin), "1970-01-01"); // 1970 年より前
        assert_eq!(intnx(Unit::Year, d("2026-01-01"), 10_000_000, Begin), None);
    }

    #[test]
    fn intck_の数え方() {
        let f = |u, a, b, c| intck(u, d(a), d(b), c);
        // 区切りをまたいだ回数
        assert_eq!(f(Unit::Month, "2026-01-31", "2026-02-01", false), 1);
        assert_eq!(f(Unit::Month, "2026-01-01", "2026-01-31", false), 0);
        assert_eq!(f(Unit::Year, "2026-12-31", "2027-01-01", false), 1);
        assert_eq!(f(Unit::Month, "2026-03-15", "2026-01-20", false), -2);
        assert_eq!(f(Unit::Week, "2026-12-20", "2026-12-21", false), 1); // 日曜 → 月曜
        assert_eq!(f(Unit::Quarter, "2026-03-31", "2026-04-01", false), 1);
        // 満
        assert_eq!(f(Unit::Month, "2026-01-31", "2026-02-27", true), 0);
        assert_eq!(f(Unit::Month, "2026-01-31", "2026-02-28", true), 1); // 2月は 28 日が末日
        assert_eq!(f(Unit::Year, "2000-05-10", "2026-05-09", true), 25);
        assert_eq!(f(Unit::Year, "2000-05-10", "2026-05-10", true), 26);
        assert_eq!(f(Unit::Year, "2024-02-29", "2025-02-28", true), 1);
        assert_eq!(f(Unit::Month, "2026-03-15", "2026-01-20", true), -1);
        assert_eq!(f(Unit::Week, "2026-12-01", "2026-12-14", true), 1);
        assert_eq!(f(Unit::Day, "2026-12-01", "2026-12-14", true), 13);
    }
}
