//! 関数 TEXT の書式（リファレンス 9章）。Excel の TEXT 関数の書式のうち、よく使うものだけ。
//! 書式は実行の前に 1 回だけ読み取り、使えない書き方はエラーにする（黙って違う形にしない）。

use crate::date;
use std::fmt::Write;

/// 読み取った書式
#[derive(Debug, Clone, PartialEq)]
pub enum Format {
    Number(NumberFormat),
    Date(Vec<Part>),
}

/// 値の種類（書式に書けるものが違う）
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Target {
    Number,
    Date,
    DateTime,
}

/// 数値の書式（#,##0.00 など）
#[derive(Debug, Clone, PartialEq)]
pub struct NumberFormat {
    before: String,
    after: String,
    /// 3 桁ごとに , を付ける
    grouping: bool,
    /// 整数部の最小の桁数（0 の数）
    min_int: usize,
    /// 小数の桁数（必ず出す数・最大の数）
    min_dec: usize,
    max_dec: usize,
    /// 書式に . があるか
    point: bool,
    /// % の書式（100 倍して表す）
    percent: bool,
}

/// 日付・日時の書式の部品
#[derive(Debug, Clone, PartialEq)]
pub enum Part {
    Literal(String),
    Year4,
    Year2,
    /// 月・日・時・分・秒。true なら 2 桁にそろえる
    Month(bool),
    Day(bool),
    Hour(bool),
    Minute(bool),
    Second(bool),
    /// 月（aaa）・月曜日（aaaa）
    WeekdayJa(bool),
    /// Mon（ddd）・Monday（dddd）
    WeekdayEn(bool),
    /// Jan（mmm）・January（mmmm）
    MonthEn(bool),
}

const WEEKDAY_JA: [&str; 7] = ["日", "月", "火", "水", "木", "金", "土"];
const WEEKDAY_EN: [&str; 7] = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
const MONTH_EN: [&str; 12] =
    ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

/// 書式を読む。使えない書き方なら、理由を返す
pub fn parse(format: &str, target: Target) -> Result<Format, String> {
    if format.is_empty() {
        return Err("書式が空です".into());
    }
    let chars = split(format)?;
    match target {
        Target::Number => parse_number(&chars).map(Format::Number),
        _ => parse_date(&chars, target).map(Format::Date),
    }
}

/// 1 文字ずつに分ける。true は、"…" や \ で「そのまま出す」と書かれた文字
fn split(format: &str) -> Result<Vec<(char, bool)>, String> {
    let mut out = Vec::new();
    let mut it = format.chars();
    while let Some(c) = it.next() {
        match c {
            '"' => loop {
                match it.next() {
                    Some('"') => break,
                    Some(c) => out.push((c, true)),
                    None => return Err("「\"」が閉じていません".into()),
                }
            },
            '\\' => out.push((it.next().ok_or("「\\」の後に文字がありません")?, true)),
            c => out.push((c, false)),
        }
    }
    Ok(out)
}

/// 囲まずにそのまま出せる文字か（英数字と、Excel の書式で意味のある記号のほか）
fn plain(c: char) -> bool {
    !c.is_ascii() || " -+()/:,.$'!&=~{}<>^|`".contains(c)
}

fn unusable(c: char, what: &str, usable: &str) -> String {
    match c {
        ';' => "「;」（正の数と負の数の書き分け）は使えません。IF で分けて書きます".into(),
        '[' | ']' => "「[ ]」（色や条件、24 時間を超える時間）は使えません".into(),
        _ => format!("{what}の書式に「{c}」は使えません（使えるのは {usable}。文字をそのまま出すなら \"{c}\" と囲みます）"),
    }
}

const NUMBER_USABLE: &str = "0 # , . %";

fn parse_number(chars: &[(char, bool)]) -> Result<NumberFormat, String> {
    let mut f = NumberFormat {
        before: String::new(),
        after: String::new(),
        grouping: false,
        min_int: 0,
        min_dec: 0,
        max_dec: 0,
        point: false,
        percent: false,
    };
    let digit = |&(c, literal): &(char, bool)| !literal && matches!(c, '0' | '#');
    let first = chars.iter().position(digit).ok_or("数値の書式には、数字の場所を示す 0 か # が必要です（例: '#,##0'）")?;
    // 「.00」のように、. から始まる書式
    let start = if first > 0 && chars[first - 1] == ('.', false) { first - 1 } else { first };
    let in_body = |x: &(char, bool)| !x.1 && matches!(x.0, '0' | '#' | ',' | '.');
    let end = start + chars[start..].iter().take_while(|x| in_body(x)).count();

    let body: String = chars[start..end].iter().map(|x| x.0).collect();
    let (int, dec) = match body.split_once('.') {
        Some((i, d)) => {
            f.point = true;
            (i, d)
        }
        None => (body.as_str(), ""),
    };
    if dec.contains('.') {
        return Err("「.」は 1 つだけ書けます".into());
    }
    if int.ends_with(',') || dec.contains(',') {
        return Err("「,」は、整数の桁の間に書きます（例: '#,##0'。千円単位にするなら、先に 1000 で割ります）".into());
    }
    f.grouping = int.contains(',');
    let int = int.replace(',', "");
    if int.contains("0#") || dec.contains("#0") {
        return Err("「#」は、「0」より外側に書きます（例: '#,##0.0#'）".into());
    }
    f.min_int = int.matches('0').count();
    f.min_dec = dec.matches('0').count();
    f.max_dec = dec.len();

    for (i, &(c, literal)) in chars.iter().enumerate() {
        if (start..end).contains(&i) {
            continue;
        }
        if !literal {
            match c {
                '%' if f.percent => return Err("「%」は 1 つだけ書けます".into()),
                '%' => f.percent = true,
                '0' | '#' => return Err("数字の場所（0 や #）は、1 か所にまとめて書きます".into()),
                '/' | ':' | ',' | '.' => return Err(unusable(c, "数値", NUMBER_USABLE)),
                c if !plain(c) => return Err(unusable(c, "数値", NUMBER_USABLE)),
                _ => {}
            }
        }
        if i < start { &mut f.before } else { &mut f.after }.push(c);
    }
    Ok(f)
}

const DATE_USABLE: &str = "yyyy yy mm m dd d aaa aaaa";
const DATETIME_USABLE: &str = "yyyy yy mm m dd d aaa aaaa hh h mm m ss s";

fn parse_date(chars: &[(char, bool)], target: Target) -> Result<Vec<Part>, String> {
    let (what, usable) = if target == Target::Date { ("日付", DATE_USABLE) } else { ("日時", DATETIME_USABLE) };
    let mut parts: Vec<Part> = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let (c, literal) = chars[i];
        if literal || !c.is_ascii_alphabetic() {
            if !literal && !plain(c) {
                return Err(unusable(c, what, usable));
            }
            match parts.last_mut() {
                Some(Part::Literal(s)) => s.push(c),
                _ => parts.push(Part::Literal(c.to_string())),
            }
            i += 1;
            continue;
        }
        // 同じ英字の続き（大文字と小文字は区別しない）
        let lower = c.to_ascii_lowercase();
        let n = chars[i..].iter().take_while(|x| !x.1 && x.0.to_ascii_lowercase() == lower).count();
        let part = match (lower, n) {
            ('y', 4) => Part::Year4,
            ('y', 2) => Part::Year2,
            ('m', 1 | 2) => Part::Month(n == 2),
            ('m', 3 | 4) => Part::MonthEn(n == 4),
            ('d', 1 | 2) => Part::Day(n == 2),
            ('d', 3 | 4) => Part::WeekdayEn(n == 4),
            ('a', 3 | 4) => Part::WeekdayJa(n == 4),
            ('h', 1 | 2) => Part::Hour(n == 2),
            ('s', 1 | 2) => Part::Second(n == 2),
            _ => {
                let word: String = chars[i..i + n].iter().map(|x| x.0).collect();
                return Err(format!("{what}の書式に「{word}」は使えません（使えるのは {usable}。文字をそのまま出すなら \"{word}\" と囲みます）"));
            }
        };
        if target == Target::Date && matches!(part, Part::Hour(_) | Part::Second(_)) {
            return Err(format!("日付には時刻が無いので、書式に「{c}」は使えません（時刻は、日時の値にだけあります）"));
        }
        parts.push(part);
        i += n;
    }
    // m・mm は、時のすぐ後か、秒のすぐ前なら「分」（Excel と同じ。間の記号は数えない）
    let fields: Vec<usize> = (0..parts.len()).filter(|&i| !matches!(parts[i], Part::Literal(_))).collect();
    if fields.is_empty() {
        return Err(format!("{what}の書式には、年・月・日などの場所が必要です（使えるのは {usable}。例: 'yyyy/mm/dd'）"));
    }
    for (k, &i) in fields.iter().enumerate() {
        if let Part::Month(two) = parts[i] {
            let after_hour = k > 0 && matches!(parts[fields[k - 1]], Part::Hour(_));
            let before_second = fields.get(k + 1).is_some_and(|&j| matches!(parts[j], Part::Second(_)));
            if after_hour || before_second {
                parts[i] = Part::Minute(two);
            }
        }
    }
    Ok(parts)
}

impl NumberFormat {
    pub fn int(&self, v: i64, out: &mut String) {
        self.digits(v < 0, &v.unsigned_abs().to_string(), "", out);
    }

    pub fn float(&self, v: f64, out: &mut String) {
        if !v.is_finite() {
            let _ = write!(out, "{v}");
            return;
        }
        // 画面に出る 10 進の数字のままで四捨五入する（1.005 を 0.00 にすると 1.01。2 進の誤差で 1.00 にしない）
        let shown = v.abs().to_string();
        let (int, dec) = shown.split_once('.').unwrap_or((&shown, ""));
        self.digits(v < 0.0, int, dec, out);
    }

    /// 10 進の数字（整数部・小数部）から組み立てる
    fn digits(&self, negative: bool, int: &str, dec: &str, out: &mut String) {
        // 小数点の位置を int_len で持つ、1 つの数字の並びにする
        let mut d: Vec<u8> = int.bytes().chain(dec.bytes()).map(|b| b - b'0').collect();
        let mut int_len = int.len();
        if self.percent {
            int_len += 2;
        }
        // 四捨五入（0.5 は 0 から遠い方へ）
        let keep = int_len + self.max_dec;
        let up = d.get(keep).is_some_and(|&x| x >= 5);
        d.resize(keep, 0);
        if up {
            let mut carry = true;
            for x in d.iter_mut().rev() {
                if *x < 9 {
                    *x += 1;
                    carry = false;
                    break;
                }
                *x = 0;
            }
            if carry {
                d.insert(0, 1);
                int_len += 1;
            }
        }
        let (int, dec) = d.split_at(int_len);
        let int = &int[int.iter().position(|&x| x != 0).unwrap_or(int.len())..];
        let dec_len = dec.iter().rposition(|&x| x != 0).map_or(0, |p| p + 1).max(self.min_dec);
        // 丸めて 0 になった負の数に、- は付けない
        if negative && d.iter().any(|&x| x != 0) {
            out.push('-');
        }
        out.push_str(&self.before);
        let width = int.len().max(self.min_int);
        for i in 0..width {
            let left = width - i;
            if self.grouping && i > 0 && left % 3 == 0 {
                out.push(',');
            }
            out.push(if left > int.len() { '0' } else { (int[int.len() - left] + b'0') as char });
        }
        if self.point {
            out.push('.');
        }
        dec[..dec_len].iter().for_each(|&x| out.push((x + b'0') as char));
        out.push_str(&self.after);
    }
}

/// 日付（と、日時なら時・分・秒）を書式で表す
pub fn date_text(parts: &[Part], days: i32, (h, mi, s): (i64, i64, i64), out: &mut String) {
    let (y, m, d) = date::to_ymd(days);
    let weekday = date::weekday(days) as usize - 1;
    let mut number = |v: i64, two: bool, out: &mut String| {
        let _ = if two { write!(out, "{v:02}") } else { write!(out, "{v}") };
    };
    for part in parts {
        match part {
            Part::Literal(s) => out.push_str(s),
            Part::Year4 => {
                let _ = write!(out, "{y:04}");
            }
            Part::Year2 => number(y.rem_euclid(100), true, out),
            Part::Month(two) => number(m, *two, out),
            Part::Day(two) => number(d, *two, out),
            Part::Hour(two) => number(h, *two, out),
            Part::Minute(two) => number(mi, *two, out),
            Part::Second(two) => number(s, *two, out),
            Part::WeekdayJa(long) => {
                out.push_str(WEEKDAY_JA[weekday]);
                if *long {
                    out.push_str("曜日");
                }
            }
            Part::WeekdayEn(long) => out.push_str(if *long { WEEKDAY_EN[weekday] } else { &WEEKDAY_EN[weekday][..3] }),
            Part::MonthEn(long) => {
                let name = MONTH_EN[m as usize - 1];
                out.push_str(if *long { name } else { &name[..3] });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn num(v: f64, f: &str) -> String {
        let Format::Number(n) = parse(f, Target::Number).unwrap() else { unreachable!() };
        let mut s = String::new();
        n.float(v, &mut s);
        // 整数で渡しても同じ
        if v.fract() == 0.0 && v.abs() < 1e15 {
            let mut t = String::new();
            n.int(v as i64, &mut t);
            assert_eq!(s, t, "{v} {f}");
        }
        s
    }

    #[test]
    fn 数値の書式() {
        for (v, f, want) in [
            (1234567.0, "#,##0", "1,234,567"),
            (123.0, "#,##0", "123"),
            (1000.0, "#,##0", "1,000"),
            (0.0, "#,##0", "0"),
            (-1234.0, "#,##0", "-1,234"),
            (1234.5, "#,##0", "1,235"),
            (999.5, "#,##0", "1,000"),
            (12.5, "0.00", "12.50"),
            (1.005, "0.00", "1.01"),
            (2.5, "0", "3"),
            (-2.5, "0", "-3"),
            (-0.4, "0", "0"),
            (0.1234, "0.0%", "12.3%"),
            (0.285, "0%", "29%"),
            (12.0, "0%", "1200%"),
            (0.004, "0%", "0%"),
            (7.0, "000", "007"),
            (-7.0, "000", "-007"),
            (12345.0, "000", "12345"),
            (7.0, "0,000", "0,007"),
            (1.5, "0.0##", "1.5"),
            (1.23456, "0.0##", "1.235"),
            (1.0, "0.0##", "1.0"),
            (0.0, "#", ""),
            (0.5, ".00", ".50"),
            (1234.0, "¥#,##0", "¥1,234"),
            (-1234.0, "¥#,##0", "-¥1,234"),
            (1234.0, "#,##0円", "1,234円"),
            (12.0, "0\"kg\"", "12kg"),
            (12.0, "No\\.0".trim_start_matches("No"), ".12"),
            (1e21, "0", "1000000000000000000000"),
            (1e-9, "0.00", "0.00"),
            (9.999, "0.00", "10.00"),
            (0.999, "0%", "100%"),
        ] {
            assert_eq!(num(v, f), want, "{v} {f}");
        }
        let Format::Number(n) = parse("#,##0", Target::Number).unwrap() else { unreachable!() };
        let mut s = String::new();
        n.int(i64::MIN, &mut s);
        assert_eq!(s, "-9,223,372,036,854,775,808");
    }

    #[test]
    fn 日付と日時の書式() {
        let f = |f: &str, target, hms| {
            let Format::Date(p) = parse(f, target).unwrap() else { unreachable!() };
            let mut s = String::new();
            date_text(&p, date::from_ymd(2026, 1, 5).unwrap(), hms, &mut s);
            s
        };
        for (fmt, want) in [
            ("yyyy/mm/dd", "2026/01/05"),
            ("yyyymmdd", "20260105"),
            ("YYYY-MM", "2026-01"),
            ("yy.m.d", "26.1.5"),
            ("m月d日(aaa)", "1月5日(月)"),
            ("yyyy年m月 aaaa", "2026年1月 月曜日"),
            ("ddd, dd mmm yyyy", "Mon, 05 Jan 2026"),
            ("dddd mmmm", "Monday January"),
        ] {
            assert_eq!(f(fmt, Target::Date, (0, 0, 0)), want, "{fmt}");
        }
        for (fmt, want) in [
            ("yyyy/mm/dd hh:mm:ss", "2026/01/05 09:03:07"),
            ("h:m", "9:3"),
            ("mm:ss", "03:07"), // 秒のすぐ前なら分
            ("hh時mm分 mm月", "09時03分 01月"),
            ("yyyy-mm-dd\"T\"hh:mm", "2026-01-05T09:03"),
        ] {
            assert_eq!(f(fmt, Target::DateTime, (9, 3, 7)), want, "{fmt}");
        }
    }

    #[test]
    fn 使えない書式() {
        for (f, target, want) in [
            ("", Target::Number, "書式が空"),
            ("円", Target::Number, "0 か # が必要"),
            ("#,##0;(#,##0)", Target::Number, "IF で分けて"),
            ("[Red]0", Target::Number, "色や条件"),
            ("#,##0,", Target::Number, "1000 で割ります"),
            ("0.0.0", Target::Number, "1 つだけ"),
            ("0-0", Target::Number, "1 か所にまとめて"),
            ("0#", Target::Number, "外側に書きます"),
            ("0.00E+00", Target::Number, "「E」は使えません"),
            ("yyyy", Target::Number, "0 か # が必要"),
            ("0\"円", Target::Number, "閉じていません"),
            ("0%%", Target::Number, "1 つだけ"),
            ("yyyy/mm/dd hh:mm", Target::Date, "日付には時刻が無い"),
            ("yyy", Target::Date, "「yyy」は使えません"),
            ("ggge年", Target::Date, "「ggg」は使えません"),
            ("#,##0", Target::Date, "「#」は使えません"),
            ("[h]:mm", Target::DateTime, "24 時間を超える"),
            ("hh:mm AM/PM", Target::DateTime, "「A」は使えません"),
            ("//", Target::Date, "場所が必要"),
        ] {
            let e = parse(f, target).unwrap_err();
            assert!(e.contains(want), "{f}: {e}");
        }
    }
}
