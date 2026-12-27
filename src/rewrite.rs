//! AI の返事の中の「書き換え」（リファレンス 11.4）を拾い、スクリプトのどこに当たるかを調べる。
//!
//! 当てるかどうかは利用者が1つずつ決める。1か所に決まらないものは、当てずに理由を返す。

use crate::share::HIDDEN;

/// 返事に書かれた書き換え
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rewrite {
    pub before: String,
    pub after: String,
}

/// スクリプトに当てられる書き換え
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Edit {
    /// 置き換える範囲の始まりと終わり（行・桁は 1 から、桁は UTF-16）
    pub start: (usize, usize),
    pub end: (usize, usize),
    pub text: String,
    /// 当てた後のスクリプト全体
    pub result: String,
    /// 見てほしいこと（空白の違いを許して当てる、当てると構文の誤りが出る、など）
    pub notes: Vec<String>,
}

/// 返事から書き換えを拾う。チャットの画面から写すと ``` が消えることがあるので、中の印だけを見る。
/// 途中で切れているものは Err（理由）
pub fn parse(reply: &str) -> Vec<Result<Rewrite, String>> {
    let mut out = Vec::new();
    let reply = reply.replace("\r\n", "\n");
    // 今どちら側を読んでいるか（前, 後, 後の側か）
    let mut open: Option<(Vec<&str>, Vec<&str>, bool)> = None;
    let cut = || Err("書き換えが途中で切れています（返事を最後まで写してください）".to_string());
    for line in reply.lines() {
        let mark = line.trim();
        if mark.starts_with("<<<<<<<") {
            if open.replace((Vec::new(), Vec::new(), false)).is_some() {
                out.push(cut());
            }
        } else if let Some((before, after, second)) = &mut open {
            if mark.starts_with(">>>>>>>") {
                out.push(if *second { Ok(Rewrite { before: before.join("\n"), after: after.join("\n") }) } else { cut() });
                open = None;
            } else if mark == "=======" && !*second {
                *second = true;
            } else if *second {
                after.push(line);
            } else {
                before.push(line);
            }
        }
    }
    if open.is_some() {
        out.push(cut());
    }
    out
}

/// 書き換えが当たる所を調べる。当てられなければ、その理由
pub fn locate(src: &str, r: &Rewrite) -> Result<Edit, String> {
    let src = src.replace("\r\n", "\n");
    // 「前」が空なら、スクリプトの最後に足す（LIB の場所を渡していないと、「前」に書ける文が無いことがある）
    if r.before.trim().is_empty() {
        return append(&src, &r.after);
    }
    if r.before.contains(HIDDEN) || r.after.contains(HIDDEN) {
        return Err(format!("「{HIDDEN}」が入っています。渡していない場所の文なので、当てられません"));
    }
    if r.before == r.after {
        return Err("「前」と「後」が同じです".into());
    }
    let mut notes = Vec::new();
    let (from, to, after) = match place(&src, &r.before)? {
        Some((from, to, exact)) => {
            if !exact {
                notes.push("行の前後の空白だけが、元の文と違います".to_string());
            }
            (from, to, r.after.as_str())
        }
        None => {
            // 「後」の文がもうあれば、当てた後
            let done = !r.after.trim().is_empty() && matches!(place(&src, &r.after), Ok(Some(_)));
            return Err(if done { "もう当ててあります（「後」の文がスクリプトにあります）".into() } else { "「前」の文がスクリプトに見つかりません（相談した後にスクリプトを変えたか、同じ所を直すほかの書き換えを当てた後です）".into() });
        }
    };
    // 「後」が空なら、行ごと消す
    let whole = (from == 0 || src[..from].ends_with('\n')) && src[to..].starts_with('\n');
    let to = if after.is_empty() && whole { to + 1 } else { to };
    let result = format!("{}{after}{}", &src[..from], &src[to..]);
    if crate::language::check(&src).is_empty() {
        notes.extend(crate::language::check(&result).into_iter().map(|d| format!("当てると、構文の誤りが出ます（{}行目: {}）", d.line, d.message)));
    }
    Ok(Edit { start: position(&src, from), end: position(&src, to), text: after.to_string(), result, notes })
}

/// 文をスクリプトの最後に、行を分けて足す
fn append(src: &str, after: &str) -> Result<Edit, String> {
    if after.trim().is_empty() {
        return Err("「前」も「後」も空です".into());
    }
    if after.contains(HIDDEN) {
        return Err(format!("「{HIDDEN}」が入っています。渡していない場所の文なので、当てられません"));
    }
    if matches!(place(src, after), Ok(Some(_))) {
        return Err("もう当ててあります（「後」の文がスクリプトにあります）".into());
    }
    let text = format!("{}{}\n", if src.is_empty() || src.ends_with('\n') { "" } else { "\n" }, after.trim_matches('\n'));
    let result = format!("{src}{text}");
    let mut notes = Vec::new();
    if crate::language::check(src).is_empty() {
        notes.extend(crate::language::check(&result).into_iter().map(|d| format!("当てると、構文の誤りが出ます（{}行目: {}）", d.line, d.message)));
    }
    let end = position(src, src.len());
    Ok(Edit { start: end, end, text, result, notes })
}

/// 文 text がある範囲（バイト）と、一字一句同じか。無ければ None、何か所もあれば Err。
/// 行の並びとして同じ → 行の一部として同じ → 行の前後の空白だけ違う、の順に探す
fn place(src: &str, text: &str) -> Result<Option<(usize, usize, bool)>, String> {
    let text = text.trim_matches('\n');
    let mut starts = vec![0];
    starts.extend(src.match_indices('\n').map(|(i, _)| i + 1));
    let lines: Vec<&str> = src.split('\n').collect();
    let want: Vec<&str> = text.split('\n').collect();
    let by_lines = |same: &dyn Fn(&str, &str) -> bool| -> Vec<(usize, usize)> {
        if want.len() > lines.len() {
            return Vec::new();
        }
        (0..=lines.len() - want.len())
            .filter(|&i| want.iter().zip(&lines[i..]).all(|(w, l)| same(w, l)))
            .map(|i| (starts[i], starts[i + want.len() - 1] + lines[i + want.len() - 1].len()))
            .collect()
    };
    for (found, exact) in [
        (by_lines(&|w, l| w == l), true),
        (src.match_indices(text).map(|(i, m)| (i, i + m.len())).collect(), true),
        (by_lines(&|w, l| w.trim() == l.trim()), false),
    ] {
        match found[..] {
            [] => {}
            [(from, to)] => return Ok(Some((from, to, exact))),
            _ => return Err(format!("「前」の文がスクリプトに {} か所あり、どこを直すのか決まりません", found.len())),
        }
    }
    Ok(None)
}

/// バイトの位置を（行, 桁）にする（1 から。桁は UTF-16）
fn position(src: &str, at: usize) -> (usize, usize) {
    let start = src[..at].rfind('\n').map_or(0, |i| i + 1);
    (src[..at].matches('\n').count() + 1, src[start..at].encode_utf16().count() + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SRC: &str = "LIB 売上 'data';\nSTREAM 売上.売上明細;\n   GROUPBY work.合計 key=顧客ID sum=売上;\nRUN;\nSTREAM work.合計;\n   LOOKUP 売上.顧客マスタ keep=顧客名 key=顧客ID sort=desc 更新日時;\nRUN;\n";

    /// 2026-12-21 に Opus 5.5 から実際に返ってきた返事（説明は一部だけ）。同じ文を直す、別々の案が2つ入っている
    const REPLY: &str = "ログだけでは原因を1つに絞れません。\n\n## 確かめ方\n\n```書き換え\n<<<<<<< 前\n   LOOKUP 売上.顧客マスタ keep=顧客名 key=顧客ID sort=desc 更新日時;\n=======\n   LOOKUP 売上.顧客マスタ keep=顧客名 key=顧客ID sort=desc 更新日時 in=見つかった;\n   IF 顧客ID is null THEN 原因 = '売上の顧客IDがNULL';\n   ELSE IF 見つかった = 0 THEN 原因 = 'マスタに一致するIDなし';\n   ELSE IF 顧客名 is null THEN 原因 = '最新行の顧客名がNULL';\n   ELSE IF length(strip(顧客名)) = 0 THEN 原因 = '最新行の顧客名が空白';\n   ID文字数 = length(顧客ID);\n>>>>>>> 後\n```\n\n## 直し方\n\n```書き換え\n<<<<<<< 前\n   LOOKUP 売上.顧客マスタ keep=顧客名 key=顧客ID sort=desc 更新日時;\n=======\n   LOOKUP 売上.顧客マスタ keep=顧客名 key=顧客ID sort=desc 更新日時 where=(顧客名 is not null);\n>>>>>>> 後\n```\n";

    fn r(before: &str, after: &str) -> Rewrite {
        Rewrite { before: before.into(), after: after.into() }
    }

    #[test]
    fn 実際の返事を当てる() {
        let found: Vec<Rewrite> = parse(REPLY).into_iter().map(Result::unwrap).collect();
        assert_eq!(found.len(), 2);
        let first = locate(SRC, &found[0]).unwrap();
        assert_eq!((first.start.0, first.start.1, first.end.0), (6, 1, 6));
        assert!(first.notes.is_empty(), "{:?}", first.notes);
        assert!(first.result.contains("ID文字数 = length(顧客ID);\nRUN;"), "{}", first.result);
        assert!(locate(SRC, &found[1]).is_ok());
        // 1つ目を当てると、同じ文を直す2つ目は当てられない。1つ目は「もう当ててある」
        assert!(locate(&first.result, &found[1]).unwrap_err().contains("見つかりません"));
        assert!(locate(&first.result, &found[0]).unwrap_err().contains("もう当ててあります"));
        // 改行が CRLF でも、``` が消えていても同じ
        assert_eq!(locate(&SRC.replace('\n', "\r\n"), &found[0]).unwrap(), first);
        assert_eq!(parse(&REPLY.replace("```書き換え", "書き換え").replace("```", "").replace('\n', "\r\n")).len(), 2);
    }

    #[test]
    fn 当てられないものには理由を出す() {
        for (a, b, why) in [
            ("", "\n", "空"),
            ("", "LIB a '（場所は省略）';", "渡していない場所"),
            ("", "STREAM work.合計;", "もう当ててあります"),
            ("RUN;", "LIVE;", "2 か所"),
            ("無い文;", "x = 1;", "見つかりません"),
            ("LIB 売上 '（場所は省略）';", "x", "渡していない場所"),
            ("RUN;", "RUN;", "同じ"),
        ] {
            let e = locate(SRC, &r(a, b)).unwrap_err();
            assert!(e.contains(why), "{e}");
        }
        assert!(parse("<<<<<<< 前\na\n=======\nb\n")[0].is_err());
        let two = parse("<<<<<<< 前\na\n<<<<<<< 前\na\n=======\nb\n>>>>>>> 後\n");
        assert!(two[0].is_err() && two[1].is_ok());
        assert!(parse("書き換えの無い返事").is_empty());
    }

    #[test]
    fn 当て方の細かい決まり() {
        // 行の一部。桁は UTF-16
        let e = locate("/* 😀 */ x = 1;\n", &r("x = 1;", "x = 2;")).unwrap();
        assert_eq!((e.start, e.end, e.result.as_str()), ((1, 10), (1, 16), "/* 😀 */ x = 2;\n"));
        // 行として同じものを、行の一部より先に選ぶ
        assert_eq!(locate("ax;\nx;\n", &r("x;", "y;")).unwrap().result, "ax;\ny;\n");
        // 字下げだけ違う
        let e = locate(SRC, &r("GROUPBY work.合計 key=顧客ID sum=売上;\nRUN;", "   GROUPBY work.合計 key=顧客ID;\nRUN;")).unwrap();
        assert!(e.notes.iter().all(|n| !n.contains("空白")) && e.start == (3, 4), "{e:?}");
        let e = locate(SRC, &r("STREAM 売上.売上明細;\nGROUPBY work.合計 key=顧客ID sum=売上;", "STREAM 売上.売上明細;")).unwrap();
        assert!(e.notes[0].contains("空白"), "{e:?}");
        // 「後」が空なら、行ごと消す
        assert_eq!(locate("a;\nb;\nc;\n", &r("b;", "")).unwrap().result, "a;\nc;\n");
        // 「前」が空なら、最後に足す
        let e = locate("a;", &r("", "b;")).unwrap();
        assert_eq!((e.start, e.end, e.result.as_str()), ((1, 3), (1, 3), "a;\nb;\n"));
        assert_eq!(locate("a;\n", &r("", "b;")).unwrap().result, "a;\nb;\n");
        assert_eq!(locate("", &r("", "b;")).unwrap().result, "b;\n");
        // 当てると構文の誤りが出る
        assert!(locate(SRC, &r("STREAM work.合計;", "STREAM work.合計 = ;")).unwrap().notes[0].contains("構文の誤り"));
    }
}
