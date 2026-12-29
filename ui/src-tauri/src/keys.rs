//! API キーの保管。OS の資格情報の保管場所（Windows では資格情報マネージャー）に入れ、ファイルには書かない。
//!
//! 画面に返すのは「あるかどうか」だけで、しまったキーは画面に出さない。エラーの文にもキーを入れない。

use keyring::{v1::Entry, Error};

const SERVICE: &str = "etl-editor";
/// キーの名前（相手ごとに 1 つ）。画面の「API キーの管理」に並ぶ行と同じ名前（ui/src/keys.ts の KEYS）。
/// 登録できるのは、ここにあるものだけ（相手を足すときは、ここと check_for に足す）
const CLAUDE: &str = "claude";
/// YouTube Data API（Web API の定義の key = "youtube" が使う。etl_engine::api）
const YOUTUBE: &str = "youtube";
const COMPANIES: [&str; 2] = [CLAUDE, YOUTUBE];

/// 相手ごとの、写し間違いの確かめ。知らない相手のキーは、しまわない
fn check_for<'a>(company: &str, key: &'a str) -> Result<&'a str, String> {
    match company {
        CLAUDE => check(key),
        YOUTUBE => check_google(key),
        _ => Err("この相手のキーには、まだ対応していません".into()),
    }
}

fn entry(service: &str, company: &str) -> Result<Entry, String> {
    Entry::new(service, company).map_err(explain)
}

/// 保管場所の誤り。中身（キー）を含みうる種類があるので、そのまま表示しない
fn explain(e: Error) -> String {
    match e {
        Error::NoStorageAccess(_) => "資格情報の保管場所を開けませんでした".into(),
        Error::PlatformFailure(_) => "資格情報の保管場所で誤りが起きました".into(),
        _ => "資格情報の保管場所を使えませんでした".into(),
    }
}

fn load_from(service: &str, company: &str) -> Result<Option<String>, String> {
    match entry(service, company)?.get_password() {
        Ok(key) => Ok(Some(key)),
        Err(Error::NoEntry) => Ok(None),
        Err(e) => Err(explain(e)),
    }
}

fn save_to(service: &str, company: &str, key: &str) -> Result<(), String> {
    let key = check_for(company, key)?;
    entry(service, company)?.set_password(key).map_err(explain)
}

fn delete_from(service: &str, company: &str) -> Result<(), String> {
    match entry(service, company)?.delete_credential() {
        Ok(()) | Err(Error::NoEntry) => Ok(()),
        Err(e) => Err(explain(e)),
    }
}

/// 写し間違いを、しまう前に見つける
fn check(key: &str) -> Result<&str, String> {
    let key = key.trim();
    if key.is_empty() {
        return Err("キーを入れてください".into());
    }
    if key.starts_with("sk-ant-admin") {
        return Err("これは管理用のキー（Admin API）です。ふつうの API キーを入れてください".into());
    }
    if !key.starts_with("sk-ant-") {
        return Err("Claude の API キーは「sk-ant-」で始まります。写した所を確かめてください".into());
    }
    if !key.chars().all(|c| c.is_ascii_graphic()) || key.len() < 20 {
        return Err("キーの途中に空白や改行が入っているか、最後まで写せていません".into());
    }
    Ok(key)
}

/// Google の API キー（YouTube Data API）の、写し間違いの確かめ
fn check_google(key: &str) -> Result<&str, String> {
    let key = key.trim();
    if key.is_empty() {
        return Err("キーを入れてください".into());
    }
    if !key.starts_with("AIza") {
        return Err("Google の API キーは「AIza」で始まります。写した所を確かめてください（OAuth のクライアント ID ではなく、API キーを入れます）".into());
    }
    if !key.chars().all(|c| c.is_ascii_graphic()) || key.len() < 30 {
        return Err("キーの途中に空白や改行が入っているか、最後まで写せていません".into());
    }
    Ok(key)
}

/// 登録してある YouTube のキーを、エンジンに渡す（起動したときと、登録・削除の後）。
/// 環境変数には入れない（sys.env で見えてしまうため）。読めなければ、渡さない（エンジンは「キーがありません」と知らせる）
pub fn give_to_engine() {
    etl_engine::api::set_youtube_key(load_from(SERVICE, YOUTUBE).ok().flatten());
}

/// 送るときに使うキー
pub fn load() -> Result<Option<String>, String> {
    load_from(SERVICE, CLAUDE)
}

/// キーがしまってあるか（キーそのものは返さない）
#[tauri::command]
pub fn has_key() -> Result<bool, String> {
    Ok(load()?.is_some())
}

/// 「API キーの管理」に出す、相手ごとの登録の有無（名前, 登録してあるか）。キーそのものは返さない
#[tauri::command]
pub fn key_states() -> Result<Vec<(String, bool)>, String> {
    COMPANIES.iter().map(|c| Ok((c.to_string(), load_from(SERVICE, c)?.is_some()))).collect()
}

#[tauri::command]
pub fn save_key(company: String, key: String) -> Result<(), String> {
    save_to(SERVICE, &company, &key)?;
    give_to_engine();
    Ok(())
}

#[tauri::command]
pub fn delete_key(company: String) -> Result<(), String> {
    if !COMPANIES.contains(&company.as_str()) {
        return Err("この相手のキーには、まだ対応していません".into());
    }
    delete_from(SERVICE, &company)?;
    give_to_engine();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn しまって_読んで_消す() {
        // 利用者のキーに触らないよう、テスト用の名前で確かめる
        struct Clean(String);
        impl Drop for Clean {
            fn drop(&mut self) {
                let _ = delete_from(&self.0, CLAUDE);
            }
        }
        let service = Clean(format!("etl-editor-test-{}", std::process::id()));
        let s = service.0.as_str();
        assert_eq!(load_from(s, CLAUDE), Ok(None));
        save_to(s, CLAUDE, " sk-ant-test-0123456789abcdef\r\n").unwrap();
        assert_eq!(load_from(s, CLAUDE).unwrap().as_deref(), Some("sk-ant-test-0123456789abcdef"));
        delete_from(s, CLAUDE).unwrap();
        assert_eq!(load_from(s, CLAUDE), Ok(None));
        delete_from(s, CLAUDE).unwrap(); // 無いものを消しても誤りにしない
        // 知らない相手のキーは、しまわない
        assert!(save_to(s, "unknown", "sk-ant-test-0123456789abcdef").is_err());
        assert_eq!(load_from(s, "unknown"), Ok(None));
    }

    #[test]
    fn 写し間違いを知らせ_説明にキーを入れない() {
        for (key, why) in [
            ("  ", "入れてください"),
            ("sk-other-0123456789abcdef", "sk-ant-"),
            ("sk-ant-admin01-0123456789abcdef", "管理用"),
            ("sk-ant-0123456789 abcdef", "空白"),
            ("sk-ant-012", "最後まで"),
        ] {
            let e = check(key).unwrap_err();
            assert!(e.contains(why) && !e.contains("0123"), "{e}");
        }
        // Google のキー（YouTube Data API）
        // にせのキー（キーの形の文字を、そのままコードに書かない）
        let fake = format!("AIza{}", "0123456789abcdefghijklmnopqrstuvwxy");
        assert_eq!(check_google(&format!(" {fake}\n")), Ok(fake.as_str()));
        for (key, why) in [("", "入れてください"), ("0123456789.apps.googleusercontent.com", "AIza"), ("AIzaSy0123", "最後まで")] {
            let e = check_google(key).unwrap_err();
            assert!(e.contains(why) && !e.contains("0123"), "{e}");
        }
    }
}
