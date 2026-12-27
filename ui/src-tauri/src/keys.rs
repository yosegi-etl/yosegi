//! API キーの保管。OS の資格情報の保管場所（Windows では資格情報マネージャー）に入れ、ファイルには書かない。
//!
//! 画面に返すのは「あるかどうか」だけで、しまったキーは画面に出さない。エラーの文にもキーを入れない。

use keyring::{v1::Entry, Error};

const SERVICE: &str = "etl-editor";
/// 会社の名前（会社ごとに1つ）
const CLAUDE: &str = "claude";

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
    entry(service, company)?.set_password(check(key)?).map_err(explain)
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

/// 送るときに使うキー
pub fn load() -> Result<Option<String>, String> {
    load_from(SERVICE, CLAUDE)
}

/// キーがしまってあるか（キーそのものは返さない）
#[tauri::command]
pub fn has_key() -> Result<bool, String> {
    Ok(load()?.is_some())
}

#[tauri::command]
pub fn save_key(key: String) -> Result<(), String> {
    save_to(SERVICE, CLAUDE, &key)
}

#[tauri::command]
pub fn delete_key() -> Result<(), String> {
    delete_from(SERVICE, CLAUDE)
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
    }
}
