//! AI に相談の「送る」。返事を少しずつ画面に送る。
//!
//! 会社ごとの送り方は別のファイルに置く（今は claude.rs だけ）。見本の返事は、外には何も送らない。

use std::sync::Mutex;
use std::time::Duration;

use etl_engine::rewrite::{locate, Rewrite};
use tauri::ipc::Channel;
use tauri::State;
use tokio::sync::watch;

use crate::{claude, keys};

/// 今の相談を止める合図
#[derive(Default)]
pub struct AiState(Mutex<Option<watch::Sender<bool>>>);

/// 返事の全文（途中で止めたら、そこまで）
#[derive(serde::Serialize)]
pub struct AiReply {
    text: String,
    /// 最後まで届いた（利用者が止めていない）
    done: bool,
    /// 受け取れなかった・途中で切れた理由
    problem: Option<String>,
    /// 実際にかかった費用
    cost: Option<String>,
}

/// 相談を送り、返事を reply に少しずつ流す。markdown が無ければ見本の返事を流す。流した分は画面に遅れて届くことがあるので、最後に全文も返す
#[tauri::command]
pub async fn ask_ai(source: String, markdown: Option<String>, reply: Channel<String>, ai: State<'_, AiState>) -> Result<AiReply, String> {
    let (tx, stop) = watch::channel(false);
    // 前の相談が残っていれば止める
    if let Some(old) = ai.0.lock().unwrap().replace(tx) {
        let _ = old.send(true);
    }
    let text = Mutex::new(String::new());
    let send = |piece: String| {
        text.lock().unwrap().push_str(&piece);
        let _ = reply.send(piece);
    };
    let meter = claude::Meter::default();
    let result = match markdown {
        None => until_stopped(stop, async {
            stream_sample(&source, Duration::from_millis(25), send).await;
            Ok(())
        })
        .await,
        Some(markdown) => {
            let key = keys::load()?.ok_or("API キーがありません。「ヘルプ → API キーの管理…」で登録してください")?;
            let client = anthropic::Client::new(key).map_err(|_| "API キーを使えませんでした。入れ直してください")?;
            until_stopped(stop, claude::ask(&client, &markdown, &meter, send)).await
        }
    };
    let done = result.is_some();
    let failure = result.and_then(Result::err);
    let mut text = text.into_inner().unwrap();
    if failure.as_ref().is_some_and(|f| f.refused) {
        text.clear();
    }
    Ok(AiReply { text, done, problem: failure.map(|f| f.why), cost: meter.text(done) })
}

/// 送る前に出す、費用の目安（外には何も送らない）
#[tauri::command]
pub fn estimate_ai(markdown: String) -> String {
    claude::estimate(&markdown)
}

#[tauri::command]
pub fn stop_ai(ai: State<'_, AiState>) {
    if let Some(tx) = ai.0.lock().unwrap().take() {
        let _ = tx.send(true);
    }
}

/// 止める合図が来たら、続きを捨てて None を返す
async fn until_stopped<T>(mut stop: watch::Receiver<bool>, work: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        r = work => Some(r),
        _ = stop.wait_for(|s| *s) => None,
    }
}

async fn stream_sample(source: &str, wait: Duration, send: impl Fn(String)) {
    let text: Vec<char> = sample(source).chars().collect();
    for piece in text.chunks(6) {
        tokio::time::sleep(wait).await;
        send(piece.iter().collect());
    }
}

/// 見本の返事。今のスクリプトに当てられる書き換えを1つ入れる（STREAM の上に注釈を足すだけ）
fn sample(source: &str) -> String {
    let mut out = "これは見本の返事です。AI には何も送っていません。\n\n".to_string();
    let rewrite = source.lines().filter(|l| l.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("STREAM"))).find_map(|line| {
        let r = Rewrite { before: line.into(), after: format!("/* 見本の書き換えで足した注釈 */\n{line}") };
        locate(source, &r).ok().map(|_| r)
    });
    match rewrite {
        Some(r) => out += &format!("最初の STREAM の上に、注釈を1行足す書き換えです。\n\n```書き換え\n<<<<<<< 前\n{}\n=======\n{}\n>>>>>>> 後\n```\n", r.before, r.after),
        None => out += "スクリプトに STREAM が見つからないので、書き換えの見本はありません。\n",
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 見本の相談（tests/consult.rs が target/tmp_work/consult に書き出した 番号.ask.md）を、登録してある API キーで Claude に送り、
    /// 返事を 番号.reply.md に書く。費用がかかるので、ふだんは動かさない。もう返事のあるものは送らない
    #[test]
    #[ignore]
    fn 相談の見本を実際に送る() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp_work/consult");
        let mut asks: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()).filter(|p| p.to_string_lossy().ends_with(".ask.md")).collect();
        asks.sort();
        let key = keys::load().unwrap().expect("API キーが登録してあること");
        let client = anthropic::Client::new(key).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for ask in asks {
            let reply = std::path::PathBuf::from(ask.to_string_lossy().replace(".ask.md", ".reply.md"));
            if reply.exists() {
                continue;
            }
            let markdown = std::fs::read_to_string(&ask).unwrap();
            let text = Mutex::new(String::new());
            let meter = claude::Meter::default();
            let result = rt.block_on(claude::ask(&client, &markdown, &meter, |piece| text.lock().unwrap().push_str(&piece)));
            let name = ask.file_name().unwrap().to_string_lossy().into_owned();
            println!("{name}: {} {:?}", meter.text(true).unwrap_or_default(), result.as_ref().err().map(|f| &f.why));
            if result.is_ok() {
                std::fs::write(&reply, text.into_inner().unwrap()).unwrap();
            }
        }
    }

    #[test]
    fn 見本の返事は今のスクリプトに当てられる() {
        let src = "LIB a 'x';\r\nstream a.b;\r\nRUN;\r\n";
        let found = etl_engine::rewrite::parse(&sample(src));
        let edit = locate(src, found[0].as_ref().unwrap()).unwrap();
        assert!(edit.notes.is_empty() && edit.result.contains("注釈 */\nstream a.b;"), "{edit:?}");
        assert!(etl_engine::rewrite::parse(&sample("あいう")).is_empty());
    }

    #[test]
    fn 返事は途中で止められる() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        rt.block_on(async {
            let got = Mutex::new(String::new());
            let send = |t: String| got.lock().unwrap().push_str(&t);
            let (_tx, stop) = watch::channel(false);
            assert!(until_stopped(stop, stream_sample("STREAM a.b;", Duration::ZERO, send)).await.is_some());
            assert_eq!(*got.lock().unwrap(), sample("STREAM a.b;"));

            got.lock().unwrap().clear();
            let (tx, stop) = watch::channel(false);
            let (done, _) = tokio::join!(until_stopped(stop, stream_sample("STREAM a.b;", Duration::from_millis(20), send)), async {
                tokio::time::sleep(Duration::from_millis(70)).await;
                tx.send(true).unwrap();
            });
            let got = got.lock().unwrap();
            assert!(done.is_none() && !got.is_empty() && got.len() < sample("STREAM a.b;").len());
        });
    }
}
