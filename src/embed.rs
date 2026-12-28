//! 文の埋め込み（文字列 → ベクトル）の仮想データセット（.ysgio の type = "embedding" の定義。リファレンス 19章）。
//!
//! ```text
//! type = "embedding"
//! model = "minishlab/potion-multilingual-128M"
//! ```
//!
//! - 列は `text`（key= の引数。文字列）と `vector`（ベクトル）。1回の呼び出しで1行を返す。
//! - モデルは Model2Vec の形式（単語のかけらごとのベクトルを表から引いて平均する。AI の計算をしないので速い）。
//! - model= のモデルは、実行ファイルと同じフォルダの `model` フォルダに置く。無ければ、初めて使うときに
//!   Hugging Face から取得する（送るのはモデルの名前だけ。データの文字列は送らない）。
//! - path= は、手で置いたモデルのフォルダ（ネットにつながらない PC 用）。定義ファイルのフォルダから見た場所。

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

use datafusion::error::{DataFusionError, Result};
use futures::StreamExt;
use model2vec_rs::model::StaticModel;

use crate::parser::{parse_embed_def, EmbedDef};
use crate::value::Value;

/// モデルを作るファイル（この3つがそろっていれば、取得済み）
const FILES: [&str; 3] = ["config.json", "tokenizer.json", "model.safetensors"];

/// モデルの取得元
const HUB: &str = "https://huggingface.co";

fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

fn file_name(path: &Path) -> String {
    path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default()
}

/// .ysgio を読み、埋め込みの定義なら返す（ほかの定義なら None）。エラーにはファイル名を付ける
pub fn load_def(path: &Path) -> Result<Option<EmbedDef>> {
    let src = std::fs::read_to_string(path)
        .map_err(|e| plan_err(format!("仮想データセットの定義「{}」を読めません: {e}", path.display())))?;
    let def = parse_embed_def(&src).map_err(|e| plan_err(format!("{}: {e}", file_name(path))))?;
    if let Some(EmbedDef { model: Some(model), .. }) = &def {
        check_model_name(model).map_err(|m| plan_err(format!("{}: {m}", file_name(path))))?;
    }
    Ok(def)
}

/// model= の名前は「作者/モデル名」（フォルダの名前と取得先の場所に使うので、使える文字を限る）
fn check_model_name(model: &str) -> std::result::Result<(), String> {
    let part_ok = |p: &str| !p.is_empty() && !p.starts_with('.') && p.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    match model.split('/').collect::<Vec<_>>().as_slice() {
        [owner, name] if part_ok(owner) && part_ok(name) => Ok(()),
        _ => Err(format!("model = は「作者/モデル名」の形で書きます（半角の英数字と - _ . だけ。例: minishlab/potion-multilingual-128M。「{model}」があります）")),
    }
}

/// モデルを置く親のフォルダ（実行ファイルと同じフォルダの model）
pub fn model_root() -> Result<PathBuf> {
    let exe = std::env::current_exe().map_err(|e| plan_err(format!("実行ファイルの場所が分かりません: {e}")))?;
    Ok(exe.parent().unwrap_or(Path::new(".")).join("model"))
}

/// 定義が指すモデルのフォルダ
pub fn model_folder(def_path: &Path, def: &EmbedDef) -> Result<PathBuf> {
    match (&def.path, &def.model) {
        (Some(path), _) => Ok(def_path.parent().unwrap_or(Path::new(".")).join(path)),
        (None, Some(model)) => Ok(model.split('/').fold(model_root()?, |dir, part| dir.join(part))),
        (None, None) => Err(plan_err("文の埋め込みの定義に model = も path = もありません".into())),
    }
}

/// 結果の列の名前と型の表示（エディタの補完・ホバー、--parse-only の表示用。モデルがまだ無ければ長さは出さない）。
/// 先頭の text が key= の引数
pub fn describe(def_path: &Path, def: &EmbedDef) -> Vec<(String, String)> {
    let dim = model_folder(def_path, def).ok().and_then(|folder| dim_of(&folder));
    let vector = dim.map_or("ベクトル".to_string(), |n| crate::value::Kind::Vector(n).label());
    vec![("text".into(), crate::value::Kind::Str.label()), ("vector".into(), vector)]
}

/// モデルのファイルがそろっているか
fn is_ready(folder: &Path) -> bool {
    FILES.iter().all(|f| folder.join(f).is_file())
}

/// モデルのベクトルの長さ（model.safetensors の見出しだけを読む。モデルが無い・読めないなら None）
pub fn dim_of(folder: &Path) -> Option<usize> {
    use std::io::Read;
    let mut file = std::fs::File::open(folder.join("model.safetensors")).ok()?;
    let mut len = [0u8; 8];
    file.read_exact(&mut len).ok()?;
    let len = usize::try_from(u64::from_le_bytes(len)).ok().filter(|n| *n <= 16 * 1024 * 1024)?;
    let mut header = vec![0u8; len];
    file.read_exact(&mut header).ok()?;
    let header: serde_json::Value = serde_json::from_slice(&header).ok()?;
    let tensor = ["embeddings", "0", "embedding.weight"].iter().find_map(|name| header.get(name))?;
    usize::try_from(tensor.get("shape")?.as_array()?.get(1)?.as_u64()?).ok()
}

/// 読み込んだモデル（埋め込みの仮想データセットの実体）
pub struct EmbedVds {
    /// データセット名（例: ai.埋め込み）
    pub name: String,
    /// ベクトルの長さ
    pub dim: usize,
    /// 作るベクトルの出自（モデルの名前と、モデルのファイルの中身のハッシュ）
    pub origin: crate::value::Origin,
    model: Arc<StaticModel>,
}

impl std::fmt::Debug for EmbedVds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "EmbedVds({}, {})", self.name, self.dim)
    }
}

impl EmbedVds {
    /// 文字列をベクトルにする（空文字は NULL）
    pub fn embed(&self, text: &str) -> Value {
        if text.is_empty() {
            return Value::Null;
        }
        Value::Vector(Arc::from(self.model.encode_single(text)))
    }
}

/// 読み込み済みのモデル（フォルダごと）。使っているステップが無くなれば、メモリから下ろす
static LOADED: Mutex<Vec<(PathBuf, Weak<StaticModel>)>> = Mutex::new(Vec::new());

fn load_model(folder: &Path) -> Result<Arc<StaticModel>> {
    let mut loaded = LOADED.lock().unwrap_or_else(|e| e.into_inner());
    loaded.retain(|(_, m)| m.strong_count() > 0);
    if let Some(model) = loaded.iter().find(|(p, _)| p == folder).and_then(|(_, m)| m.upgrade()) {
        return Ok(model);
    }
    let model = StaticModel::from_pretrained(folder, None, None, None)
        .map_err(|e| plan_err(format!("モデル「{}」を読めません: {e:#}", folder.display())))?;
    let model = Arc::new(model);
    loaded.push((folder.to_path_buf(), Arc::downgrade(&model)));
    Ok(model)
}

/// 調べ済みのモデルのハッシュ（フォルダ・3つのファイルの大きさと更新日時ごと）。同じ実行の中では、1回だけ計算する
static HASHED: Mutex<Vec<(PathBuf, Vec<(u64, Option<std::time::SystemTime>)>, String)>> = Mutex::new(Vec::new());

/// モデルのファイル（FILES の3つ。この順）の中身の SHA-256（16進）。
/// モデルの名前が同じでも、中身が少しでも違えば別の値になる（版の違いを見分ける）
fn model_hash(folder: &Path) -> Result<String> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let fail = |e: std::io::Error| plan_err(format!("モデル「{}」を読めません: {e}", folder.display()));
    let stamp = FILES
        .iter()
        .map(|f| std::fs::metadata(folder.join(f)).map(|m| (m.len(), m.modified().ok())))
        .collect::<std::io::Result<Vec<_>>>()
        .map_err(fail)?;
    let mut hashed = HASHED.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((_, _, hash)) = hashed.iter().find(|(p, s, _)| p == folder && *s == stamp) {
        return Ok(hash.clone());
    }
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    for name in FILES {
        let mut file = std::fs::File::open(folder.join(name)).map_err(fail)?;
        loop {
            let n = file.read(&mut buffer).map_err(fail)?;
            if n == 0 {
                break;
            }
            hasher.update(&buffer[..n]);
        }
    }
    let hash: String = hasher.finalize().iter().map(|b| format!("{b:02x}")).collect();
    hashed.retain(|(p, _, _)| p != folder);
    hashed.push((folder.to_path_buf(), stamp, hash.clone()));
    Ok(hash)
}

/// 埋め込みの定義を開く。model= のモデルが無ければ取得する（進み具合は log に知らせる）
pub async fn open(name: &str, def_path: &Path, def: &EmbedDef, log: &(dyn Fn(&str) + Send + Sync)) -> Result<EmbedVds> {
    let file = file_name(def_path);
    let folder = model_folder(def_path, def)?;
    if !is_ready(&folder) {
        match &def.model {
            Some(model) => download(model, &folder, log).await.map_err(|m| plan_err(format!("{file}: {m}")))?,
            None => {
                return Err(plan_err(format!(
                    "{file}: path= のフォルダ「{}」に、モデルのファイル（{}）がそろっていません",
                    folder.display(),
                    FILES.join(" / ")
                )));
            }
        }
    }
    let (model, sha256) = {
        let folder = folder.clone();
        tokio::task::spawn_blocking(move || Ok::<_, DataFusionError>((load_model(&folder)?, model_hash(&folder)?)))
            .await
            .map_err(|e| plan_err(format!("モデルの読み込みが止まりました: {e}")))?
            .map_err(|e| plan_err(format!("{file}: {}", e.message())))?
    };
    // 出自の名前: model = の名前。path = で置いたモデルは、フォルダの名前
    let model_name = def.model.clone().unwrap_or_else(|| file_name(&folder));
    Ok(EmbedVds { name: name.to_string(), dim: model.dim(), origin: crate::value::Origin { model: model_name, sha256 }, model })
}

/// モデルのファイルを取得して folder に置く（途中のファイルは .part。そろってから名前を変える）
async fn download(model: &str, folder: &Path, log: &(dyn Fn(&str) + Send + Sync)) -> std::result::Result<(), String> {
    let fail = |what: &str, e: &dyn std::fmt::Display| {
        format!(
            "モデル「{model}」を取得できません（{what}: {e}）。ネットにつながらない PC では、別の PC で取得した {} を「{}」に置きます",
            FILES.join(" / "),
            folder.display()
        )
    };
    let result = download_files(model, folder, log, &fail).await;
    if result.is_err() {
        // 1つも取得できなかったときは、空のフォルダを残さない（中身があれば消えない）
        let _ = std::fs::remove_dir(folder);
    }
    result
}

async fn download_files(
    model: &str,
    folder: &Path,
    log: &(dyn Fn(&str) + Send + Sync),
    fail: &dyn Fn(&str, &dyn std::fmt::Display) -> String,
) -> std::result::Result<(), String> {
    std::fs::create_dir_all(folder).map_err(|e| fail("フォルダを作れません", &e))?;
    let client = reqwest::Client::builder().user_agent("etl_engine").build().map_err(|e| fail("通信の準備", &e))?;
    log(&format!("モデル「{model}」を取得します（初めて使うときだけ。置き場: {}）", folder.display()));
    let mut total_bytes = 0u64;
    for name in FILES {
        if folder.join(name).is_file() {
            continue;
        }
        let url = format!("{HUB}/{model}/resolve/main/{name}");
        let response = client.get(&url).send().await.map_err(|e| fail(name, &e))?;
        // 無い名前には 401 か 404 が返る
        if matches!(response.status().as_u16(), 401 | 404) {
            return Err(format!("モデル「{model}」が見つかりません（model= の名前を確かめてください。探した場所: {HUB}/{model}）"));
        }
        let response = response.error_for_status().map_err(|e| fail(name, &e))?;
        let size = response.content_length();
        let part = folder.join(format!("{name}.part"));
        let mut out = std::fs::File::create(&part).map_err(|e| fail("ファイルを作れません", &e))?;
        let mut stream = response.bytes_stream();
        let (mut done, mut shown) = (0u64, 0u64);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| fail(name, &e))?;
            out.write_all(&chunk).map_err(|e| fail("ファイルに書けません", &e))?;
            done += chunk.len() as u64;
            // 大きいファイルは 10% ごとに知らせる
            if let Some(size) = size.filter(|s| *s >= 10 * MB)
                && done * 10 / size > shown
            {
                shown = done * 10 / size;
                log(&format!("モデルを取得中: {name} {} MB / {} MB（{}%）", done / MB, size / MB, shown * 10));
            }
        }
        out.flush().map_err(|e| fail("ファイルに書けません", &e))?;
        drop(out);
        if size.is_some_and(|s| s != done) {
            return Err(fail(name, &"途中で切れました。もう一度実行してください"));
        }
        std::fs::rename(&part, folder.join(name)).map_err(|e| fail("ファイルの名前を変えられません", &e))?;
        total_bytes += done;
    }
    log(&format!("モデル「{model}」を取得しました（{} MB）", total_bytes / MB));
    Ok(())
}

const MB: u64 = 1024 * 1024;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn モデルの名前を確かめる() {
        assert!(check_model_name("minishlab/potion-multilingual-128M").is_ok());
        assert!(check_model_name("a_b/c.d-1").is_ok());
        for bad in ["potion", "a/b/c", "../x", "a/..", "a/", "/b", "a b/c", "日本/語", "a/b?x=1"] {
            assert!(check_model_name(bad).is_err(), "{bad}");
        }
    }
}
