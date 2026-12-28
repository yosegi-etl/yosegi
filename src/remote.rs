//! S3 のライブラリ（LIB 名前 's3://バケット/フォルダ'。リファレンス 10章）。
//!
//! - 実行の初めに1回だけ接続し、フォルダの直下にある Parquet ファイルの一覧（名前と大きさ）を取る。
//!   データセットがあるかどうかは、この一覧で調べる（データセットごとに問い合わせない）
//! - リージョンは region= で指定できる。書かなければバケットから調べる
//! - 認証は、環境変数（AWS_ACCESS_KEY_ID など）か、~/.aws/credentials の静的なキー（AWS_PROFILE、無ければ default）。
//!   公開バケットは LIB に anonymous と書き、認証なしで読む（認証が無いときに黙って認証なしに切り替えると、
//!   権限の誤りに気づきにくいため、明示して書く）
//! - S3 への読み込みは数える係（CountingStore）を通し、データセットごとに実際に取得したバイト数を統計に出す。
//!   同じバケットのライブラリは接続を共有する（DataFusion にはバケットごとに1つだけ登録できるため）
//! - 書き出し（LIB_W・LIB_A のとき）: 手元（work）に書き終えたファイルを、部品に分けて上げる（upload）。
//!   APPEND で今あるオブジェクトに足すときは、今あるオブジェクトを S3 の中でそのまま1個目の部品にし（UploadPartCopy）、
//!   足す分（新しい Row Group と新しい目次）を後ろの部品として送る（append）。完了するまで、読む人には前のオブジェクトが見える
//! - endpoint='http://…' で、S3 互換のサーバー（MinIO など）につなぐ

use std::fmt;
use std::ops::Range;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result};
use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::aws::{resolve_bucket_region, AmazonS3, AmazonS3Builder, AwsAuthorizer};
use object_store::path::Path as ObjectPath;
use object_store::{
    ClientOptions, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions,
    PutOptions, PutPayload, PutResult,
};

fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

/// LIB に書く S3 のオプション
#[derive(Debug, Clone, Default, PartialEq)]
pub struct S3Options {
    /// 認証なしで読む（公開バケット）
    pub anonymous: bool,
    /// リージョン（書かなければバケットから調べる）
    pub region: Option<String>,
    /// 接続先（S3 互換のサーバー。書かなければ AWS）
    pub endpoint: Option<String>,
}

/// 接続した S3 のライブラリ
#[derive(Debug)]
pub struct S3Lib {
    /// ライブラリ名（書いたとおり。エラー表示用）
    pub name: String,
    pub bucket: String,
    /// フォルダ（末尾の / を除いたもの。空ならバケットの直下）
    pub prefix: String,
    pub region: String,
    /// 接続のオプション（同じバケットの別のライブラリと接続を共有できるかを調べるため）
    pub options: S3Options,
    /// 接続（同じバケットのライブラリどうしで共有する。DataFusion にはバケットごとに1つだけ登録できるため）
    pub store: Arc<CountingStore>,
    /// 書き出しに使う接続（数える係を通さない）
    aws: Arc<AmazonS3>,
    /// フォルダの直下にある Parquet ファイル: (拡張子を除いた名前, 大きさ)。名前の順
    pub members: Vec<(String, u64)>,
    /// HIVE のライブラリのとき: フォルダの下の全部のオブジェクト（フォルダから見たキー, 大きさ）。キーの順。
    /// 実行の初めに取り、この実行で上げた・消したものを、その都度直す
    tree: Mutex<Vec<(String, u64)>>,
}

impl S3Lib {
    /// s3://バケット（DataFusion に S3 の接続を登録するときの URL）
    pub fn bucket_url(&self) -> String {
        format!("s3://{}", self.bucket)
    }

    /// データセットのオブジェクトのキー（フォルダ/名前.parquet）
    pub fn key(&self, member: &str) -> String {
        if self.prefix.is_empty() {
            format!("{member}.parquet")
        } else {
            format!("{}/{member}.parquet", self.prefix)
        }
    }

    /// データセットの URL（s3://バケット/フォルダ/名前.parquet）
    pub fn url(&self, member: &str) -> String {
        format!("{}/{}", self.bucket_url(), self.key(member))
    }

    /// HIVE のライブラリのデータセットのフォルダのキー（フォルダ/名前/。終わりに / が付く）
    pub fn folder_key(&self, member: &str) -> String {
        if self.prefix.is_empty() {
            format!("{member}/")
        } else {
            format!("{}/{member}/", self.prefix)
        }
    }

    /// HIVE のライブラリのデータセットのフォルダの URL（s3://バケット/フォルダ/名前/）
    pub fn folder_url(&self, member: &str) -> String {
        format!("{}/{}", self.bucket_url(), self.folder_key(member))
    }

    /// HIVE のライブラリのデータセットのフォルダの下の、全部のオブジェクト: (フォルダから見たキー, 大きさ)。キーの順。
    /// 実行の初めに取った一覧（と、この実行で上げた・消したもの）から答える
    pub fn folder_keys(&self, member: &str) -> Vec<(String, u64)> {
        let head = format!("{member}/");
        self.tree.lock().expect("一覧のロック").iter().filter_map(|(k, size)| k.strip_prefix(head.as_str()).map(|k| (k.to_string(), *size))).collect()
    }

    /// HIVE のライブラリのデータセット（フォルダの直下にあるフォルダ）の名前。名前の順
    pub fn hive_folders(&self) -> Vec<String> {
        let mut out: Vec<String> = self.tree.lock().expect("一覧のロック").iter().filter_map(|(k, _)| k.split_once('/').map(|(folder, _)| folder.to_string())).collect();
        out.sort();
        out.dedup();
        out
    }

    /// HIVE のライブラリのデータセットのフォルダに、手元のファイル file を、フォルダから見たキー key として上げる
    pub async fn upload_under(&self, member: &str, key: &str, file: &std::path::Path) -> Result<()> {
        self.put_file(&format!("{}{key}", self.folder_key(member)), None, file).await?;
        let size = std::fs::metadata(file).map_or(0, |m| m.len());
        let mut tree = self.tree.lock().expect("一覧のロック");
        let key = format!("{member}/{key}");
        tree.retain(|(k, _)| *k != key);
        tree.push((key, size));
        tree.sort();
        Ok(())
    }

    /// HIVE のライブラリのデータセットのフォルダから、フォルダから見たキー key のオブジェクトを消す
    pub async fn delete_under(&self, member: &str, key: &str) -> Result<()> {
        let full = format!("{}{key}", self.folder_key(member));
        let location = ObjectPath::parse(&full).map_err(|e| self.fail(&full, "この名前は使えません", e))?;
        self.aws.delete(&location).await.map_err(|e| self.fail(&full, "前からあったオブジェクトを消せません（新しいオブジェクトは上げ終えています。消す権限 s3:DeleteObject があるかを確かめます）", e))?;
        let key = format!("{member}/{key}");
        self.tree.lock().expect("一覧のロック").retain(|(k, _)| *k != key);
        Ok(())
    }

    /// 一覧にあれば、そのファイルの大きさ（名前の大文字小文字は区別する。S3 のキーは区別するため）
    pub fn size_of(&self, member: &str) -> Option<u64> {
        self.members.iter().find(|(m, _)| m == member).map(|(_, s)| *s)
    }
}

/// s3://バケット/フォルダ を（バケット, フォルダ）に分ける
pub fn split_s3_url(url: &str) -> Option<(String, String)> {
    let rest = url.strip_prefix("s3://").or_else(|| url.strip_prefix("S3://"))?;
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    if bucket.is_empty() {
        return None;
    }
    Some((bucket.to_string(), prefix.trim_matches('/').to_string()))
}

/// S3 のライブラリに接続し、フォルダの直下の Parquet ファイルの一覧を取る。
/// hive: HIVE のライブラリ（下のフォルダがデータセット）なら、フォルダの下の全部の一覧も取る
pub async fn connect(name: &str, url: &str, options: &S3Options, hive: bool) -> Result<S3Lib> {
    let at = |m: String| plan_err(format!("LIB {name} '{url}': {m}"));
    let (bucket, prefix) =
        split_s3_url(url).ok_or_else(|| at("S3 の場所は 's3://バケット/フォルダ' の形で書きます".into()))?;
    let region = match &options.region {
        Some(r) => r.clone(),
        // S3 互換のサーバーには、リージョンを調べる先が無い（決まりの値にする）
        None if options.endpoint.is_some() => "us-east-1".to_string(),
        None => resolve_bucket_region(&bucket, &ClientOptions::default())
            .await
            .map_err(|e| at(format!("バケットのリージョンを調べられません（region=us-west-2 のように書くこともできます）: {e}")))?,
    };
    let mut builder = AmazonS3Builder::from_env().with_bucket_name(&bucket).with_region(&region);
    if let Some(endpoint) = &options.endpoint {
        builder = builder.with_endpoint(endpoint).with_allow_http(endpoint.starts_with("http://")).with_virtual_hosted_style_request(false);
    }
    if options.anonymous {
        builder = builder.with_skip_signature(true);
    } else if std::env::var_os("AWS_ACCESS_KEY_ID").is_none() {
        // 環境変数が無ければ ~/.aws/credentials の静的なキーを使う
        if let Some(c) = credentials_file() {
            builder = builder.with_access_key_id(c.access_key_id).with_secret_access_key(c.secret_access_key);
            if let Some(t) = c.session_token {
                builder = builder.with_token(t);
            }
        }
    }
    let aws = Arc::new(builder.build().map_err(|e| at(e.to_string()))?);
    let store = Arc::new(CountingStore::new(aws.clone()));

    // フォルダの直下の一覧（サブフォルダには入らない）
    // parse: 書いたとおりのキーにする（from は、日本語などを %XX に書き換えてしまい、S3 にある本当のキーと合わなくなる）
    let list_prefix = match prefix.is_empty() {
        true => None,
        false => Some(ObjectPath::parse(&prefix).map_err(|e| at(format!("フォルダの名前を使えません: {e}")))?),
    };
    let listed = store.inner.list_with_delimiter(list_prefix.as_ref()).await.map_err(|e| {
        let hint = if options.anonymous {
            ""
        } else {
            "。認証は環境変数（AWS_ACCESS_KEY_ID など）か ~/.aws/credentials を使います。公開バケットなら LIB に anonymous と書きます"
        };
        at(format!("一覧を取れません{hint}: {e}"))
    })?;
    store.remember_sizes(&listed.objects);
    let mut members: Vec<(String, u64)> = listed
        .objects
        .iter()
        .filter_map(|o| {
            let file = o.location.filename()?;
            let stem = file.strip_suffix(".parquet").or_else(|| file.strip_suffix(".PARQUET"))?;
            Some((stem.to_string(), o.size))
        })
        .collect();
    members.sort();
    let mut tree: Vec<(String, u64)> = Vec::new();
    if hive {
        let head = if prefix.is_empty() { String::new() } else { format!("{prefix}/") };
        let mut all = store.inner.list(list_prefix.as_ref());
        let mut objects = Vec::new();
        while let Some(o) = all.next().await {
            objects.push(o.map_err(|e| at(format!("一覧を取れません: {e}")))?);
        }
        store.remember_sizes(&objects);
        tree = objects.iter().filter_map(|o| o.location.as_ref().strip_prefix(head.as_str()).map(|k| (k.to_string(), o.size))).collect();
        tree.sort();
    }
    Ok(S3Lib { name: name.to_string(), bucket, prefix, region, options: options.clone(), store, aws, members, tree: Mutex::new(tree) })
}

/// 部品1つの大きさ（上げるとき）
const PART_BYTES: usize = 8 * 1024 * 1024;
/// S3 の決まり: 最後以外の部品は、これ以上の大きさ
const MIN_PART_BYTES: u64 = 5 * 1024 * 1024;
/// S3 の決まり: 部品1つは、この大きさまで
const MAX_PART_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// 今あるオブジェクトの様子（足す前に調べたもの）
pub struct Existing {
    pub metadata: datafusion::parquet::file::metadata::ParquetMetaData,
    pub len: u64,
    /// 調べたときの版（足すまでに書き換わっていないかを確かめる）
    pub e_tag: Option<String>,
}

/// キーを URL のパスに書く（/ のほかは、決まりの文字以外を %XX にする）
fn encode_key(key: &str) -> String {
    let mut out = String::new();
    for b in key.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// XML の <名前>中身</名前> の中身（最初の1つ）
fn xml_text(xml: &str, tag: &str) -> Option<String> {
    let start = xml.find(&format!("<{tag}>"))? + tag.len() + 2;
    let end = start + xml[start..].find(&format!("</{tag}>"))?;
    Some(xml[start..end].replace("&quot;", "\"").replace("&#34;", "\"").replace("&amp;", "&"))
}

impl S3Lib {
    fn fail(&self, key: &str, what: &str, e: impl fmt::Display) -> DataFusionError {
        DataFusionError::Execution(format!("s3://{}/{key}: {what}: {e}", self.bucket))
    }

    /// 手元のファイル file を、オブジェクト key として上げる（部品に分けて送る。完了するまで、前のオブジェクトが見える）。
    /// head は、file より前に送るもの（今あるオブジェクトが小さくて、S3 の中でつなげないときの中身）
    async fn put_file(&self, key: &str, head: Option<bytes::Bytes>, file: &std::path::Path) -> Result<()> {
        use std::io::Read;
        let location = ObjectPath::parse(key).map_err(|e| self.fail(key, "この名前は使えません", e))?;
        let upload = self.aws.put_multipart(&location).await.map_err(|e| self.fail(key, "上げ始められません", e))?;
        let mut write = object_store::WriteMultipart::new_with_chunk_size(upload, PART_BYTES);
        let sent: Result<()> = async {
            if let Some(head) = head {
                write.put(head);
            }
            let mut input = std::fs::File::open(file)?;
            let mut buf = vec![0u8; 1 << 20];
            loop {
                let n = input.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                write.wait_for_capacity(8).await.map_err(|e| self.fail(key, "上げられません", e))?;
                write.write(&buf[..n]);
            }
            Ok(())
        }
        .await;
        match sent {
            Ok(()) => write.finish().await.map(|_| ()).map_err(|e| self.fail(key, "上げ終えられません", e)),
            Err(e) => {
                let _ = write.abort().await;
                Err(e)
            }
        }
    }

    /// 手元のファイル file を、オブジェクト key として上げる（OUTPUT。今あるものは置き換わる）
    pub async fn upload(&self, key: &str, file: &std::path::Path) -> Result<()> {
        self.put_file(key, None, file).await
    }

    /// オブジェクト key の目次と長さ。無ければ None
    pub async fn existing(&self, key: &str) -> Result<Option<Existing>> {
        use datafusion::parquet::errors::ParquetError;
        use datafusion::parquet::file::metadata::ParquetMetaDataReader;
        let location = ObjectPath::parse(key).map_err(|e| self.fail(key, "この名前は使えません", e))?;
        let meta = match self.aws.head(&location).await {
            Ok(meta) => meta,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(self.fail(key, "調べられません", e)),
        };
        let len = meta.size;
        let mut want = FOOTER_HINT.min(len);
        loop {
            let bytes = self.aws.get_range(&location, len - want..len).await.map_err(|e| self.fail(key, "目次を読めません", e))?;
            let mut reader = ParquetMetaDataReader::new();
            match reader.try_parse_sized(&bytes, len) {
                Ok(()) => return Ok(Some(Existing { metadata: reader.finish()?, len, e_tag: meta.e_tag })),
                Err(ParquetError::NeedMoreData(needed)) if needed as u64 > want && needed as u64 <= len => want = needed as u64,
                Err(e) => return Err(self.fail(key, "Parquet として読めません", e)),
            }
        }
    }

    /// 署名した要求を1つ送る（object_store に無い要求を、自分で送る）
    async fn send(&self, client: &reqwest::Client, method: reqwest::Method, key: &str, query: &str, headers: &[(&'static str, String)], body: bytes::Bytes) -> Result<reqwest::Response> {
        let base = match &self.options.endpoint {
            Some(endpoint) => endpoint.clone(),
            None => format!("https://s3.{}.amazonaws.com", self.region),
        };
        let url = format!("{base}/{}/{}?{query}", self.bucket, encode_key(key));
        let mut request = object_store::client::HttpRequest::new(object_store::client::HttpRequestBody::from(body.clone()));
        *request.method_mut() = method.clone();
        *request.uri_mut() = url.parse().map_err(|e| self.fail(key, "URL を作れません", e))?;
        for (name, value) in headers {
            let value = reqwest::header::HeaderValue::from_str(value).map_err(|e| self.fail(key, "要求を作れません", e))?;
            request.headers_mut().insert(*name, value);
        }
        let credential = self.aws.credentials().get_credential().await.map_err(|e| self.fail(key, "認証の情報を取れません", e))?;
        AwsAuthorizer::new(&credential, "s3", &self.region).authorize(&mut request, None);
        let response = client.request(method, &url).headers(request.headers().clone()).body(body).send().await.map_err(|e| self.fail(key, "送れません", e))?;
        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            let message = xml_text(&text, "Message").or_else(|| xml_text(&text, "Code")).unwrap_or(text);
            return Err(self.fail(key, "S3 が受け付けませんでした", format!("{status} {message}")));
        }
        Ok(response)
    }

    /// 今あるオブジェクト key（足す前に調べた old）の後ろに、手元のファイル tail（足す分）をつないだものを、同じ key として上げる（APPEND）。
    /// 今あるオブジェクトは降ろさず、S3 の中でそのまま前の部品にする。完了するまで、読む人には前のオブジェクトが見える
    pub async fn append(&self, key: &str, old_len: u64, e_tag: Option<&str>, tail: &std::path::Path) -> Result<()> {
        use std::io::Read;
        // 足すまでに書き換わっていたら、やめる（目次を、前の中身に合わせて作ってあるため）
        let location = ObjectPath::parse(key).map_err(|e| self.fail(key, "この名前は使えません", e))?;
        let now = self.aws.head(&location).await.map_err(|e| self.fail(key, "調べられません", e))?;
        if now.size != old_len || (e_tag.is_some() && now.e_tag.as_deref() != e_tag) {
            return Err(self.fail(key, "足せません", "調べた後に、ほかの人が書き換えました（もう一度実行してください）"));
        }
        // 小さいオブジェクトは、S3 の中で部品にできない（最後以外の部品は 5 MiB 以上）。降ろして、足す分とまとめて送り直す
        if old_len < MIN_PART_BYTES {
            let head = self.aws.get_range(&location, 0..old_len).await.map_err(|e| self.fail(key, "読めません", e))?;
            return self.put_file(key, Some(head), tail).await;
        }
        let client = reqwest::Client::new();
        let empty = bytes::Bytes::new();
        let started = self.send(&client, reqwest::Method::POST, key, "uploads=", &[], empty.clone()).await?.text().await.map_err(|e| self.fail(key, "上げ始められません", e))?;
        let id = xml_text(&started, "UploadId").ok_or_else(|| self.fail(key, "上げ始められません", "UploadId がありません"))?;
        let id_query = format!("uploadId={}", encode_key(&id).replace('/', "%2F"));
        let sent: Result<Vec<String>> = async {
            let mut tags = Vec::new();
            // 1. 今あるオブジェクトを、S3 の中でそのまま部品にする（5 GiB までずつ。どの部品も 5 MiB 以上になるように等分する）
            let pieces = old_len.div_ceil(MAX_PART_BYTES);
            let size = old_len.div_ceil(pieces);
            let source = format!("/{}/{}", self.bucket, encode_key(key));
            let mut from = 0;
            while from < old_len {
                let to = (from + size).min(old_len);
                let mut headers = vec![("x-amz-copy-source", source.clone()), ("x-amz-copy-source-range", format!("bytes={from}-{}", to - 1))];
                if let Some(tag) = e_tag {
                    headers.push(("x-amz-copy-source-if-match", tag.to_string()));
                }
                let query = format!("partNumber={}&{id_query}", tags.len() + 1);
                let text = self.send(&client, reqwest::Method::PUT, key, &query, &headers, empty.clone()).await?.text().await.map_err(|e| self.fail(key, "つなげません", e))?;
                // 200 でも、中身がエラーのことがある
                if text.contains("<Error>") {
                    return Err(self.fail(key, "つなげません", xml_text(&text, "Message").unwrap_or(text)));
                }
                tags.push(xml_text(&text, "ETag").ok_or_else(|| self.fail(key, "つなげません", "ETag がありません"))?);
                from = to;
            }
            // 2. 足す分を、後ろの部品として送る
            let mut input = std::fs::File::open(tail)?;
            loop {
                let mut buf = vec![0u8; PART_BYTES];
                let mut filled = 0;
                while filled < buf.len() {
                    let n = input.read(&mut buf[filled..])?;
                    if n == 0 {
                        break;
                    }
                    filled += n;
                }
                if filled == 0 {
                    break;
                }
                buf.truncate(filled);
                let query = format!("partNumber={}&{id_query}", tags.len() + 1);
                let response = self.send(&client, reqwest::Method::PUT, key, &query, &[], bytes::Bytes::from(buf)).await?;
                let tag = response.headers().get("etag").and_then(|v| v.to_str().ok()).map(str::to_string);
                tags.push(tag.ok_or_else(|| self.fail(key, "送れません", "ETag がありません"))?);
                if filled < PART_BYTES {
                    break;
                }
            }
            Ok(tags)
        }
        .await;
        let done: Result<()> = async {
            let parts: String = sent?.iter().enumerate().map(|(i, tag)| format!("<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>", i + 1, tag.replace('&', "&amp;").replace('"', "&quot;"))).collect();
            let body = format!("<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{parts}</CompleteMultipartUpload>");
            let text = self.send(&client, reqwest::Method::POST, key, &id_query, &[], bytes::Bytes::from(body)).await?.text().await.map_err(|e| self.fail(key, "足し終えられません", e))?;
            if text.contains("<Error>") {
                return Err(self.fail(key, "足し終えられません", xml_text(&text, "Message").unwrap_or(text)));
            }
            Ok(())
        }
        .await;
        if done.is_err() {
            // 送りかけの部品を捨てる（S3 に残ると、料金がかかり続ける）
            let _ = self.send(&client, reqwest::Method::DELETE, key, &id_query, &[], empty).await;
        }
        done
    }
}

/// ~/.aws/credentials の静的なキー
struct Credentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

/// ~/.aws/credentials から、AWS_PROFILE（無ければ default）の静的なキーを読む。無ければ None
fn credentials_file() -> Option<Credentials> {
    let home = std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"))?;
    let path = std::env::var_os("AWS_SHARED_CREDENTIALS_FILE")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::Path::new(&home).join(".aws").join("credentials"));
    let text = std::fs::read_to_string(path).ok()?;
    let profile = std::env::var("AWS_PROFILE").unwrap_or_else(|_| "default".into());
    parse_credentials(&text, &profile)
}

fn parse_credentials(text: &str, profile: &str) -> Option<Credentials> {
    let (mut in_profile, mut id, mut secret, mut token) = (false, None, None, None);
    for line in text.lines().map(str::trim) {
        if let Some(name) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            in_profile = name.trim() == profile;
            continue;
        }
        if !in_profile {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            let v = v.trim().to_string();
            match k.trim() {
                "aws_access_key_id" => id = Some(v),
                "aws_secret_access_key" => secret = Some(v),
                "aws_session_token" => token = Some(v),
                _ => {}
            }
        }
    }
    Some(Credentials { access_key_id: id?, secret_access_key: secret?, session_token: token })
}

/// 先読みで、取っておける（取りに行っている途中も含む）データの量の上限（バイト。圧縮されたまま。接続ごと）
const PREFETCH_WINDOW: u64 = 64 * 1024 * 1024;
/// 先読みで、同時に取りに行く数の上限（接続ごと。回線の上限に届くのが 16本あたりだったため。spec §8）
const PREFETCH_REQUESTS: usize = 16;
/// 先読みする Row Group の数の上限（今読んでいる Row Group の後ろ何個まで）
const PREFETCH_DEPTH: usize = 16;
/// ファイルの終わりを最初に読む量（メタデータが収まれば1回で済む。DataFusion の既定と同じ）
const FOOTER_HINT: u64 = 512 * 1024;

/// データセット（オブジェクトのキー）ごとの数
#[derive(Debug, Clone, Copy, Default)]
pub struct Counts {
    /// 実際に取得したバイト数（先読みで取った分も含む）
    pub bytes: u64,
    /// 取得した範囲の数（先読みで取った分も含む）
    pub ranges: u64,
    /// 先読みで取った範囲の数
    pub prefetched: u64,
    /// 読むときに、先読みで取っておいたデータを使えた範囲の数
    pub hits: u64,
    /// 応答までの時間を測った要求の数（要求を送ってから、応答が届き始めるまで。中身を受け取る時間は入らない）
    pub waits: u64,
    /// 応答までの時間の合計
    pub wait_total: std::time::Duration,
    /// 応答までの時間の、いちばん短かったもの（回線の往復の時間 ＋ S3 の側の処理の時間に近い）
    pub wait_min: Option<std::time::Duration>,
}

impl Counts {
    fn note_wait(&mut self, wait: std::time::Duration) {
        self.waits += 1;
        self.wait_total += wait;
        self.wait_min = Some(self.wait_min.map_or(wait, |m| m.min(wait)));
    }
}

/// 範囲を 1 つ取りに行く。要求を送ってから応答が届き始めるまでの時間を、数える表に足す（中身は、その後で受け取る）
async fn timed_range(inner: &Arc<dyn ObjectStore>, counts: &CountTable, location: &ObjectPath, range: Range<u64>) -> object_store::Result<bytes::Bytes> {
    let started = std::time::Instant::now();
    let result = inner.get_opts(location, GetOptions { range: Some(range.into()), ..GetOptions::default() }).await?;
    let wait = started.elapsed();
    add_counts(counts, location, |c| c.note_wait(wait));
    result.bytes().await
}

type CountTable = Arc<Mutex<HashMap<String, Counts>>>;

fn add_counts(table: &CountTable, location: &ObjectPath, f: impl FnOnce(&mut Counts)) {
    f(table.lock().expect("数える表のロック").entry(location.to_string()).or_default());
}

/// 先読みで取りに行っているデータ（取り終わっていれば、すぐに返る）。エラーは何回でも返せるように文字列にする
type Pending = futures::future::Shared<futures::future::BoxFuture<'static, std::result::Result<bytes::Bytes, Arc<str>>>>;

/// Parquet ファイルの、Row Group ごと・列ごとのバイトの範囲（ファイルの終わりのメタデータから求める）
#[derive(Debug)]
struct Layout {
    /// [Row Group][列] → 範囲
    chunks: Vec<Vec<Range<u64>>>,
}

impl Layout {
    /// 範囲 r を含む列の範囲の (Row Group, 列)
    fn find(&self, r: &Range<u64>) -> Option<(usize, usize)> {
        // Row Group は前から順に並んでいるので、Row Group の先頭で二分探索する
        let rg = self.chunks.partition_point(|cols| cols.iter().map(|c| c.start).min().unwrap_or(u64::MAX) <= r.start);
        let rg = rg.checked_sub(1)?;
        let col = self.chunks[rg].iter().position(|c| c.start <= r.start && r.end <= c.end)?;
        Some((rg, col))
    }
}

/// 先読みの状態（接続ごと）
#[derive(Default)]
struct Prefetch {
    /// ファイルごとのレイアウト（読めなかったファイルは None。先読みしない）
    layouts: HashMap<String, Arc<tokio::sync::OnceCell<Option<Arc<Layout>>>>>,
    /// 先読みで取っておいたデータ: (キー, 列の範囲の先頭) → (列の範囲, データ)
    cache: HashMap<(String, u64), (Range<u64>, Pending)>,
    /// 先読みを始めたことのある列の範囲（使い終わって消した後に、もう一度取りに行かないため）
    started: std::collections::HashSet<(String, u64)>,
    /// cache にある（取りに行っている途中も含む）データの量
    bytes: u64,
}

/// S3 への読み込みを数え、先読みする係。
/// - 数える: オブジェクトのキーごとに、実際に取得したバイト数と取得した範囲の数
/// - 先読み（spec §8）: Row Group k の列を取りに来たら、同じ列の k+1… を裏で取りに行き、圧縮されたまま取っておく。
///   次にその列を取りに来たら、取っておいたデータを渡す（行の順番を守る読み方でも、S3 へは何本も同時に取りに行ける）。
///   取っておく量は PREFETCH_WINDOW まで、同時に取りに行くのは PREFETCH_REQUESTS 本まで
/// - 読み込み以外はそのまま渡す
pub struct CountingStore {
    inner: Arc<dyn ObjectStore>,
    counts: CountTable,
    /// 一覧で分かったファイルの大きさ（キー → バイト数。ファイルの終わりを読むのに使う）
    sizes: Mutex<HashMap<String, u64>>,
    prefetch: Mutex<Prefetch>,
    requests: Arc<tokio::sync::Semaphore>,
}

impl fmt::Debug for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingStore({})", self.inner)
    }
}

impl CountingStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            counts: Arc::default(),
            sizes: Mutex::default(),
            prefetch: Mutex::default(),
            requests: Arc::new(tokio::sync::Semaphore::new(PREFETCH_REQUESTS)),
        }
    }

    fn add(&self, location: &ObjectPath, bytes: u64, ranges: u64) {
        add_counts(&self.counts, location, |c| {
            c.bytes += bytes;
            c.ranges += ranges;
        });
    }

    /// これまでにそのキーについて数えたもの
    pub fn counts(&self, key: &str) -> Counts {
        self.counts.lock().expect("数える表のロック").get(key).copied().unwrap_or_default()
    }

    /// 一覧で分かったファイルの大きさを覚える
    fn remember_sizes(&self, objects: &[ObjectMeta]) {
        let mut sizes = self.sizes.lock().expect("大きさの表のロック");
        for o in objects {
            sizes.insert(o.location.to_string(), o.size);
        }
    }

    /// ファイルのレイアウト（初めてのときはファイルの終わりのメタデータを読む。読めなければ None）
    async fn layout(&self, location: &ObjectPath) -> Option<Arc<Layout>> {
        let cell = {
            let mut p = self.prefetch.lock().expect("先読みのロック");
            p.layouts.entry(location.to_string()).or_default().clone()
        };
        cell.get_or_init(|| async { self.read_layout(location).await.ok() }).await.clone()
    }

    async fn read_layout(&self, location: &ObjectPath) -> object_store::Result<Arc<Layout>> {
        use datafusion::parquet::file::metadata::ParquetMetaDataReader;
        let known = self.sizes.lock().expect("大きさの表のロック").get(location.as_ref()).copied();
        let size = match known {
            Some(s) => s,
            None => self.inner.head(location).await?.size,
        };
        let generic = |m: String| object_store::Error::Generic { store: "S3", source: m.into() };
        if size < 8 {
            return Err(generic("Parquet ファイルとして短すぎます".into()));
        }
        // ファイルの終わり（メタデータ ＋ 長さ4バイト ＋ "PAR1"）。収まらなければ足りない分をもう1回読む
        let first = size.saturating_sub(FOOTER_HINT);
        let tail = timed_range(&self.inner, &self.counts, location, first..size).await?;
        self.add(location, tail.len() as u64, 1);
        let footer: &[u8; 8] = tail[tail.len() - 8..].try_into().expect("8バイト");
        let footer = datafusion::parquet::file::metadata::FooterTail::try_from(*footer).map_err(|e| generic(e.to_string()))?;
        if footer.is_encrypted_footer() {
            return Err(generic("暗号化されたメタデータは先読みしません".into()));
        }
        let meta_start = size - 8 - footer.metadata_length() as u64;
        let meta = if meta_start >= first {
            tail.slice((meta_start - first) as usize..tail.len() - 8)
        } else {
            let head = timed_range(&self.inner, &self.counts, location, meta_start..first).await?;
            self.add(location, head.len() as u64, 1);
            let mut buf = head.to_vec();
            buf.extend_from_slice(&tail[..tail.len() - 8]);
            bytes::Bytes::from(buf)
        };
        let metadata = ParquetMetaDataReader::decode_metadata(&meta).map_err(|e| generic(e.to_string()))?;
        let chunks = metadata
            .row_groups()
            .iter()
            .map(|rg| {
                rg.columns()
                    .iter()
                    .map(|c| {
                        let (start, len) = c.byte_range();
                        start..start + len
                    })
                    .collect()
            })
            .collect();
        Ok(Arc::new(Layout { chunks }))
    }

    /// Row Group rg の後ろの Row Group の、同じ列 cols を取りに行く（取っておける量まで）
    fn start_prefetch(&self, location: &ObjectPath, layout: &Layout, rg: usize, cols: &[usize]) {
        let key = location.to_string();
        let mut p = self.prefetch.lock().expect("先読みのロック");
        let last = (rg + PREFETCH_DEPTH).min(layout.chunks.len() - 1);
        for next in rg + 1..=last {
            for &col in cols {
                let range = layout.chunks[next][col].clone();
                let id = (key.clone(), range.start);
                if p.started.contains(&id) {
                    continue;
                }
                let len = range.end - range.start;
                if p.bytes + len > PREFETCH_WINDOW {
                    return;
                }
                p.started.insert(id.clone());
                p.bytes += len;
                let (inner, counts, requests, location, r) =
                    (self.inner.clone(), self.counts.clone(), self.requests.clone(), location.clone(), range.clone());
                let task = tokio::spawn(async move {
                    let _permit = requests.acquire_owned().await.map_err(|e| Arc::<str>::from(e.to_string()))?;
                    let data = timed_range(&inner, &counts, &location, r).await.map_err(|e| Arc::<str>::from(e.to_string()))?;
                    add_counts(&counts, &location, |c| {
                        c.bytes += data.len() as u64;
                        c.ranges += 1;
                        c.prefetched += 1;
                    });
                    Ok(data)
                });
                let pending: Pending = futures::FutureExt::shared(Box::pin(async move {
                    task.await.map_err(|e| Arc::<str>::from(e.to_string()))?
                }) as futures::future::BoxFuture<'static, _>);
                p.cache.insert(id, (range, pending));
            }
        }
    }

    /// 先読みで取っておいたデータに r が入っていれば、そのデータ（列の範囲の終わりまで使ったら、取っておくのをやめる）
    fn take_prefetched(&self, location: &ObjectPath, layout: &Layout, r: &Range<u64>) -> Option<(Range<u64>, Pending)> {
        let (rg, col) = layout.find(r)?;
        let chunk = &layout.chunks[rg][col];
        let id = (location.to_string(), chunk.start);
        let mut p = self.prefetch.lock().expect("先読みのロック");
        let (range, pending) = p.cache.get(&id).cloned()?;
        if r.end >= range.end {
            p.cache.remove(&id);
            p.bytes -= range.end - range.start;
        }
        Some((range, pending))
    }
}

impl fmt::Display for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(&self, location: &ObjectPath, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> object_store::Result<GetResult> {
        let head = options.head;
        let started = std::time::Instant::now();
        let result = self.inner.get_opts(location, options).await?;
        let wait = started.elapsed();
        if !head {
            self.add(location, result.range.end - result.range.start, 1);
            add_counts(&self.counts, location, |c| c.note_wait(wait));
        }
        Ok(result)
    }

    /// Parquet の列のデータの読み込み（DataFusion は Row Group ごとに、読む列の範囲をまとめて渡してくる）
    async fn get_ranges(&self, location: &ObjectPath, ranges: &[Range<u64>]) -> object_store::Result<Vec<bytes::Bytes>> {
        let Some(layout) = self.layout(location).await else {
            let result = self.inner.get_ranges(location, ranges).await?;
            self.add(location, result.iter().map(|b| b.len() as u64).sum(), ranges.len() as u64);
            return Ok(result);
        };
        // 後ろの Row Group の同じ列を、先に取りに行く
        let mut cols: Vec<usize> = Vec::new();
        let mut last_rg = None;
        for r in ranges {
            if let Some((rg, col)) = layout.find(r) {
                if !cols.contains(&col) {
                    cols.push(col);
                }
                last_rg = last_rg.max(Some(rg));
            }
        }
        if let Some(rg) = last_rg {
            self.start_prefetch(location, &layout, rg, &cols);
        }
        // 取っておいたデータがあれば使い、無い範囲はまとめて取りに行く
        let mut out: Vec<Option<bytes::Bytes>> = vec![None; ranges.len()];
        let mut missing: Vec<usize> = Vec::new();
        for (i, r) in ranges.iter().enumerate() {
            match self.take_prefetched(location, &layout, r) {
                Some((range, pending)) => {
                    let data = pending.await.map_err(|m| object_store::Error::Generic { store: "S3", source: m.to_string().into() })?;
                    let (from, to) = ((r.start - range.start) as usize, (r.end - range.start) as usize);
                    out[i] = Some(data.slice(from..to));
                    add_counts(&self.counts, location, |c| c.hits += 1);
                }
                None => missing.push(i),
            }
        }
        if !missing.is_empty() {
            let want: Vec<Range<u64>> = missing.iter().map(|&i| ranges[i].clone()).collect();
            let got = self.inner.get_ranges(location, &want).await?;
            self.add(location, got.iter().map(|b| b.len() as u64).sum(), want.len() as u64);
            for (i, data) in missing.into_iter().zip(got) {
                out[i] = Some(data);
            }
        }
        Ok(out.into_iter().map(|d| d.expect("すべての範囲を埋めた")).collect())
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix).boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjectPath>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &ObjectPath, to: &ObjectPath, options: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_の場所を分ける() {
        assert_eq!(split_s3_url("s3://b/a/c/"), Some(("b".into(), "a/c".into())));
        assert_eq!(split_s3_url("s3://b"), Some(("b".into(), "".into())));
        assert_eq!(split_s3_url("s3:///x"), None);
        assert_eq!(split_s3_url("C:/data"), None);
    }

    #[test]
    fn 範囲を含む列を探す() {
        // Row Group 2 個 × 列 2 個（Row Group 0: 4..10, 10..20 ／ Row Group 1: 20..25, 25..40）
        let layout = Layout { chunks: vec![vec![4..10, 10..20], vec![20..25, 25..40]] };
        assert_eq!(layout.find(&(4..10)), Some((0, 0)));
        assert_eq!(layout.find(&(12..15)), Some((0, 1)));
        assert_eq!(layout.find(&(25..40)), Some((1, 1)));
        assert_eq!(layout.find(&(0..4)), None);
        assert_eq!(layout.find(&(18..22)), None);
        assert_eq!(layout.find(&(40..41)), None);
    }

    #[test]
    fn 認証情報のファイルを読む() {
        let text = "[default]\naws_access_key_id = A1\naws_secret_access_key = S1\n\n[work]\naws_access_key_id=A2\naws_secret_access_key=S2\naws_session_token=T2\n";
        let d = parse_credentials(text, "default").unwrap();
        assert_eq!((d.access_key_id.as_str(), d.secret_access_key.as_str(), d.session_token), ("A1", "S1", None));
        let w = parse_credentials(text, "work").unwrap();
        assert_eq!((w.access_key_id.as_str(), w.session_token.as_deref()), ("A2", Some("T2")));
        assert!(parse_credentials(text, "none").is_none());
    }
}
