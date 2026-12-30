//! 文の埋め込み（.ysgio の type = "embedding"）とベクトルの型を通しで確かめるテスト（リファレンス 19章）。
//! 本物のモデルは 500 MB あるので、単語が4つだけの小さなモデルをその場で作り、path= で読ませる。

use datafusion::arrow::datatypes::DataType;
use datafusion::prelude::*;
use etl_engine::exec::{run_script, RunOptions, StepEvent};
use etl_engine::library::WorkDir;
use etl_engine::parser::parse_script;

/// 小さなモデルを folder に作る。単語（空白で区切る）ごとのベクトルは、赤 = [1,0,0,0]、青 = [0,1,0,0]、
/// りんご = [0,0,1,0]、空 = [0,0,0,1]。文のベクトルは、単語のベクトルの平均を長さ 1 にそろえたもの
fn write_model(folder: &std::path::Path) {
    std::fs::create_dir_all(folder).unwrap();
    std::fs::write(folder.join("config.json"), r#"{"model_type":"model2vec","hidden_dim":4,"normalize":true}"#).unwrap();
    std::fs::write(
        folder.join("tokenizer.json"),
        r#"{"version":"1.0","truncation":null,"padding":null,"added_tokens":[],"normalizer":null,"pre_tokenizer":{"type":"Whitespace"},"post_processor":null,"decoder":null,"model":{"type":"WordLevel","vocab":{"[UNK]":0,"赤":1,"青":2,"りんご":3,"空":4},"unk_token":"[UNK]"}}"#,
    )
    .unwrap();
    // safetensors: 見出しの長さ（8バイト）＋ 見出し（JSON。8 の倍数になるよう空白で埋める）＋ 数値
    let rows: [[f32; 4]; 5] = [[0.0; 4], [1.0, 0.0, 0.0, 0.0], [0.0, 1.0, 0.0, 0.0], [0.0, 0.0, 1.0, 0.0], [0.0, 0.0, 0.0, 1.0]];
    let mut header = r#"{"embeddings":{"dtype":"F32","shape":[5,4],"data_offsets":[0,80]}}"#.to_string();
    while header.len() % 8 != 0 {
        header.push(' ');
    }
    let mut bytes = (header.len() as u64).to_le_bytes().to_vec();
    bytes.extend_from_slice(header.as_bytes());
    for x in rows.iter().flatten() {
        bytes.extend_from_slice(&x.to_le_bytes());
    }
    std::fs::write(folder.join("model.safetensors"), bytes).unwrap();
}

/// 作業用のフォルダ（ライブラリ t）に 埋め込み.ysgio と小さなモデルを置き、スクリプトを実行する。
/// (最後に書いたデータセットの中身, その列の型, 統計) を返す。エラーならメッセージ
async fn run(body: &str) -> Result<(String, Vec<DataType>, Vec<String>), String> {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    write_model(&tmp.path().join("小さなモデル"));
    std::fs::write(tmp.path().join("埋め込み.ysgio"), "type = \"embedding\"\npath = \"小さなモデル\"\n").unwrap();
    let src = format!("LIB_W t '{dir}';\n{body}");
    let script = parse_script(&src).map_err(|e| e.to_string())?;
    let (mut stats, mut last) = (Vec::new(), None);
    run_script(&script, &RunOptions { threads: 4, ..RunOptions::default() }, &mut |e| {
        if let StepEvent::Done(_, r) = e {
            stats.extend(r.stats.iter().map(|s| s.to_string()));
            if let Some(w) = r.written.last() {
                last = w.name.clone();
            }
        }
    })
    .await
    .map_err(|e| e.message().into_owned())?;
    let name = last.expect("書いたデータセット");
    let ctx = SessionContext::new();
    let file = format!("{dir}/{}.parquet", name.trim_start_matches("t."));
    ctx.register_parquet("x", &file, ParquetReadOptions::default()).await.unwrap();
    let batches = ctx.sql("SELECT * FROM x").await.unwrap().collect().await.unwrap();
    let types = batches[0].schema().fields().iter().map(|f| f.data_type().clone()).collect();
    Ok((datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string(), types, stats))
}

fn rows(table: &str) -> Vec<String> {
    table.lines().skip(3).filter(|l| l.starts_with('|')).map(|l| l.replace(' ', "")).collect()
}

/// 文を5つ作る（i = 4 は空文字、i = 5 は NULL）
const TEXTS: &str = "STREAM sys.for keep=i rows=5;
   IF i = 1 THEN 文 = '赤';
   ELSE IF i = 2 THEN 文 = '赤 りんご';
   ELSE IF i = 3 THEN 文 = '青 空';
   ELSE IF i = 4 THEN 文 = '';";

#[tokio::test(flavor = "multi_thread")]
async fn 文字列をベクトルにして書き出し_読み直す() {
    let (table, types, stats) = run(&format!(
        "{TEXTS}
   LOOKUP t.埋め込み key=(文 -> text) keep=(vector -> v) in=見つかった;
   有 = 見つかった;
   OUTPUT t.o keep=(i v 有);
RUN;"
    ))
    .await
    .unwrap();
    // 単語のベクトルの平均を、長さ 1 にそろえたもの。空文字と NULL は NULL（NULL は呼び出さないので、見つからなかった扱い）
    assert_eq!(
        rows(&table),
        ["|1|[1.0,0.0,0.0,0.0]|1|", "|2|[0.70710677,0.0,0.70710677,0.0]|1|", "|3|[0.0,0.70710677,0.0,0.70710677]|1|", "|4||1|", "|5||0|"],
        "{table}"
    );
    // Parquet には、長さの決まった 32ビット実数のリストで書く
    assert!(matches!(&types[1], DataType::FixedSizeList(item, 4) if *item.data_type() == DataType::Float32), "{types:?}");
    assert!(stats.iter().any(|s| s.contains("LOOKUP t.埋め込み（仮想データセット）: 呼び出し 5 回")), "{stats:#?}");

    // 書いたベクトルを読み直して、別の変数に入れる・そのまま書き出す・NULL かを調べる
    let (table, types, _) = run(&format!(
        "{TEXTS}
   LOOKUP t.埋め込み key=(文 -> text) keep=(vector -> v);
   OUTPUT t.o keep=(i v);
RUN;
STREAM t.o where=(i ^= 3);
   写し = v;
   空 = v is null;
   IF i = 2 THEN 写し = null;
   OUTPUT t.p keep=(i v 写し 空);
RUN;"
    ))
    .await
    .unwrap();
    assert_eq!(
        rows(&table),
        ["|1|[1.0,0.0,0.0,0.0]|[1.0,0.0,0.0,0.0]|false|", "|2|[0.70710677,0.0,0.70710677,0.0]||false|", "|4|||true|", "|5|||true|"],
        "{table}"
    );
    assert_eq!(types[1], types[2], "{types:?}");

    // STREAM でも呼べる（1回の呼び出しで1行。rows= は書かなくてよい）
    let (table, _, _) = run("STREAM t.埋め込み key=('青' -> text); OUTPUT t.o; RUN;").await.unwrap();
    assert_eq!(rows(&table), ["|青|[0.0,1.0,0.0,0.0]|"], "{table}");
}

/// 受け取った行の番号（counter）: 1 回の呼び出しで 1 行なので、いつも 1。NULL の文は呼び出さないので NULL
#[tokio::test(flavor = "multi_thread")]
async fn 受け取った行の番号はいつも_1() {
    let (table, types, _) = run("STREAM t.埋め込み keep=(vector counter) key=('青' -> text); OUTPUT t.o; RUN;").await.unwrap();
    assert_eq!(rows(&table), ["|[0.0,1.0,0.0,0.0]|1|"], "{table}");
    assert_eq!(types[1], DataType::Int64);

    let (table, _, _) = run(&format!(
        "{TEXTS}
   LOOKUP t.埋め込み key=(文 -> text) keep=(vector -> v counter -> n);
   OUTPUT t.o keep=(i n);
RUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|1|1|", "|2|1|", "|3|1|", "|4|1|", "|5||"], "{table}");

    let (table, _, _) = run(&format!(
        "{TEXTS}
   FOREACH t.埋め込み key=(文 -> text) keep=(counter);
      OUTPUT t.o keep=(i counter);
   END;
RUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|1|1|", "|2|1|", "|3|1|", "|4|1|"], "{table}");
}

#[tokio::test(flavor = "multi_thread")]
async fn ベクトルに使えない書き方はエラー() {
    let cases = [
        ("x = v = v;", "ベクトル(4)は比較できません（演算子 =。NULL かどうかは x is null / x is not null で調べます）"),
        ("x = v + 1;", "演算子 + はベクトル(4)には使えません"),
        ("IF v THEN x = 1;", "IF の条件にベクトル(4)は使えません"),
        ("GROUPBY t.g key=(v) sum=i;", "GROUPBY: key= にベクトルの変数は使えません（「v」はベクトル(4)）"),
        ("GROUPBY t.g key=(i) max=v;", "GROUPBY: max= はベクトルの変数には使えません（「v」はベクトル(4)）"),
        ("GROUPBY t.g key=(i) sum=v;", "GROUPBY: sum= は数値の変数にだけ使えます（「v」はベクトル(4)）"),
        ("LOOKUP t.o key=(v v -> v2) keep=(i -> j);", "LOOKUP t.o: key= に書けるベクトルの列は1つまでです（2つ目は「v2」）"),
        ("LOOKUP t.o key=(v) keep=(i -> j) rows=2;", "LOOKUP t.o: LOOKUP には rows= は書けません（LOOKUP はいつも、いちばん近い1行です"),
        ("FOREACH t.o key=(i) keep=(v -> w) rows=2; END;", "FOREACH t.o: rows= を書けるのは、仮想データセットと、key= にベクトルの列がある FOREACH だけです"),
        ("FOREACH t.o key=(v) keep=(i -> j) rows=(i * 1.5); END;", "FOREACH t.o の rows= には整数を書きます（実数になっています）"),
        ("LOOKUP t.o key=(i -> v) keep=(i -> j);", "key= の列「v」に対応する変数「i」の型が違います（PDV: 整数、参照データ: ベクトル(4)）"),
        ("LOOKUP t.o key=(i) keep=(cosine);", "LOOKUP t.o: 参照データに列「cosine」がありません"),
        ("LOOKUP t.o key=(i) keep=(v -> w) search=approx;", "LOOKUP t.o: search= を書けるのは、key= にベクトルの列があるときだけです"),
        ("FOREACH t.o key=(v) keep=(i -> j) search=approx; END;", "FOREACH t.o: search=approx の FOREACH には rows= が必要です"),
        ("LOOKUP t.o key=(v) keep=(i -> j) search=fast;", "search= には exact（全部比べる。正確）か approx（近似で探す。速い）を書きます"),
        ("LOOKUP t.埋め込み key=(i -> text) keep=(vector -> w);", "key= の列「text」に対応する変数「i」の型が違います（PDV: 整数、参照データ: 文字列）"),
        ("LOOKUP t.埋め込み keep=(vector -> w);", "key="),
    ];
    for (stmt, want) in cases {
        let e = run(&format!(
            "{TEXTS}
   LOOKUP t.埋め込み key=(文 -> text) keep=(vector -> v);
   v2 = v;
   OUTPUT t.o keep=(i v v2);
RUN;
STREAM t.o;
   {stmt}
   OUTPUT t.p;
RUN;"
        ))
        .await
        .unwrap_err();
        assert!(e.contains(want), "{stmt}: {e}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn 近さを_cosine_で比べ_キーなしの_foreach_で総当たりにする() {
    // 文ごとに、自分以外でいちばん近い文を選ぶ（i = 4・5 はベクトルが NULL なので、近さも NULL）
    let (table, _, stats) = run(&format!(
        "{TEXTS}
   LOOKUP t.埋め込み key=(文 -> text) keep=(vector -> v);
   OUTPUT t.o keep=(i v);
RUN;
STREAM t.o;
   最高 = -2.0;
   相手 = 0;
   空の数 = 0;
   FOREACH t.o keep=(i -> j v -> w);
      近さ = cosine(v, w);
      IF 近さ is null THEN 空の数 ++;
      IF j ^= i and 近さ > 最高 THEN DO;
         最高 = 近さ;
         相手 = j;
      END;
   END;
   自分 = round(cosine(v, v), 0.001);
   最高 = round(最高, 0.001);
   OUTPUT t.p keep=(i 相手 最高 自分 空の数);
RUN;"
    ))
    .await
    .unwrap();
    // 赤 と 赤 りんご は 0.707（45度）、青 空 とは 0（直角）。同じ近さなら先に回した方
    assert_eq!(rows(&table), ["|1|2|0.707|1.0|2|", "|2|1|0.707|1.0|2|", "|3|1|0.0|1.0|2|", "|4|0|-2.0||5|", "|5|0|-2.0||5|"], "{table}");
    assert!(stats.iter().any(|s| s.contains("FOREACH t.o: 5 行読み込み、キー 1 件、1キーあたり最大 5 件")), "{stats:#?}");

    for (stmt, want) in [
        ("x = cosine(v, 1);", "cosine"),
        ("x = cosine(v);", "cosine(ベクトル, ベクトル)"),
        ("x = cosine(i, v);", "ベクトル"),
    ] {
        let e = run(&format!(
            "{TEXTS}
   LOOKUP t.埋め込み key=(文 -> text) keep=(vector -> v);
   OUTPUT t.o keep=(i v);
RUN;
STREAM t.o;
   {stmt}
   OUTPUT t.p;
RUN;"
        ))
        .await
        .unwrap_err();
        assert!(e.contains(want), "{stmt}: {e}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn key_にベクトルを書くと近い順に返す() {
    // 文ごとのベクトルと、組（i が奇数なら 1、偶数なら 0）を書いておく。i = 4・5 はベクトルが NULL
    let prepare = format!(
        "{TEXTS}
   LOOKUP t.埋め込み key=(文 -> text) keep=(vector -> v);
   組 = mod(i, 2);
   OUTPUT t.o keep=(i 組 v);
RUN;"
    );
    // LOOKUP: いちばん近い1行と、その近さ（cosine）。ベクトルが NULL なら見つからない
    let (table, types, stats) = run(&format!(
        "{prepare}
STREAM t.o where=(i ^= 2);
   LOOKUP t.o key=(v) keep=(cosine -> 近さ i -> 相手) where=(i ^= 1) in=有;
   近さ = round(近さ, 0.001);
   有無 = 有;
   OUTPUT t.p keep=(i 近さ 相手 有無);
RUN;"
    ))
    .await
    .unwrap();
    // 赤（i = 1）は、自分を除くと 赤 りんご（i = 2）が 0.707。青 空（i = 3）は自分が 1
    assert_eq!(rows(&table), ["|1|0.707|2|1|", "|3|1.0|3|1|", "|4|||0|", "|5|||0|"], "{table}");
    assert_eq!(types[1], DataType::Float64);
    assert!(
        stats.iter().any(|s| s.contains("LOOKUP t.o: 4 行読み込み、キー 1 件、1キーあたり最大 4 件。key= のベクトル（長さ 4）は、近い順に探します（キーの中を全部比べます）。ベクトルが NULL の 2 行は、比べる相手にしません")),
        "{stats:#?}"
    );
    assert!(stats.iter().any(|s| s.contains("4 回引いて、見つからなかったのは 2 回（うち key= が NULL 2 回）")), "{stats:#?}");

    // FOREACH: 近い順に rows= 行まで。等しさの鍵（組）と並べると、その中だけを比べる
    let (table, _, _) = run(&format!(
        "{prepare}
STREAM t.o;
   全部 = 0;
   FOREACH t.o key=(v) keep=(i -> j);
      全部 = 全部 * 10 + j;
   END;
   上位 = 0;
   FOREACH t.o key=(v) keep=(i -> j) rows=2;
      上位 = 上位 * 10 + j;
   END;
   組の中 = 0;
   末尾 = -2.0;
   FOREACH t.o key=(組 v) keep=(i -> j cosine) rows=(i + 1) in=有;
      組の中 = 組の中 * 10 + j;
      末尾 = round(cosine, 0.001);
   END;
   有無 = 有;
   OUTPUT t.p keep=(i 全部 上位 組の中 末尾 有無);
RUN;"
    ))
    .await
    .unwrap();
    // 赤（1）から近い順: 赤（1.0）、赤 りんご（0.707）、青 空（0）。同じ近さなら先に読んだ行
    assert_eq!(
        rows(&table),
        ["|1|123|12|13|0.0|1|", "|2|213|21|2|1.0|1|", "|3|312|31|31|0.0|1|", "|4|0|0|0|-2.0|0|", "|5|0|0|0|-2.0|0|"],
        "{table}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn search_approx_でも行が少なければ全部比べる() {
    let (table, _, stats) = run(&format!(
        "{TEXTS}
   LOOKUP t.埋め込み key=(文 -> text) keep=(vector -> v);
   OUTPUT t.o keep=(i v);
RUN;
STREAM t.o where=(i <= 3);
   LOOKUP t.o key=(v) keep=(i -> 相手) where=(i ^= 1) search=approx;
   FOREACH t.o key=(v) keep=(i -> j) rows=2 search=exact;
      末尾 = j;
   END;
   OUTPUT t.p keep=(i 相手 末尾);
RUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|1|2|2|", "|2|2|1|", "|3|3|1|"], "{table}");
    assert!(stats.iter().any(|s| !s.contains("キーの中を全部比べます") && s.contains("search=approx ですが、どのキーも 50000 行より少ないので、全部比べます（正確です）")), "{stats:#?}");
}

#[test]
fn 定義ファイルの誤りを伝える() {
    let tmp = WorkDir::create(None).unwrap();
    let path = tmp.path().join("埋め込み.ysgio");
    let load = |src: &str| {
        std::fs::write(&path, src).unwrap();
        etl_engine::embed::load_def(&path).map_err(|e| e.message().into_owned())
    };
    assert_eq!(load("\u{feff}type = \"embedding\"\nmodel = \"minishlab/potion-multilingual-128M\"\n").unwrap().unwrap().model.as_deref(), Some("minishlab/potion-multilingual-128M"));
    assert_eq!(load("type = \"embedding\"\npath = \"../モデル/小\"\n").unwrap().unwrap().path.as_deref(), Some("../モデル/小"));
    // スクリプトの定義（DATASET）は None
    assert!(load("DATASET keep=x; x = 1; OUTPUT; END;").unwrap().is_none());
    for (src, want) in [
        ("type = \"embedding\"\n", "埋め込み.ysgio: 1行目 1文字目: 文の埋め込みの定義には、model =（モデルの名前）か path =（モデルのフォルダ）を書きます"),
        ("type = \"embedding\"\nmodel = \"a/b\"\npath = \"x\"\n", "model = と path = は、どちらか一方を書きます"),
        ("type = \"embedding\"\nmodel = a\n", "埋め込み.ysgio: 2行目 9文字目: 定義（TOML）の書き方に誤りがあります"),
        ("type = \"embedding\"\nmodel = \"a/b\"\nmodel = \"c/d\"\n", "定義（TOML）の書き方に誤りがあります"),
        ("type = \"embedding\"\nsize = 3\n", "文の埋め込みの定義に書けるのは model / path です（「size」があります）"),
        ("model = \"a/b\"\n", "定義の種類がありません。type = に"),
        ("type = \"embedding\"\nmodel = \"../../x\"\n", "model = は「作者/モデル名」の形で書きます"),
    ] {
        let e = load(src).unwrap_err();
        assert!(e.contains(want), "{src}: {e}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn モデルのフォルダが無ければ場所を伝える() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::write(tmp.path().join("埋め込み.ysgio"), "type = \"embedding\"\npath = \"無い\"\n").unwrap();
    let script = parse_script(&format!("LIB_W t '{dir}';\nSTREAM t.埋め込み key=('a' -> text); OUTPUT t.o; RUN;")).unwrap();
    let e = run_script(&script, &RunOptions::default(), &mut |_| {}).await.unwrap_err().message().into_owned();
    assert!(e.contains("埋め込み.ysgio: path= のフォルダ「") && e.contains("無い」に、モデルのファイル（config.json / tokenizer.json / model.safetensors）がそろっていません"), "{e}");
}
