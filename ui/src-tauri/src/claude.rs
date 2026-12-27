//! Claude に相談を送る（公式の SDK）。リファレンスは会話の前提（システムプロンプト）に置き、
//! キャッシュを使って、続けて相談するときの費用を下げる。
//!
//! リファレンスが1文字でも変わるとキャッシュを使えないので、日付などをここで足さない。

use std::sync::{LazyLock, Mutex};

use anthropic::types::beta::messages::{
    BetaCacheControlEphemeral, BetaEffortLevel, BetaFallbacksParam, BetaMessageParam, BetaMessageStreamEvent, BetaOutputConfig, BetaStopReason, BetaTextBlockParam,
    MessageCreateParams,
};
use anthropic::{ApiErrorKind, CallError, Client, StreamError};

const MODEL: &str = "claude-opus-5-5";
/// 返事の長さの上限（考える分を含む）。1回の費用の上限にもなる
const MAX_TOKENS: i64 = 16_000;

/// 100万トークンあたりのドル
struct Price {
    input: f64,
    write: f64,
    read: f64,
    output: f64,
}

/// 2026-12-21 に公式の料金表で確かめた値。知らないモデルは None（費用を出さない）
fn price(model: &str) -> Option<Price> {
    match model {
        "claude-opus-5-5" => Some(Price { input: 4.0, write: 5.0, read: 0.2, output: 20.0 }),
        // 断られたときに、代わりに答えることがあるモデル
        "claude-opus-5" | "claude-opus-4-8" => Some(Price { input: 5.0, write: 6.25, read: 0.5, output: 25.0 }),
        _ => None,
    }
}

static REFERENCE: LazyLock<String> = LazyLock::new(etl_engine::share::reference);

/// 1つのモデルが使った量（トークン）
#[derive(Clone, Debug, PartialEq)]
struct Attempt {
    model: String,
    input: i64,
    write: i64,
    read: i64,
    output: i64,
}

/// 実際に使った量。途中で止めても、そこまでの分を出せるように、届くたびに書き換える
#[derive(Default)]
pub struct Meter(Mutex<Vec<Attempt>>);

impl Meter {
    /// 画面に出す文。まだ何も届いていなければ None
    pub fn text(&self, done: bool) -> Option<String> {
        let used = self.0.lock().unwrap();
        if used.is_empty() {
            return None;
        }
        let sum = |f: fn(&Attempt) -> i64| used.iter().map(f).sum::<i64>();
        let cost: Option<f64> = used
            .iter()
            .map(|a| price(&a.model).map(|p| (a.input as f64 * p.input + a.write as f64 * p.write + a.read as f64 * p.read + a.output as f64 * p.output) / 1e6))
            .sum();
        let cost = cost.map_or("費用は計算できません".into(), |c| format!("約 {}", dollars(c)));
        let (read, output) = (sum(|a| a.read), sum(|a| a.output));
        let sent = sum(|a| a.input + a.write) + read;
        let cached = if read > 0 { format!("（うち {} は使い回し）", commas(read)) } else { String::new() };
        let mut out = if done {
            format!("今回の費用: {cost}（送った {}{cached}、返事 {} トークン）", commas(sent), commas(output))
        } else {
            format!("今回の費用: {cost} と、止めるまでに作られた返事の分（送った {}{cached} トークン）", commas(sent))
        };
        let last = &used[used.len() - 1].model;
        if last != MODEL {
            out += &format!("。{MODEL} が断ったので、{last} が答えました");
        }
        Some(out)
    }
}

fn dollars(c: f64) -> String {
    if c < 0.01 { "$0.01 未満".into() } else { format!("${c:.2}") }
}

fn commas(n: i64) -> String {
    let s = n.to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// トークンの数の見当。正しい数は Claude に送らないと分からないので、送る前は文字の数から見積もる
fn guess_tokens(text: &str) -> f64 {
    let ascii = text.bytes().filter(u8::is_ascii).count();
    (text.chars().count() - ascii) as f64 + ascii as f64 / 2.5
}

/// 送る前に出す、費用の目安
pub fn estimate(markdown: &str) -> String {
    static KNOWN: LazyLock<f64> = LazyLock::new(|| guess_tokens(&REFERENCE));
    let p = price(MODEL).expect("使うモデルの料金");
    let ask = guess_tokens(markdown) * p.input;
    let first = (*KNOWN * p.write + ask) / 1e6;
    let next = (*KNOWN * p.read + ask) / 1e6;
    let most = MAX_TOKENS as f64 * p.output / 1e6;
    format!("費用の目安: 送る分が約 {}（5分以内に続けて送ると約 {}）。返事の分は長さしだいで、最大 {}", dollars(first), dollars(next), dollars(most))
}

fn params(markdown: &str) -> MessageCreateParams {
    MessageCreateParams::new(MODEL, [BetaMessageParam::user(markdown)], MAX_TOKENS)
        .system([BetaTextBlockParam::new(REFERENCE.as_str()).cache_control(BetaCacheControlEphemeral::new())])
        .output_config(BetaOutputConfig::new().effort(BetaEffortLevel::Medium))
        // 安全のための仕組みが誤って断ったときは、同じ会社の別のモデルが答える
        .add_beta("server-side-fallback-2026-07-01")
        .fallbacks(BetaFallbacksParam::Default)
}

/// 返事を使えない・最後まで受け取れなかった理由
#[derive(Debug, PartialEq)]
pub struct Failure {
    pub why: String,
    /// 断られた。途中までの返事も使わない
    pub refused: bool,
}

impl From<String> for Failure {
    fn from(why: String) -> Self {
        Failure { why, refused: false }
    }
}

/// 相談を送り、返事を send に少しずつ渡す
pub async fn ask(client: &Client, markdown: &str, meter: &Meter, send: impl Fn(String)) -> Result<(), Failure> {
    let mut stream = client.beta().messages().create_stream(params(markdown)).accumulate().await.map_err(|e| explain(&e))?;
    while let Some(event) = stream.try_next().await.map_err(|e| explain_stream(&e))? {
        match event {
            BetaMessageStreamEvent::MessageStart(e) => {
                let (m, u) = (&e.message, &e.message.usage);
                *meter.0.lock().unwrap() = vec![Attempt {
                    model: m.model.to_string(),
                    input: u.input_tokens,
                    write: u.cache_creation_input_tokens.unwrap_or(0),
                    read: u.cache_read_input_tokens.unwrap_or(0),
                    output: u.output_tokens,
                }];
            }
            e => {
                if let Some(text) = e.text_delta() {
                    send(text.to_string());
                }
            }
        }
    }
    let message = stream.final_message().await.map_err(|e| explain_stream(&e))?;
    let u = &message.usage;
    let mut used = vec![Attempt {
        model: message.model.to_string(),
        input: u.input_tokens,
        write: u.cache_creation_input_tokens.unwrap_or(0),
        read: u.cache_read_input_tokens.unwrap_or(0),
        output: u.output_tokens,
    }];
    // 途中でモデルが替わったときは、替わる前の分もここに入る
    if let Some(each) = u.iterations.as_ref().filter(|i| i.len() > 1) {
        used = each
            .iter()
            .map(|i| Attempt {
                model: i.model().map_or_else(|| message.model.to_string(), |m| m.to_string()),
                input: i.input_tokens().unwrap_or(0),
                write: i.cache_creation_input_tokens().unwrap_or(0),
                read: i.cache_read_input_tokens().unwrap_or(0),
                output: i.output_tokens().unwrap_or(0),
            })
            .collect();
    }
    *meter.0.lock().unwrap() = used;
    match message.stop_reason {
        Some(BetaStopReason::Refusal) => Err(Failure { why: "Claude の安全のための仕組みが、この相談への返事を断りました".into(), refused: true }),
        Some(BetaStopReason::MaxTokens) => Err("返事が長さの上限に届いたので、途中で切れています。依頼を小さく分けてください".to_string().into()),
        _ => Ok(()),
    }
}

fn explain_kind(kind: ApiErrorKind, message: Option<&str>) -> String {
    let why = match kind {
        ApiErrorKind::Authentication => "API キーが正しくないか、無効になっています。「API キー…」で入れ直してください",
        ApiErrorKind::PaymentRequired => "支払いの設定かクレジットに問題があります。Claude Console の Billing を確かめてください",
        ApiErrorKind::PermissionDenied => "この API キーでは使えません。Claude Console で、キーの権限を確かめてください",
        ApiErrorKind::RateLimit => "短い時間に送れる量を超えました。少し待ってから送ってください",
        ApiErrorKind::ContentTooLarge => "渡す内容が大きすぎます。渡すものを減らしてください",
        ApiErrorKind::Overloaded | ApiErrorKind::InternalServerError | ApiErrorKind::ServiceUnavailable | ApiErrorKind::GatewayTimeout => "Claude 側が混み合っているか、不具合が起きています。少し待ってから送ってください",
        ApiErrorKind::BadRequest => "Claude が受け付けませんでした（クレジットが足りないときも、ここに出ます）",
        _ => "Claude から誤りが返りました",
    };
    match message {
        Some(m) => format!("{why}（Claude の説明: {m}）"),
        None => why.into(),
    }
}

const TIMEOUT: &str = "Claude からの返事が来ませんでした。少し待ってから送ってください";
const CONNECTION: &str = "Claude につながらないか、途中で切れました。インターネットの接続を確かめてください";

fn explain(e: &CallError) -> String {
    match e {
        CallError::Api(e) => explain_kind(e.kind(), e.message()),
        CallError::Timeout(_) => TIMEOUT.into(),
        CallError::Connection(_) => CONNECTION.into(),
        e => format!("Claude とのやり取りで誤りが起きました（{e}）"),
    }
}

fn explain_stream(e: &StreamError) -> String {
    match e {
        StreamError::Event(e) => explain_kind(e.kind(), e.message()),
        StreamError::Timeout(_) => TIMEOUT.into(),
        StreamError::Connection(_) => CONNECTION.into(),
        e => format!("Claude とのやり取りで誤りが起きました（{e}）"),
    }
}

#[cfg(test)]
mod tests {
    //! SDK の偽の返事で確かめる（外には送らない）
    use super::*;
    use anthropic::transport::mock::MockHttpClient;
    use anthropic::types::beta::messages::BetaMessage;
    use anthropic::types::shared::ErrorType;

    fn run(api: &MockHttpClient, meter: &Meter) -> (Result<(), Failure>, String) {
        let got = Mutex::new(String::new());
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let r = rt.block_on(ask(&api.client(), "# 相談\n直して", meter, |t| got.lock().unwrap().push_str(&t)));
        (r, got.into_inner().unwrap())
    }

    fn reply(text: &str) -> BetaMessage {
        let mut m = BetaMessage::mock(text);
        m.model = MODEL.into();
        m.usage.input_tokens = 1_000;
        m.usage.cache_creation_input_tokens = Some(0);
        m.usage.cache_read_input_tokens = Some(100_000);
        m.usage.output_tokens = 2_000;
        m
    }

    #[test]
    fn 相談を送り_返事と費用を受け取る() {
        let api = MockHttpClient::new();
        api.push_message_stream(reply("直しました。 ここです。"));
        let meter = Meter::default();
        assert_eq!(run(&api, &meter), (Ok(()), "直しました。 ここです。".into()));
        // 0.004 + 0.02 + 0.04 = 0.064
        assert_eq!(meter.text(true).unwrap(), "今回の費用: 約 $0.06（送った 101,000（うち 100,000 は使い回し）、返事 2,000 トークン）");

        let sent = api.last_request();
        let body = sent.json();
        assert_eq!((body["model"].as_str(), body["fallbacks"].as_str()), (Some(MODEL), Some("default")));
        assert_eq!(body["system"][0]["text"], REFERENCE.as_str());
        assert_eq!(body["system"][0]["cache_control"]["type"], "ephemeral");
        assert_eq!(body["output_config"]["effort"], "medium");
        assert!(body["messages"].to_string().contains("# 相談") && !body["messages"].to_string().contains("リファレンス"));
        assert_eq!(sent.header("anthropic-beta"), Some("server-side-fallback-2026-07-01"));
    }

    #[test]
    fn 断られた_切れた_を成功にしない() {
        for (stop, why) in [(BetaStopReason::Refusal, "断りました"), (BetaStopReason::MaxTokens, "途中で切れて")] {
            let api = MockHttpClient::new();
            let mut m = reply("途中まで");
            m.stop_reason = Some(stop);
            api.push_message_stream(m);
            let meter = Meter::default();
            let e = run(&api, &meter).0.unwrap_err();
            assert!(e.why.contains(why) && e.refused == (why == "断りました"));
            assert!(meter.text(true).is_some());
        }
    }

    #[test]
    fn 誤りを日本語で説明し_キーを出さない() {
        for (status, kind, why) in [(401, ErrorType::Authentication, "入れ直して"), (400, ErrorType::InvalidRequest, "クレジット")] {
            let api = MockHttpClient::new();
            api.push_api_error(status, kind, "the reason");
            let e = run(&api, &Meter::default()).0.unwrap_err().why;
            assert!(e.contains(why) && e.contains("the reason") && !e.contains("test-key"), "{e}");
        }
    }

    #[test]
    fn 替わったモデルの分も足す() {
        let a = |model: &str| Attempt { model: model.into(), input: 100_000, write: 0, read: 0, output: 0 };
        let meter = Meter(Mutex::new(vec![a(MODEL), a("claude-opus-4-8")]));
        let t = meter.text(true).unwrap();
        assert!(t.contains("約 $0.90") && t.ends_with("claude-opus-4-8 が答えました"), "{t}");
        let meter = Meter(Mutex::new(vec![a("知らないモデル")]));
        assert!(meter.text(false).unwrap().contains("計算できません"));
        println!("{}", estimate("# 相談"));
    }
}
