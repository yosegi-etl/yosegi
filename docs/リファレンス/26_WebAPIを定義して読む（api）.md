# 26章 Web API を定義して読む（.ysgio の type = "api"）

「GET で呼ぶと、JSON で行の並びが返る」型の Web API は、**定義のファイルを 1 つ書く**と、データセットと同じように読めます。プログラムは書きません。

定義は TOML で書き、ライブラリのフォルダに `名前.ysgio` で置きます。ファイルの名前が、データセットの名前になります。

```toml
# youtube/videos.ysgio
type = "api"
url = "https://youtube.googleapis.com/youtube/v3/videos"
key = "youtube"
key_header = "X-goog-api-key"
args = [["video_id", "id"]]
params = { part = "snippet,statistics" }
rows = "items"
columns = [
   ["title",      "string", "snippet.title"],
   ["view_count", "int",    "statistics.viewCount"],
]
```

```text
LIB yt 'youtube';
STREAM yt.videos key=('jNQXAC9IVRw' -> video_id);
   OUTPUT work.動画;
RUN;
```

```text
+-------------+---------------+------------+
| video_id    | title         | view_count |
+-------------+---------------+------------+
| jNQXAC9IVRw | Me at the zoo | 452963072  |
+-------------+---------------+------------+
```

呼び出し方（`key=`・`rows=`・`where=`・`keep=`）は、ほかの仮想データセットと同じです（[17.2](17_日付や番号の並びを作る（sys）.md)）。読むだけで、書き込みはできません。

> この章の YouTube の例は、API キーと通信が要るので、ほかの章のように自動では確かめていません。2026-12-29 に、実際の動画で動かして確かめました。定義から行を作る所は、この PC の中に立てた小さなサーバーで、自動で確かめています。

| 節 | 内容 |
|---|---|
| [26.1](#261-定義に書くもの) | 定義に書くもの |
| [26.2](#262-列と型) | 列と型、返事の中の場所の書き方 |
| [26.3](#263-続きのページを読む) | 続きのページを読む |
| [26.4](#264-api-キー) | API キーと、キーを送る相手の決まり |
| [26.5](#265-読めないとき) | 読めないとき |
| [26.6](#266-見本youtube-の-3-つの定義) | 見本（YouTube の 3 つの定義） |

## 26.1 定義に書くもの

| 名前 | 要るか | 書くこと |
|---|---|---|
| `type` | 必ず | `"api"` |
| `url` | 必ず | 呼ぶ場所。`https://` で始めます。`?` より後ろは書きません |
| `columns` | 必ず | 列の並び（[26.2](#262-列と型)） |
| `args` | | `key=` で受け取る値。`["受け取る名前", "渡すパラメータ"]` を並べます |
| `params` | | いつも渡すパラメータ。`{ 名前 = "値" }` |
| `rows` | | 返事の中の、行の並びの場所。書かなければ、返事そのもの |
| `page` | | 続きのページの読み方（[26.3](#263-続きのページを読む)） |
| `key`・`key_header` | | API キーの名前と、キーを入れる見出し（[26.4](#264-api-キー)） |
| `error`・`[errors]` | | 断られたときの知らせ（[26.5](#265-読めないとき)） |

- **`args` の値は、文字列です。** 受け取った値は、結果の先頭の列にもなります（上の例の `video_id`）。値が NULL なら、呼ばずに 0 行です。
- `params` の値も、文字列で書きます（数も `"100"` のように囲みます）。
- 暗号化しない `http://` を書けるのは、この PC の中の相手（`http://localhost`・`http://127.0.0.1`）だけです。
- ここに無い名前を書くと、エラーになります。誤りは、ファイルの名前と行を付けて知らせます。

```text
エラー: videos.ysgio: 9行目 4文字目: 列「view_count」の型「number」は使えません（型は string / int / float / bool / datetime / seconds / list）
```

## 26.2 列と型

`columns` には、`["列の名前", "型", "返事の中の場所"]` を並べます。場所を省くと、列の名前と同じ場所を読みます。

**場所**は、名前を `.` でつないで書きます。並びの中の 1 つは、番号（0 から）で書きます。

| 返事（1 行分） | 場所 | 値 |
|---|---|---|
| `{"id": "a1"}` | `id` | `a1` |
| `{"snippet": {"title": "題"}}` | `snippet.title` | `題` |
| `{"errors": [{"reason": "x"}]}` | `errors.0.reason` | `x` |

| 型 | 列の型 | 読めるもの |
|---|---|---|
| `string` | 文字列 | 文字列。数と真偽値は、文字にします |
| `int` | 整数 | 数。`"123"` のような文字列の数も読みます |
| `float` | 実数 | 数。文字列の数も読みます |
| `bool` | 真偽値 | `true`・`false` |
| `datetime` | 日時 | `2026-12-01T09:00:00Z` の形（ISO 8601）。この PC の時刻にします |
| `seconds` | 整数 | `PT1M30S` の形の長さ（ISO 8601）を、秒にします（90） |
| `list` | 文字列 | 文字列の並びを、`,` でつなぎます（`["a","b"]` → `a,b`） |

その場所に値が無いとき、型に合わないときは、NULL です（エラーにはしません）。

`rows` の場所にあるものが、並びなら 1 つが 1 行、並びでなければ全体で 1 行です。何も無ければ 0 行です。

## 26.3 続きのページを読む

多くの API は、1 回に返す数に上限があり、続きは「返事の中の印を、次の呼び出しのパラメータに渡す」形で読みます。`page` に、その 2 つを書きます。

```toml
page = ["pageToken", "nextPageToken"]   # [続きを読むパラメータ, 返事の中の、続きの印の場所]
```

- 印が返ってくる間、続きを読みます。印が無くなれば、終わりです。
- **`rows=` に届いたら、続きは読みません。** `where=` を書いたときは、合う行が `rows=` に届くまで読みます。
- `page` を書かなければ、呼ぶのは 1 回だけです。

対応しているのは、この「印を渡す」形だけです。ページの番号を自分で増やす形（`page=2`）や、見出し（Link）で続きを知らせる形は、まだ読めません。

## 26.4 API キー

キーの要る API は、`key` にキーの名前、`key_header` にキーを入れる見出しの名前を書きます。キーそのものは、定義にもスクリプトにも書きません。

| `key` に書く名前 | キーの置き場所 | 送れる相手 |
|---|---|---|
| `"youtube"` | エディタの「ヘルプ → API キーの管理…」の「YouTube Data API」。コマンドでは環境変数 `YOUTUBE_API_KEY` | `youtube.googleapis.com`・`www.googleapis.com` |

**キーは、決まった相手にしか送りません。** 人からもらった定義が、登録してあるキーを別のサーバーへ送ろうとしても、定義を読む所でエラーになります。

```text
エラー: 品物.ysgio: 4行目 7文字目: キー「youtube」を送れる相手は youtube.googleapis.com / www.googleapis.com だけです（url = の相手は「example.com」）
```

- キーは、見出しで送ります。URL にも、エラーの文にも入りません。
- 今、使えるキーの名前は `"youtube"` だけです。キーをパラメータで渡す API と、ログイン（OAuth）の要る API は、まだ読めません。
- キーの要らない API は、`key` を書かなければ、そのまま読めます。

## 26.5 読めないとき

つながらない・断られた・キーが無いときは、エラーで止めずに 0 行として続け、わけをパンドラの箱に出します（`sys.dir` と同じ決まりです）。

断られたときの知らせは、`error` と `[errors]` で決められます。`error` に、返事の中の「理由の名前」の場所を書き、`[errors]` に、名前ごとの文を書きます。

```toml
error = "error.errors.0.reason"

[errors]
commentsDisabled = "この動画は、コメントを受け付けていません"
quotaExceeded = "1 日の上限に達しました"
```

```text
[パンドラの箱]
  2行目 STREAM yt.comments: yt.comments: この動画は、コメントを受け付けていません。0行としました（1 回。最初: video_id = '…'）
```

`[errors]` に無い理由は、状態の番号と理由の名前を出します（`相手が断りました（404 videoNotFound）`）。

## 26.6 見本（YouTube の 3 つの定義）

`samples/youtube` に、YouTube Data API の定義が 3 つあります。

| データセット | 鍵 | 返す行 |
|---|---|---|
| `yt.videos` | `video_id` | 動画の情報（1 行） |
| `yt.comments` | `video_id` | 最上位のコメント（新しい順。100 件ずつ読む） |
| `yt.replies` | `parent_id` | そのコメントへの返信（100 件ずつ読む） |

コメントと返信は、別のデータセットです。返信が欲しいときは、内側の `FOREACH` でつなぎます。

```text
LIB yt 'youtube';

STREAM yt.comments key=('jNQXAC9IVRw' -> video_id) rows=250;
   OUTPUT work.コメント;
RUN;

STREAM work.コメント where=(reply_count > 0 and reply_count < 50);
   FOREACH yt.replies keep=(reply_id text published_at) key=(comment_id -> parent_id);
      OUTPUT work.返信 keep=(comment_id reply_count reply_id text published_at);
   END;
RUN;
```

2026-12-29 に動かした結果は、コメント 250 行、返信 61 行（返信のあるコメント 25 件）でした。コメントごとの返信の行の数は、どれも `reply_count` と同じでした。

**[25章](25_YouTubeのデータを読む（youtube）.md) の `youtube.comments`・`youtube.videos` との違い**: 25 章のものは、初めからあるライブラリです（`LIB` も定義も要りません）。`youtube.comments` は、返信を親のすぐ後ろに並べて 1 つの表で返します。この章の定義は、列や渡すパラメータを自分で変えられます。YouTube を呼ぶ回数（1 日の上限）の数え方は、どちらも同じです（[25.4](25_YouTubeのデータを読む（youtube）.md)）。
