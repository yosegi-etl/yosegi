# 25章 YouTube のデータを読む（youtube）

YouTube の動画のコメントと、動画の情報（題・再生数など）を、データセットと同じように読めます。

使うのは、見本に入っている `youtube` フォルダです。`LIB` で名前を付けます。

```text
LIB yt 'youtube';

STREAM yt.comments key=('動画ID' -> video_id) rows=200;
   OUTPUT work.コメント;
RUN;
```

| 欲しいもの | 使うもの | `key=` のキー |
|---|---|---|
| 動画のコメント（最上位だけ） | [`yt.comments`](#252-コメントを読むcomments) | `video_id`（動画 ID） |
| コメントへの返信 | [`yt.replies`](#253-返信を読むreplies) | `parent_id`（親のコメントの ID） |
| 動画の題・再生数・長さなど | [`yt.videos`](#254-動画の情報を読むvideos) | `video_id`（動画 ID） |

- `youtube` フォルダは `samples.zip` に入っています。スクリプトを置くフォルダに写して使います（別の場所に置くときは、`LIB` にその場所を書きます）。
- 動画 ID は、動画の URL の `v=` の後ろの 11 文字です。
- 呼び出し方（`key=`・`rows=`・`where=`）は、`sys` の仮想データセットと同じです（[17.2](17_日付や番号の並びを作る（sys）.md)）。読むだけで、書き込みはできません。
- 中身は、列の並びなどを書いた定義のファイルです。書き換えれば、列を足したり減らしたりできます（[26章](26_WebAPIを定義して読む（api）.md)）。

> この章の例は、API キーと通信が要るので、ほかの章のように自動では確かめていません。3 つの定義は、2026-12-29 に実際の動画を読んで確かめました（25.3 の流れと、25.4 の結果の表）。ほかの例は、文に誤りが無いことだけを確かめています。

## 25.1 用意するもの（API キー）

YouTube Data API の **API キー**が要ります。公開されている情報だけを読むので、ログイン（OAuth）は要りません。

1. Google Cloud Console でプロジェクトを作り、「YouTube Data API v3」を有効にします。
2. 「認証情報」で API キーを作ります（`AIza` で始まる文字です）。
3. キーを、次のどちらかに置きます。スクリプトには書きません。

| 動かし方 | 置き場所 |
|---|---|
| エディタ | メニューの「ヘルプ → API キーの管理…」の「YouTube Data API」の行に登録する |
| コマンド（`yosegi`） | 環境変数 `YOUTUBE_API_KEY` |

エディタで登録したキーは、OS の資格情報の保管場所にしまいます。ファイルにも、環境変数にも入れません。

## 25.2 コメントを読む（comments）

動画 ID を渡すと、最上位のコメントを、1 件 1 行で返します。

| 列 | 型 | 中身 |
|---|---|---|
| `video_id` | 文字列 | 渡した動画 ID |
| `comment_id` | 文字列 | コメントの ID |
| `text` | 文字列 | 本文（書いたままの文字） |
| `author` | 文字列 | 投稿者の表示名 |
| `author_channel_id` | 文字列 | 投稿者のチャンネル ID |
| `like_count` | 整数 | 高評価の数 |
| `reply_count` | 整数 | 返信の数 |
| `published_at` | 日時 | 投稿した日時（この PC の時刻） |
| `updated_at` | 日時 | 最後に直した日時（この PC の時刻） |

- **並び**: ほぼ新しい順です（ピン留めのコメントが先頭に来ます）。
- **`rows=` を書くと、そこで読むのをやめます。** 書かなければ、全部のコメントを読みます（コメントの多い動画では、時間がかかり、1 日の上限も使います。[25.5](#255-1-日の上限と読めないとき)）。

動画ごとに、コメントの数と高評価の合計を出す例です。

```text
LIB yt 'youtube';
STREAM yt.comments key=('動画ID' -> video_id);
   GROUPBY work.集計 key=video_id sum=(1 -> 件数 reply_count like_count);
RUN;
```

動画 ID の表があるときは、内側の `FOREACH` で 1 本ずつ読みます。

```text
STREAM 例.動画一覧;
   FOREACH yt.comments keep=(comment_id text like_count published_at) key=(動画ID -> video_id) rows=100;
      OUTPUT work.コメント;
   END;
RUN;
```

## 25.3 返信を読む（replies）

コメントの ID を渡すと、そのコメントへの返信を返します。先に読んだコメントに、内側の `FOREACH` でつなぎます。

```text
LIB yt 'youtube';

STREAM yt.comments key=('jNQXAC9IVRw' -> video_id) rows=250;
   OUTPUT work.コメント;
RUN;

STREAM work.コメント where=(reply_count > 0);
   FOREACH yt.replies keep=(reply_id text published_at) key=(comment_id -> parent_id);
      OUTPUT work.返信 keep=(comment_id reply_id text published_at);
   END;
RUN;
```

- 列は、`parent_id`（渡した親の ID）・`reply_id`（返信の ID）と、`comments` と同じ `text`・`author`・`author_channel_id`・`like_count`・`published_at`・`updated_at` です。
- **`where=(reply_count > 0)` で、返信のあるコメントだけに絞ります。** 絞らないと、返信の無いコメントの分も YouTube を呼び、1 日の上限を使います。

## 25.4 動画の情報を読む（videos）

動画 ID を渡すと、その動画の情報を 1 行で返します。

| 列 | 型 | 中身 |
|---|---|---|
| `video_id` | 文字列 | 渡した動画 ID |
| `title` | 文字列 | 題 |
| `description` | 文字列 | 説明 |
| `channel_id` | 文字列 | チャンネル ID |
| `channel_title` | 文字列 | チャンネルの名前 |
| `published_at` | 日時 | 公開した日時（この PC の時刻） |
| `category_id` | 文字列 | カテゴリの番号 |
| `tags` | 文字列 | タグ（`,` でつないだもの）。無ければ NULL |
| `duration` | 整数 | 長さ（秒） |
| `live` | 文字列 | `none`（ふつうの動画）・`live`（配信中）・`upcoming`（配信の予定） |
| `view_count` | 整数 | 再生数 |
| `like_count` | 整数 | 高評価の数。隠してある動画は NULL |
| `comment_count` | 整数 | コメントの数。コメントを閉じている動画は NULL |
| `privacy` | 文字列 | `public`（公開）・`unlisted`（限定公開） |
| `live_start` | 日時 | 配信を始めた日時。配信でなければ NULL |
| `live_end` | 日時 | 配信を終えた日時 |
| `live_chat_id` | 文字列 | 配信中のチャットの ID。配信中でなければ NULL |

YouTube で最初に公開された動画を読む例です（結果は 2026-12-29 のもの。再生数は読むたびに変わります）。

```text
LIB yt 'youtube';
STREAM yt.videos key=('jNQXAC9IVRw' -> video_id);
   OUTPUT work.動画 keep=(video_id title channel_title published_at duration view_count);
RUN;
```

```text
+-------------+---------------+---------------+---------------------+----------+------------+
| video_id    | title         | channel_title | published_at        | duration | view_count |
+-------------+---------------+---------------+---------------------+----------+------------+
| jNQXAC9IVRw | Me at the zoo | jawed         | 2005-04-24T12:31:52 | 19       | 452951565  |
+-------------+---------------+---------------+---------------------+----------+------------+
```

`published_at` は、この PC の時刻です（上は日本時間。YouTube の持つ時刻は 2005-04-24 03:31:52 UTC）。

`LOOKUP` で、動画 ID の表に題と再生数を付ける例です。

```text
STREAM 例.動画一覧;
   LOOKUP yt.videos keep=(title view_count duration) key=(動画ID -> video_id);
   OUTPUT work.結果;
RUN;
```

## 25.5 1 日の上限と、読めないとき

**1 日の上限**: YouTube Data API は、既定で 1 日 10,000 単位まで使えます（太平洋時間の 0 時に戻ります）。この章のものは、YouTube を 1 回呼ぶごとに 1 単位です。

| 読むもの | 呼ぶ回数 |
|---|---|
| `yt.videos` | 動画 1 本につき 1 回 |
| `yt.comments` | コメント 100 件につき 1 回 |
| `yt.replies` | 親のコメント 1 件につき 1 回（返信が 100 件を超えたら、100 件ごとに 1 回） |

**読めないとき**は、エラーで止めずに 0 行として続け、わけをパンドラの箱に出します（`sys.dir` と同じ決まりです）。

| パンドラの箱のわけ | 起きること |
|---|---|
| API キーがありません | キーを登録していない（[25.1](#251-用意するものapi-キー)） |
| API キーが正しいか、確かめてください | キーの写し間違い、または消されたキー |
| この動画は、コメントを受け付けていません | コメントを閉じている動画 |
| この動画は見つかりません | コメントを読もうとした動画の ID の間違い、消された動画、非公開の動画（`yt.videos` は、知らせずに 0 行です） |
| 1 日の上限に達しました | その日は、もう読めない |

**読めないもの**: 低評価の数、終わった配信のチャット、字幕の本文、自分のチャンネルだけに見える情報は、この章のものでは読めません。
