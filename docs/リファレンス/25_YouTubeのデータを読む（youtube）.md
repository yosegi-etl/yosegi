# 25章 YouTube のデータを読む（youtube）

YouTube の動画のコメントと、動画の情報（題・再生数など）を、データセットと同じように読めます。`youtube` は、初めからあるライブラリです（`LIB` の文は要りません）。

```text
STREAM youtube.comments key=('動画ID' -> video_id) rows=200;
   OUTPUT work.コメント;
RUN;
```

| 欲しいもの | 使うもの |
|---|---|
| 動画のコメントと、その返信 | [`youtube.comments`](#252-youtubecommentsコメント) |
| 動画の題・再生数・長さなど | [`youtube.videos`](#253-youtubevideos動画の情報) |

呼び出し方（`key=`・`rows=`・`where=`）は、`sys` の仮想データセットと同じです（[17.2](17_日付や番号の並びを作る（sys）.md)）。読むだけで、書き込みはできません。

列や渡すパラメータを自分で決めたいとき、ほかの API を読みたいときは、定義のファイルを書きます（[26章](26_WebAPIを定義して読む（api）.md)）。

> この章の例は、API キーと通信が要るので、ほかの章のように自動では確かめていません。2026-12-29 に、実際の動画で動かして確かめました。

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

## 25.2 youtube.comments（コメント）

鍵は `video_id`（動画 ID。動画の URL の `v=` の後ろの 11 文字）です。その動画のコメントを、1 件 1 行で返します。

| 列 | 型 | 中身 |
|---|---|---|
| `video_id` | 文字列 | 渡した動画 ID |
| `comment_id` | 文字列 | コメントの ID |
| `parent_id` | 文字列 | 返信なら、親のコメントの ID。最上位のコメントは NULL |
| `text` | 文字列 | 本文（書いたままの文字） |
| `author` | 文字列 | 投稿者の表示名 |
| `author_channel_id` | 文字列 | 投稿者のチャンネル ID |
| `like_count` | 整数 | 高評価の数 |
| `reply_count` | 整数 | 返信の数。返信の行は NULL |
| `published_at` | 日時 | 投稿した日時（この PC の時刻） |
| `updated_at` | 日時 | 最後に直した日時（この PC の時刻） |

- **並び**: 最上位のコメントは、ほぼ新しい順です（ピン留めのコメントが先頭に来ます）。返信は、親のコメントのすぐ後ろに、古い順に並びます。
- **`rows=` を書くと、そこで読むのをやめます。** 書かなければ、全部のコメントを読みます（コメントの多い動画では、時間がかかり、1 日の上限も使います。[25.4](#254-1-日の上限と読めないとき)）。

動画ごとに、コメントの数と高評価の合計を出す例です。

```text
STREAM youtube.comments key=('動画ID' -> video_id);
   最上位 = 0;
   IF parent_id is null THEN 最上位 = 1;
   GROUPBY work.集計 key=video_id sum=(1 -> 件数 最上位 like_count);
RUN;
```

動画 ID の表があるときは、内側の `FOREACH` で 1 本ずつ読みます。

```text
STREAM 例.動画一覧;
   FOREACH youtube.comments keep=(comment_id text like_count published_at) key=(動画ID -> video_id) rows=100;
      OUTPUT work.コメント;
   END;
RUN;
```

## 25.3 youtube.videos（動画の情報）

鍵は `video_id`（動画 ID）です。その動画の情報を 1 行で返します。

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
STREAM youtube.videos key=('jNQXAC9IVRw' -> video_id);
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
   LOOKUP youtube.videos keep=(title view_count duration) key=(動画ID -> video_id);
   OUTPUT work.結果;
RUN;
```

## 25.4 1 日の上限と、読めないとき

**1 日の上限**: YouTube Data API は、既定で 1 日 10,000 単位まで使えます（太平洋時間の 0 時に戻ります）。この章のものは、YouTube を 1 回呼ぶごとに 1 単位です。

| 読むもの | 呼ぶ回数 |
|---|---|
| `youtube.videos` | 動画 1 本につき 1 回 |
| `youtube.comments` | 最上位のコメント 100 件につき 1 回。返信が 6 件以上あるコメントは、1 件につき、さらに 1 回（返信 100 件ごと） |

**読めないとき**は、エラーで止めずに 0 行として続け、わけをパンドラの箱に出します（`sys.dir` と同じ決まりです）。

| パンドラの箱のわけ | 起きること |
|---|---|
| API キーがありません | キーを登録していない（[25.1](#251-用意するものapi-キー)） |
| API キーが正しくありません | キーの写し間違い、または消されたキー |
| この動画は、コメントを受け付けていません | コメントを閉じている動画 |
| この動画は見つかりません | 動画 ID の間違い、消された動画、非公開の動画 |
| 1 日の上限に達しました | その日は、もう読めない |

**読めないもの**: 低評価の数、終わった配信のチャット、字幕の本文、自分のチャンネルだけに見える情報は、この章のものでは読めません。
