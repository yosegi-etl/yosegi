// 「AI に相談」のウインドウ。渡すものを選び、できあがる Markdown を見てから、コピーするか送る。
// 文面は Rust 側（etl_engine::share）が作る。外に送るのは、キーがあって「Claude に送る」を押したときだけ（形はリファレンス 21章）
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { createKeyDialog } from "./keys";

/** 今のスクリプトと、最後の実行の記録（まだ実行していなければ空） */
interface Context {
  source: string;
  folder: string;
  stats: string;
  log: string;
  pandora: string;
  values: string;
  stale: boolean;
}

interface Table {
  title: string;
  columns: string[];
  rows: (string | null)[][];
  total_rows: number;
  /** システム仮想データセット（sys.*）の中身が入りうる表。中身は渡さない */
  withheld?: boolean;
}

/** sys.* の中身が入りうるものを、渡さなかったときに代わりに書く文 */
export const WITHHELD = tx("この PC の中身を読むシステム仮想データセット（sys.env・sys.file など）を読むステップなので、中身は渡しません");

const SAMPLE_ROWS = 20;

/** 結果の表の先頭を、Markdown の表にする */
export function sampleTables(tables: Table[]): string {
  const line = (cells: string[]) => `| ${cells.map((c) => c.replace(/\|/g, "\\|").replace(/[\r\n]+/g, " ")).join(" | ")} |`;
  if (!tables.length) return tx("結果の表はありません（エラーで止まったか、書いたデータセットがありません）。");
  return tables
    .map((t) => {
      if (t.withheld) return tx(`{0}: {1} 行（{2}）`, t.title, t.total_rows, WITHHELD);
      const rows = t.rows.slice(0, SAMPLE_ROWS);
      const head = tx(`{0}: {1} 行{2}`, t.title, t.total_rows, t.total_rows > rows.length ? tx(`のうち先頭 {0} 行`, rows.length) : "");
      return [head, "", line(t.columns), line(t.columns.map(() => "---")), ...rows.map((r) => line(r.map((v) => v ?? "NULL")))].join("\n");
    })
    .join("\n\n");
}

function el<K extends keyof HTMLElementTagNameMap>(tag: K, props: Partial<HTMLElementTagNameMap[K]> = {}, ...children: (Node | string)[]): HTMLElementTagNameMap[K] {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
}

/** ウインドウを作り、開く関数を返す */
// send には、画面に見せたものをそのまま渡す。キーが無いときは null（見本）
export function createAsk(context: () => Context, send: (markdown: string | null) => void): () => void {
  const request = el("textarea", { className: "request", placeholder: tx("依頼を書いてください（例: 顧客名が空になる行があります。原因の候補と、確かめ方を教えてください）") });
  const item = (text: string, title: string) => {
    const check = el("input", { type: "checkbox" });
    return { check, label: el("label", { title }, check, " " + text) };
  };
  const columns = item(tx("列の名前と型"), tx("スクリプトで使っているデータセットの列"));
  const paths = item(tx("LIB の場所"), tx("外すと「（場所は省略）」に置き換えます"));
  const stats = item(tx("統計"), tx("「統計」の数値（行数・読込サイズ・メモリ・時間）。データの値は入りません。遅いとき・データが増えたときの相談に"));
  const log = item(tx("ログ"), tx("エラーと、統計の文章。エラーには、データの値が入ることがあります"));
  const pandora = item(tx("パンドラの箱"), tx("最初の例として、データの値が入ることがあります"));
  const values = item(tx(`データの値（「出力」の先頭 {0} 行）`, SAMPLE_ROWS), tx("「出力」にあるデータセットの値がそのまま入ります"));
  const ran = [stats, log, pandora, values];
  const add = el("select", { title: tx("スクリプトに出てこないデータセットの列も渡す") });
  const extras = el("span");
  let extra: string[] = [];
  const preview = el("textarea", { className: "preview", readOnly: true });
  const message = el("span", { className: "problem" });
  const save = el("button", { textContent: tx("リファレンスを保存"), title: tx("言語の書き方を1つのファイルにします。AI のチャットに、1つの会話で1回だけ添付してください。言語が新しくなると番号が変わるので、保存し直してください") });
  const copy = el("button", { textContent: tx("コピー") });
  const sendEl = el("button");
  const cost = el("div", { className: "note" });
  let hasKey = false;
  const keyEl = el("button", { textContent: tx("API キー…"), title: tx("AI に直接送るためのキーをしまう・消す") });
  keyEl.addEventListener("click", createKeyDialog(showSend));
  const close = el("button", { textContent: tx("閉じる") });
  const dialog = el(
    "dialog",
    { className: "lookup ask" },
    el("h2", {}, tx("AI に相談")),
    request,
    el("div", { className: "items" }, tx("渡すもの:"), columns.label, paths.label, ...ran.map((i) => i.label)),
    el("div", { className: "items" }, add, extras),
    el("div", { className: "note" }, tx("渡す内容（自動で隠すのは場所だけです。注釈や定数に名前などが残っていないか、確かめてください。「送る」を押すまで、外には送りません）")),
    preview,
    cost,
    el("div", { className: "foot" }, message, keyEl, save, copy, sendEl, close),
  );
  document.body.append(dialog);

  let now = context();
  let seq = 0; // 古い答えが後から届いても使わないための番号
  const say = (text: string, error = false) => {
    message.textContent = text;
    message.className = error ? "problem error" : "problem";
  };

  /** キーがあるかどうかで、送るボタンと費用の目安を変える */
  async function showSend() {
    try {
      hasKey = await invoke<boolean>("has_key");
    } catch (e) {
      hasKey = false;
      say(String(e), true);
    }
    sendEl.textContent = hasKey ? tx("Claude に送る") : tx("送る（見本）");
    sendEl.title = hasKey ? tx("上の内容とリファレンスを Claude（Opus 5.5）に送ります。費用がかかります") : tx("返事が届く流れを試します。見本の返事が出るだけで、外には何も送りません");
    await showCost();
  }
  async function showCost() {
    const text = hasKey ? await invoke<string>("estimate_ai", { markdown: preview.value }) : tx("API キーが無いので、「送る」は見本の返事だけです。");
    cost.textContent = text;
  }

  async function update() {
    const mine = ++seq;
    copy.disabled = sendEl.disabled = true; // 画面と違うものをコピーしないように、作り終わるまで押せない
    say("");
    const given = (i: { check: HTMLInputElement }, text: string) => (i.check.checked || !text ? text : null);
    const ask = {
      request: request.value,
      columns: columns.check.checked,
      extra,
      paths: paths.check.checked,
      stats: given(stats, now.stats),
      log: given(log, now.log),
      pandora: given(pandora, now.pandora),
      values: given(values, now.values),
      stale: now.stale,
    };
    try {
      const text = await invoke<string>("ask_markdown", { source: now.source, folder: now.folder, ask });
      if (mine !== seq) return;
      const top = preview.scrollTop;
      preview.value = text;
      preview.scrollTop = top;
      await showCost();
      if (mine !== seq) return;
      copy.disabled = sendEl.disabled = false;
    } catch (e) {
      if (mine === seq) say(tx("作れませんでした: ") + String(e), true);
    }
  }

  function showExtras() {
    extras.replaceChildren(
      ...extra.map((name) => {
        const b = el("button", { textContent: `${name} ×`, title: tx("外す") });
        b.addEventListener("click", () => {
          extra = extra.filter((n) => n !== name);
          showExtras();
          update();
        });
        return b;
      }),
    );
    add.disabled = !columns.check.checked;
  }

  async function listDatasets() {
    add.replaceChildren(el("option", { value: "", textContent: tx("ほかのデータセットを足す…") }));
    const { source, folder } = now;
    const libraries = await invoke<{ name: string }[]>("list_libraries", { source, folder });
    for (const { name } of libraries) {
      if (name.toLowerCase() === "sys") continue; // リファレンスに載っている
      const members = await invoke<string[]>("list_datasets", { source, folder, library: name });
      add.append(...members.map((m) => el("option", { value: `${name}.${m}`, textContent: `${name}.${m}` })));
    }
  }

  let timer: number | undefined;
  request.addEventListener("input", () => {
    copy.disabled = sendEl.disabled = true;
    clearTimeout(timer);
    timer = setTimeout(update, 200);
  });
  for (const i of [columns, paths, ...ran])
    i.check.addEventListener("change", () => {
      showExtras();
      update();
    });
  add.addEventListener("change", () => {
    if (add.value && !extra.includes(add.value)) extra.push(add.value);
    add.value = "";
    showExtras();
    update();
  });
  copy.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(preview.value);
      say(tx("コピーしました。AI のチャットに貼ってください"));
    } catch {
      preview.select();
      say(document.execCommand("copy") ? tx("コピーしました。AI のチャットに貼ってください") : tx("コピーできませんでした。選んだ文を Ctrl+C でコピーしてください"));
    }
  });
  sendEl.addEventListener("click", () => {
    dialog.close();
    send(hasKey ? preview.value : null);
  });
  save.addEventListener("click", async () => {
    try {
      say(tx("保存しました: ") + (await invoke<string>("save_reference")));
    } catch (e) {
      say(String(e), true);
    }
  });
  close.addEventListener("click", () => dialog.close());

  return () => {
    now = context();
    // 値が入りうるものは、開くたびに「渡さない」に戻す
    columns.check.checked = true;
    paths.check.checked = false;
    extra = [];
    for (const [i, text] of [[stats, now.stats], [log, now.log], [pandora, now.pandora], [values, now.values]] as const) {
      i.check.checked = false;
      i.check.disabled = !text;
      i.label.className = text ? "" : "off";
    }
    showExtras();
    update();
    showSend();
    listDatasets().catch((e) => say(tx("データセットの一覧を読めませんでした: ") + String(e), true));
    dialog.showModal();
    request.focus();
  };
}
