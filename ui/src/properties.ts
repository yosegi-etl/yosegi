// データセットのプロパティの画面（ツリーのデータセットを右クリック →「プロパティ…」）。
// 中身は Rust 側（etl_engine::properties）が調べる。Parquet は、ファイルの終わりの目録だけを読むので、大きなファイルでもすぐ出る
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { shownName } from "./grid";

/** Rust 側の PropertiesReply */
/** フロー図で、データセットにマウスを乗せたときに出す中身（HTML）: 種類・行数・大きさと、列の一覧（名前と型。多ければ初めの 30 個）。
 *  まだ無い・読めないデータセットは、空 */
export async function datasetSummary(dataset: string, context: { source: string; folder: string }): Promise<string> {
  let p: Properties;
  try {
    p = await invoke<Properties>("dataset_properties", { ...context, dataset });
  } catch {
    return "";
  }
  const esc = (t: string) => t.replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" })[c]!);
  // 行数と、列（変数）の一覧だけを出す（大きさ・Row Group・更新の日時などは、プロパティの画面で見る。利用者の決め）
  const MAX = 30;
  const cells = [
    ...p.args.map(([name, type, required]) => `<span>${esc(name)}</span><i>${esc(type)}</i><em>${tx("key= の引数{0}", required ? "" : tx("（省ける）"))}</em>`),
    ...p.columns.slice(0, MAX).map(([name, type]) => `<span>${esc(name)}</span><i>${esc(type)}</i><em></em>`),
  ];
  const more = p.columns.length - MAX;
  return (
    (p.rows !== null ? `<div class="facts"><span>${tx("行数")}</span><b>${esc(tx(`{0} 行`, p.rows.toLocaleString()))}</b></div>` : "") +
    (cells.length ? `<div class="columns">${cells.join("")}</div>` : "") +
    (more > 0 ? tx(`<div class="more">…（あと {0} 列）</div>`, more) : "")
  );
}

interface Properties {
  kind: string;
  path: string | null;
  definition: string | null;
  file_bytes: number | null;
  modified: string | null;
  rows: number | null;
  row_groups: number | null;
  compression: string | null;
  raw_bytes: number | null;
  created_by: string | null;
  /** 仮想データセットの key= の引数: (名前, 型, 省略できないか) */
  args: [string, string, boolean][];
  /** 列: (名前, 型, 空の数, 最小, 最大, 圧縮した後の大きさ, 圧縮する前の大きさ) */
  columns: [string, string, number | null, string | null, string | null, number | null, number | null][];
  /** Row Group ごと: (行数, 圧縮した後の大きさ, 圧縮する前の大きさ, 列ごとの (最小, 最大, 空の数)) */
  groups: [number, number, number, [string | null, string | null, number | null][]][];
  /** 版（UPDATE・DELETE・INSERT。版 2 から）: (版, 更新した行の数, 消した行の数, 足した行の数, 変えた列) */
  versions: [number, number, number, number, string[]][];
  notes: string[];
}

function el<K extends keyof HTMLElementTagNameMap>(tag: K, text = "", cls = ""): HTMLElementTagNameMap[K] {
  const e = document.createElement(tag);
  e.textContent = text;
  if (cls) e.className = cls;
  return e;
}

/** 「1.2 GB」のような大きさ。バイト数も添える */
function size(bytes: number): string {
  const units = ["B", "KB", "MB", "GB", "TB"];
  let n = bytes;
  let u = 0;
  while (n >= 1024 && u < units.length - 1) {
    n /= 1024;
    u++;
  }
  return u === 0 ? `${bytes} B` : `${n >= 100 ? n.toFixed(0) : n.toFixed(1)} ${units[u]}`;
}
const sizeLong = (bytes: number) => (bytes < 1024 ? size(bytes) : tx(`{0}（{1} バイト）`, size(bytes), bytes.toLocaleString()));

/** データセットのプロパティを出す。open は、版を選んで中身を開く（渡せば、版の一覧に「開く」が出る） */
export async function showProperties(dataset: string, context: { source: string; folder: string; args?: string }, open?: (dataset: string, version?: number) => void) {
  const dialog = el("dialog", "", "properties");
  const body = el("div", "", "body");
  const close = el("button", tx("閉じる"));
  close.addEventListener("click", () => dialog.close());
  const foot = el("div", "", "foot");
  foot.append(close);
  dialog.append(el("h2", tx(`プロパティ — {0}`, shownName(dataset))), body, foot);
  dialog.addEventListener("close", () => dialog.remove());
  // 外側（暗い所）を押しても閉じる
  dialog.addEventListener("mousedown", (e) => {
    if (e.target === dialog) dialog.close();
  });
  body.append(el("p", tx("読み込み中…"), "none"));
  document.body.append(dialog);
  dialog.showModal();

  let p: Properties;
  try {
    p = await invoke<Properties>("dataset_properties", { ...context, dataset });
  } catch (e) {
    body.replaceChildren(el("p", tx("プロパティを読めませんでした: ") + String(e)));
    return;
  }

  // 全体のこと
  const facts = el("table", "", "facts");
  const fact = (name: string, value: string | null | undefined) => {
    if (value === null || value === undefined || value === "") return;
    const row = el("tr");
    row.append(el("th", name), el("td", value));
    facts.append(row);
  };
  fact(tx("種類"), p.kind);
  fact(tx("場所"), p.path);
  fact(tx("定義のファイル"), p.definition);
  fact(tx("ファイルの大きさ"), p.file_bytes === null ? null : sizeLong(p.file_bytes));
  if (p.raw_bytes !== null && p.file_bytes) fact(tx("圧縮する前の大きさ"), tx(`{0}（ファイルは、その {1}%）`, size(p.raw_bytes), Math.round((p.file_bytes / Math.max(p.raw_bytes, 1)) * 100)));
  fact(tx("最後に書いた日時"), p.modified);
  fact(tx("行数"), p.rows === null ? null : tx(`{0} 行`, p.rows.toLocaleString()));
  if (p.row_groups !== null) {
    const each = p.rows !== null && p.row_groups > 0 ? tx(`（1個あたり 約 {0} 行）`, Math.round(p.rows / p.row_groups).toLocaleString()) : "";
    fact(tx("Row Group の数"), tx(`{0} 個{1}`, p.row_groups.toLocaleString(), each));
  }
  if (p.versions.length) fact(tx("版"), tx(`{0}（UPDATE・DELETE・INSERT で、版 2 から増えます）`, p.versions[p.versions.length - 1][0]));
  fact(tx("列の数"), tx(`{0} 列`, p.columns.length));
  fact(tx("圧縮の方式"), p.compression);
  fact(tx("書いたプログラム"), p.created_by);
  body.replaceChildren(facts);

  // 仮想データセットの引数
  if (p.args.length) {
    const table = el("table", "", "columns");
    const head = el("tr");
    head.append(el("th", tx("引数（key=）")), el("th", tx("型")), el("th", tx("省略")));
    table.append(head);
    for (const [name, type, required] of p.args) {
      const row = el("tr");
      row.append(el("td", name), el("td", type), el("td", required ? tx("できない") : tx("できる")));
      table.append(row);
    }
    body.append(el("h3", tx("引数")), table);
  }

  // 列
  if (p.columns.length) {
    const stats = p.columns.some(([, , nulls, min, , bytes]) => nulls !== null || min !== null || bytes !== null);
    const total = p.columns.reduce((sum, c) => sum + (c[5] ?? 0), 0);
    const table = el("table", "", "columns");
    const head = el("tr");
    head.append(el("th", "#C", "num"), el("th", tx("列")), el("th", tx("型")));
    if (stats) head.append(el("th", tx("空の数"), "num"), el("th", tx("最小")), el("th", tx("最大")), el("th", tx("大きさ（圧縮後）"), "num"), el("th", tx("圧縮前"), "num"));
    table.append(head);
    const text = (v: string | null) => {
      const td = el("td", v ?? "—", v === null ? "value none" : "value");
      if (v !== null) td.title = v;
      return td;
    };
    p.columns.forEach(([name, type, nulls, min, max, bytes, raw], i) => {
      const row = el("tr");
      row.append(el("td", String(i + 1), "num"), el("td", name), el("td", type));
      if (stats) {
        const nullCell = el("td", nulls === null ? "—" : nulls.toLocaleString(), nulls === null ? "num none" : "num");
        if (nulls !== null && p.rows) nullCell.title = tx(`全体の {0}%`, ((nulls / p.rows) * 100).toFixed(1));
        const sizeCell = el("td", bytes === null ? "—" : size(bytes), bytes === null ? "num none" : "num");
        if (bytes !== null && total > 0) {
          // ファイルの中で、この列が占める割合
          const share = el("span", "", "share");
          const fill = el("span");
          fill.style.width = `${(bytes / total) * 100}%`;
          share.append(fill);
          sizeCell.append(share);
          sizeCell.title = tx(`列の合計の {0}%`, ((bytes / total) * 100).toFixed(1));
        }
        row.append(nullCell, text(min), text(max), sizeCell, el("td", raw === null ? "—" : size(raw), raw === null ? "num none" : "num"));
      }
      table.append(row);
    });
    body.append(el("h3", tx("列")), table);
  }

  // 版（UPDATE・DELETE で繋いだ更新分）。版を選んで、その時点の姿を開ける
  if (p.versions.length) {
    const table = el("table", "", "columns");
    const head = el("tr");
    head.append(el("th", tx("版"), "num"), el("th", tx("更新した行"), "num"), el("th", tx("消した行"), "num"), el("th", tx("足した行"), "num"), el("th", tx("変えた列")));
    if (open) head.append(el("th", ""));
    table.append(head);
    const last = p.versions[p.versions.length - 1][0];
    const line = (version: number, updated: string, deleted: string, inserted: string, columns: string) => {
      const row = el("tr");
      row.append(el("td", String(version), "num"), el("td", updated, "num"), el("td", deleted, "num"), el("td", inserted, "num"), el("td", columns));
      if (open) {
        const cell = el("td");
        const button = el("button", version === last ? tx("開く（最新）") : tx("この版を開く"));
        button.title = version === last ? tx("今の姿を開きます") : tx(`版 {0} の時点の姿を開きます（スクリプトでは STREAM {1} version={2};）`, version, dataset, version);
        button.addEventListener("click", () => {
          dialog.close();
          open(dataset, version === last ? undefined : version);
        });
        cell.append(button);
        row.append(cell);
      }
      table.append(row);
    };
    line(1, "—", "—", "—", tx("（元の行）"));
    for (const [version, updated, deleted, inserted, columns] of p.versions) {
      line(version, updated ? updated.toLocaleString() : "—", deleted ? deleted.toLocaleString() : "—", inserted ? inserted.toLocaleString() : "—", columns.join("、"));
    }
    // 版をまとめ直す: 最新の姿で書き直して、前の版を無くす（元に戻せないので、確かめてから）
    const vacuum = el("button", tx("版をまとめ直す…"));
    vacuum.title = tx(`最新の姿で書き直して、前の版と消した行を無くします（STREAM {0}; OUTPUT {1}; RUN; と同じ）。読むのが速くなり、ファイルが小さくなります。元に戻せません`, dataset, dataset);
    const result = el("span", "", "none");
    vacuum.addEventListener("click", async () => {
      const message = tx(`{0} の版をまとめ直します。\n\n最新の姿（版 {1}）で書き直して、前の版と、消した行を無くします。前の版には戻せなくなります。\nライブラリは LIB_W で書いておきます。大きなデータセットでは、時間がかかります。`, dataset, last);
      if (!(await invoke<boolean>("confirm", { message, yes: tx("まとめ直す") }))) return;
      vacuum.disabled = true;
      result.textContent = tx(" まとめ直しています…");
      try {
        await invoke("vacuum_dataset", { ...context, dataset });
      } catch (e) {
        vacuum.disabled = false;
        result.textContent = tx(" まとめ直せませんでした: ") + String(e);
        return;
      }
      // ツリー・開いているタブ・フローの図を読み直してもらい、プロパティを出し直す
      window.dispatchEvent(new CustomEvent("datasets-changed"));
      dialog.close();
      void showProperties(dataset, context, open);
    });
    const actions = el("p");
    // 行を足しただけ（INSERT）なら、まとめ直すものが無い（足した行は、ふつうの Row Group）。UPDATE・DELETE の版があるときだけ出す
    if (p.versions.some(([, updated, deleted]) => updated + deleted > 0)) actions.append(vacuum, result);
    body.append(el("h3", tx("版")), table, actions);
  }

  // Row Group ごとの内訳（閉じておく。列を選ぶと、その列の最小・最大・空の数が Row Group ごとに並ぶ）
  if (p.groups.length) {
    const box = el("details", "", "groups");
    box.append(el("summary", tx(`Row Group ごとの内訳（{0} 個）`, p.groups.length.toLocaleString())));
    const pick = el("select");
    p.columns.forEach(([name, type], i) => {
      const o = el("option", `${name}（${type}）`);
      o.value = String(i);
      pick.append(o);
    });
    const label = el("label", tx("最小・最大を見る列: "), "pick");
    label.append(pick);
    const hint = el("span", tx(" where= でこの列を絞るとき、範囲に入らない Row Group は読み飛ばせます"), "none");
    label.append(hint);
    const table = el("table", "", "columns");
    const biggest = Math.max(...p.groups.map((g) => g[1]), 1);
    const fill = () => {
      const c = Number(pick.value);
      const head = el("tr");
      head.append(el("th", "#RG"), el("th", tx("行数")), el("th", tx("大きさ（圧縮後）")), el("th", tx("圧縮前")), el("th", tx("最小")), el("th", tx("最大")), el("th", tx("空の数")));
      const rows = p.groups.map(([n, bytes, raw, columns], i) => {
        const [min, max, nulls] = columns[c] ?? [null, null, null];
        const row = el("tr");
        const sizeCell = el("td", size(bytes), "num");
        const share = el("span", "", "share");
        const bar = el("span");
        bar.style.width = `${(bytes / biggest) * 100}%`;
        share.append(bar);
        sizeCell.append(share);
        const text = (v: string | null) => {
          const td = el("td", v ?? "—", v === null ? "value none" : "value");
          if (v !== null) td.title = v;
          return td;
        };
        row.append(el("td", String(i + 1), "num"), el("td", n.toLocaleString(), "num"), sizeCell, el("td", size(raw), "num"), text(min), text(max), el("td", nulls === null ? "—" : nulls.toLocaleString(), nulls === null ? "num none" : "num"));
        return row;
      });
      table.replaceChildren(head, ...rows);
    };
    pick.addEventListener("change", fill);
    fill();
    box.append(label, table);
    body.append(box);
  }

  if (p.notes.length) {
    const notes = el("ul", "", "notes");
    for (const n of p.notes) notes.append(el("li", n));
    body.append(notes);
  }
}
