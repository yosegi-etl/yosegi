// デバッガで止まっている間に、表の中身を見る欄（右の欄のタブ）。「問合せ表」は LOOKUP・FOREACH・RECALL の表、「集計表」は GROUPBY の途中の集計。
// 左に、表を切り替えるボタン（1・2・3… と番号だけを縦に並べる）。右に、選んだ表の見出し（「7行目 LOOKUP …」）と中身。
// 中身はエンジン（src/inspect.rs）が、止まっている間だけ答える
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { shownStatement } from "./grid";

/** 見られる表1つ（ui/src-tauri/src/lib.rs の TableMessage） */
export interface TableInfo {
  line: number;
  label: string;
  /** キーの列と、引くときに使う変数 */
  keys: string[];
  key_vars: string[];
  values: string[];
  filtered: boolean;
}

type Row = (string | null)[];

interface View {
  count: number;
  key: Row;
  found: Row[];
  found_total: number;
  near: Row[];
  rows: Row[];
  matched: number;
  notes: string[];
}

function el<K extends keyof HTMLElementTagNameMap>(tag: K, text = "", cls = ""): HTMLElementTagNameMap[K] {
  const e = document.createElement(tag);
  e.textContent = text;
  e.className = cls;
  return e;
}

/** GROUPBY の途中の集計か（それ以外は、LOOKUP・FOREACH・RECALL の表） */
const isGroup = (t: TableInfo) => t.label.startsWith("GROUPBY");

/** groups が true なら「集計表」（GROUPBY だけ）、false なら「問合せ表」（それ以外） */
export function createTablesView(pane: HTMLElement, groups: boolean) {
  const kinds = groups ? tx("GROUPBY の集計") : tx("LOOKUP・FOREACH・RECALL の表");
  let all: TableInfo[] = []; // 届いた全部（エンジンに質問するときの番号は、この中の位置）
  let infos: TableInfo[] = [];
  let selected = ""; // 選んでいる表（行と見出し）。止まるたびに同じ表を出す
  let paused = false;
  let line = 0;
  let seq = 0; // 古い答えが後から届いても使わない
  // 左: 切り替えのボタン。右: 見出し（どの文の表か）・キーを探す欄・中身
  const list = el("div", "", "table-list");
  const title = el("div", "", "table-title");
  const filter = el("input");
  filter.placeholder = tx("キーを探す（一部でもよい）");
  const head = el("div", "", "table-head");
  head.append(title);
  // 上から: 見出し → 現在の問合せ結果 → キーを探す欄 → 表全体（探す欄は、表全体を絞るものなので、そのすぐ上に置く）
  const nowBox = el("div");
  const allBox = el("div");
  const right = el("div", "", "table-right");
  right.append(head, nowBox, filter, allBox);
  const split = el("div", "", "tables-split");
  split.append(list, right);
  const id = (t: TableInfo) => `${t.line} ${t.label}`;

  function rowsTable(t: TableInfo, rows: Row[]) {
    const table = el("table");
    const head = el("tr");
    for (const k of t.keys) head.append(el("th", k, "key"));
    for (const v of t.values) head.append(el("th", v));
    table.append(head);
    for (const row of rows) {
      const tr = el("tr");
      // 数は右に寄せる（下の欄の表と同じ）。文字列は引用符が付いて届くので、数だけが当たる
      row.forEach((v, i) => tr.append(el("td", v ?? "(NULL)", [v === null ? "null" : /^-?[\d,]+(\.\d+)?$/.test(v) ? "num" : "text", i < t.keys.length ? "key" : ""].join(" ").trim())));
      table.append(tr);
    }
    return table;
  }

  function render(t: TableInfo, v: View) {
    const out: HTMLElement[] = v.notes.map((n) => el("div", n, "note warn"));
    // 今の値で引いた結果。当たったときは、行にキーも出るので、見出しには書かない
    out.push(el("h3", tx("現在の問合せ結果")));
    if (v.found_total) {
      out.push(rowsTable(t, v.found));
      if (v.found_total > v.found.length) out.push(el("div", tx(`{0} 行のうち先頭 {1} 行`, v.found_total.toLocaleString(), v.found.length), "note"));
    } else {
      // 当たらなかったとき: 引いたキーを出し、値の列は 1 つにまとめて「対象なし」と出す
      const isRef = /^(LOOKUP|FOREACH)/.test(t.label);
      const table = rowsTable(t, []);
      const tr = el("tr");
      v.key.forEach((k) => tr.append(el("td", k ?? "(NULL)", k === null ? "null key" : "text key")));
      const none = el("td", tx("対象なし"), "none");
      none.colSpan = Math.max(t.values.length, 1);
      if (!t.values.length) (table.firstChild as HTMLElement).append(el("th", ""));
      tr.append(none);
      table.append(tr);
      out.push(table);
      if (isRef && v.key.includes(null)) out.push(el("div", tx("キーが NULL なので、どの行にも当たりません"), "note"));
      if (v.near.length) out.push(el("div", tx("似ているキーがあります（空白・全角半角・大文字小文字・先頭の 0 だけが違います）"), "note"), rowsTable(t, v.near));
      if (isRef && t.filtered) out.push(el("div", tx("この文には where= があるので、条件に合わない行は表に入っていません"), "note"));
    }
    if (t.label.startsWith("RECALL")) out.push(el("div", tx("この行で代入した値は、行の処理が終わったときに覚えます"), "note"));
    nowBox.replaceChildren(...out);
    // 表全体
    out.length = 0;
    const shown = v.rows.length;
    out.push(el("h3", tx(`表全体（キー {0} 件{1}）`, v.count.toLocaleString(), filter.value ? tx(`のうち、合うもの {0} 件`, v.matched.toLocaleString()) : "")));
    if (shown) out.push(rowsTable(t, v.rows));
    if (v.matched > shown || shown === 100) out.push(el("div", tx(`キーの順の先頭 {0} 行だけを出しています`, shown), "note"));
    allBox.replaceChildren(...out);
  }

  async function load() {
    const mine = ++seq;
    const t = infos.find((t) => id(t) === selected);
    const index = t ? all.indexOf(t) : -1;
    if (!paused || !t || index < 0) return;
    try {
      const v = await invoke<View | null>("inspect_table", { table: index, filter: filter.value });
      if (mine === seq && v) render(t, v);
    } catch (e) {
      if (mine === seq) {
        nowBox.replaceChildren(el("div", tx("表を見られません: ") + String(e), "error"));
        allBox.replaceChildren();
      }
    }
  }

  function renderList() {
    list.replaceChildren(
      ...infos.map((t, i) => {
        const b = el("button", String(i + 1), id(t) === selected ? "active" : "");
        b.title = tx(`{0}行目 {1}`, t.line, t.label);
        b.addEventListener("click", () => {
          selected = id(t);
          filter.value = "";
          renderList();
          load();
        });
        return b;
      }),
    );
    const now = infos.find((t) => id(t) === selected);
    title.textContent = now ? tx(`{0}行目 {1}`, now.line, shownStatement(now.label)) : "";
    title.title = title.textContent;
  }

  let timer: number | undefined;
  filter.addEventListener("input", () => {
    clearTimeout(timer);
    timer = setTimeout(load, 200);
  });

  return {
    /** デバッグを始める */
    start() {
      pane.replaceChildren(el("div", tx(`止まると、{0}の中身を出します`, kinds), "note"));
    },
    /** 止まった */
    show(tables: TableInfo[], at: number) {
      paused = true;
      all = tables;
      infos = tables.filter((t) => isGroup(t) === groups);
      line = at;
      if (!infos.length) {
        pane.replaceChildren(el("div", groups ? tx("このステップには、GROUPBY がありません") : tx("このステップには、LOOKUP・FOREACH・RECALL の表がありません（仮想データセットは表を作りません）"), "note"));
        return;
      }
      // まだ選んでいなければ、今の行の文の表、無ければ最初の表
      if (!infos.some((t) => id(t) === selected)) selected = id(infos.find((t) => t.line === line) ?? infos[0]);
      if (!pane.contains(split)) pane.replaceChildren(split);
      renderList();
      load();
    },
    /** 動き出した（中身は次に止まるまで残す） */
    resume() {
      paused = false;
      seq++;
    },
    end() {
      paused = false;
      seq++;
      infos = [];
      all = [];
      nowBox.replaceChildren();
      allBox.replaceChildren();
      pane.replaceChildren();
    },
  };
}
