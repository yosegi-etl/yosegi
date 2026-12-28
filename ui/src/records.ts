// 「インスタントログ」のタブ（デバッグの間だけ出る）: 1文ずつ進めた（F10・F11）ときの、止まるたびの PDV を1行ずつ積む、その場かぎりの記録。
// 列は PDV の変数。左に、実行した文の行（その行の値にした文。色の付いた値を変えた文）と、入力の何行目か。前の行から変わった値に色を付ける。
// 実行した文の行は、1 つ前に止まった行（止まるのは「実行する直前」なので、次に止まったときには、その文を実行し終えている）。
// 止まった行から 1 を引いても合わない（間のコメント・空の行、何行かにまたがる文、IF・FOREACH で飛んだとき）ので、前に止まった行を覚えて出す。
// 続行（F5）で止める点まで飛ぶと、空に戻す（飛んだ間の PDV は見ていないので、つながらない）。
// エンジンは何も覚えない: 止まるたびに届く変数の値（Pause）を、画面で積むだけ
import { tx } from "./i18n";
import { count, el, vectorCell } from "./grid";
import type { Pause } from "./debug";

/** 積んでおく行の数（これを超えたら、古い行から消す） */
const MAX_ROWS = 200;

interface Row {
  line: number;
  at_end: boolean;
  dataset: string;
  row: number;
  values: (string | null)[];
}

export function createRecords(pane: HTMLElement) {
  const title = el("div", "", "status result-title");
  const name = el("b");
  const note = el("span");
  title.append(name, note);
  const body = el("div", "", "record-body");
  let vars: Pause["vars"] = [];
  let rows: Row[] = [];
  let fresh = true; // 次に止まったら、新しい記録を始める（デバッグの始め・続行の後）
  let table: HTMLTableElement | null = null;

  const empty = (text: string) => pane.replaceChildren(el("div", text, "note"));

  function head() {
    table = el("table");
    const tr = el("tr");
    const line = el("th", tx("実行した行"), "rownum");
    line.title = tx("この行の値にした文の行（色の付いた値を変えた文）。「読込」は、入力の次の行を読んだところ。今止まっている文は、エディタの矢印の行");
    const input = el("th", tx("入力行"), "rownum");
    input.title = tx("入力のデータセットの何行目を処理しているか");
    tr.append(line, input, ...vars.map((v) => Object.assign(el("th", v.name), { title: v.kind })));
    table.append(tr);
    body.replaceChildren(table);
    pane.replaceChildren(body, title);
  }

  function add(r: Row, before: Row | undefined) {
    const tr = el("tr");
    const input = el("td", count(r.row), "rownum");
    input.title = tx(`{0} の {1} 行目`, r.dataset, count(r.row));
    // 実行した文: 前に止まった行。入力の行が変わったときは、行の読み込み。記録の最初は、分からない
    const moved = !!before && (before.row !== r.row || before.dataset !== r.dataset);
    const done = el("td", !before ? "" : moved ? tx("読込") : String(before.line), "rownum");
    done.title = !before ? tx("ここから記録を始めました") : moved ? tx("入力の次の行を読みました") : tx(`{0} 行目の文を実行しました`, before.line);
    tr.append(done, input);
    r.values.forEach((v, j) => {
      const td = el("td", "", vars[j].numeric ? "num" : "text");
      if (v === null) td.append(el("span", "(NULL)", "null"));
      else if (vars[j].kind.startsWith("ベクトル")) td.append(vectorCell(v));
      else td.textContent = v;
      // 前の行から変わった値
      if (before && before.values[j] !== v) td.classList.add("changed");
      tr.append(td);
    });
    // 入力の行が変わった所に、区切りの線
    if (moved) tr.classList.add("new-row");
    table!.append(tr);
  }

  return {
    /** デバッグを始めた */
    start() {
      rows = [];
      fresh = true;
      empty(tx("1文ずつ進める（F10・F11）と、止まるたびの PDV を1行ずつ積みます。続行（F5）で空に戻ります"));
    },
    /** 続行（F5）で飛ぶ: 次に止まったら、新しい記録を始める */
    jump() {
      fresh = true;
    },
    /** 止まった: PDV を1行足す */
    show(p: Pause) {
      // ステップが変わると、変数の並びが変わる: 新しい記録を始める
      const same = vars.length === p.vars.length && vars.every((v, i) => v.name === p.vars[i].name);
      if (fresh || !same || !table) {
        rows = [];
        vars = p.vars;
        head();
      }
      fresh = false;
      const r: Row = { line: p.line, at_end: p.at_end, dataset: p.dataset, row: p.row, values: p.vars.map((v) => v.value) };
      add(r, rows[rows.length - 1]);
      rows.push(r);
      if (rows.length > MAX_ROWS) {
        rows.shift();
        table!.rows[1].remove();
      }
      name.textContent = p.dataset;
      note.textContent = tx(`止まった回数: {0}{1}`, count(rows.length), rows.length === MAX_ROWS ? tx("（古い行は消しています）") : "");
      body.scrollTop = body.scrollHeight; // いちばん新しい行（下）を見せる
    },
  };
}
