// 「出力」のタブ: 左に、実行で書いたデータセットを切り替えるボタン（1・2・3… と番号だけを縦に並べる。問い合わせ表と同じ形）、
// 右に、選んだデータセットの名前（見出し）と、今の中身（grid.ts）
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { count, createGrid, el, isCsvFile, kindMark, shownName, type ResultTable } from "./grid";

/** 一覧に出すデータセット1つ（Rust 側の ResultReply） */
export interface Result {
  /** 画面に出す行（データセット名の無い OUTPUT など）なら null */
  name: string | null;
  step: number;
  dataset: string;
  /** ステップの頭の文の名前（STREAM か、行を足すステップの APPEND） */
  verb: string;
  line: number;
  rows: number;
  /** 書いた先の種類（Parquet・CSV など。分からなければ空） */
  kind: string;
  /** 先頭の数行（AI に相談）。withheld なら空 */
  head: ResultTable;
  /** システム仮想データセット（sys.*）の中身が入りうるので、AI への相談には中身を渡さない */
  withheld: boolean;
}

/** 一覧や相談に出す名前 */
export const resultName = (r: Result) => r.name ?? tx(`画面（{0}）`, r.dataset);
/** 画面に出す名前（work. を省く） */
const display = (r: Result) => (r.name ? shownName(r.name) : resultName(r));

/** visible は、今このタブが開いているか。open は、一覧の名前をダブルクリックしたとき（データセットのタブで開く） */
export function createResults(list: HTMLElement, view: HTMLElement, visible: () => boolean, open: (dataset: string) => void) {
  let selected = -1;
  let conditions: string[] = []; // データセットごとの、効いている WHERE の条件
  let shown: Result[] = [];
  // 右: いちばん上の 1 行に「データセットの名前 | フィルタ［条件の欄］［解除］| 出している行数 / 書いた全部の行数」。幅が変わるのは、条件の欄だけ。その下に表
  const name = el("b", "", "result-name");
  const rows = el("span", "", "result-rows");
  const inner = el("div", "", "result-grid");
  const grid = createGrid(inner, visible, { head: name, tail: rows, brief: (n) => tx(`{0} 行 / {1} 行`, count(n), count(shown[selected]?.rows ?? 0)) });

  function select(i: number) {
    if (selected >= 0) conditions[selected] = grid.condition();
    selected = i;
    [...list.children].forEach((b, j) => b.classList.toggle("active", j === i));
    const r = shown[i];
    name.replaceChildren(...kindMark(r.kind), display(r));
    name.title = tx(`{0}（ステップ {1}: {2}）`, resultName(r), r.step, `${r.verb} ${r.dataset}`) + "\n" + tx(`スクリプト位置:{0}行目`, r.line);
    grid.show((condition) => invoke<ResultTable>("view_result", { id: i, condition }), conditions[i]);
  }

  return {
    /** 実行で書いたデータセットの一覧を出す。最初は最後に書いたものを選ぶ */
    show(results: Result[], empty: string) {
      grid.close();
      selected = -1;
      conditions = results.map(() => "");
      shown = results;
      view.replaceChildren(inner);
      list.replaceChildren(
        ...results.map((r, i) => {
          const b = el("button", String(i + 1), "result-item");
          b.title = tx(`{0}（{1}行目 ・ {2} 行）\nステップ {3}: {4}\n押すと、今の中身を読み直します`, resultName(r), r.line, count(r.rows), r.step, `${r.verb} ${r.dataset}`) + (r.name ? tx("。ダブルクリックで、上のタブに開きます") : "");
          b.addEventListener("click", () => select(i));
          b.addEventListener("dblclick", () => r.name && !isCsvFile(r.name) && open(r.name));
          return b;
        }),
      );
      if (results.length) select(results.length - 1);
      else {
        list.replaceChildren(el("div", tx("出力はありません"), "note"));
        view.replaceChildren(el("div", empty, "note"));
      }
    },
    /** タブを開いた */
    opened: () => grid.opened(),
  };
}
