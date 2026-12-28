// デバッガの画面側: 止める点（行番号の左の赤い丸）、止まっている行の印、変数（PDV）の表（値はその場で書き換えられる）。
// 実行を止める仕掛けはエンジン（src/debug.rs）にある
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { TabulatorFull as Tabulator, type CellComponent } from "tabulator-tables";
import { monaco } from "./editor";
import type { TableInfo } from "./tables";
import { vectorCell } from "./grid";

/** 止まったときの様子（ui/src-tauri/src/lib.rs の PauseMessage） */
export interface Pause {
  line: number;
  /** 1行分の文をすべて実行し終えたところ（RUN; の行） */
  at_end: boolean;
  dataset: string;
  row: number;
  vars: Var[];
  tables: TableInfo[];
  /** 止める点の条件が使えなくて止まったときの理由 */
  note: string | null;
  /** バインド変数の、このステップを始めるときの値 */
  /** version は、今の値になった版（1 = 宣言の初期値のまま）。line は、その版を作ったステップの STREAM の行 */
  binds: { name: string; kind: string; values: string[]; version: number; line: number | null }[];
}

/** 変数（ui/src-tauri/src/lib.rs の VarMessage）。長い値は途中で切って「…」が付いている */
export interface Var {
  name: string;
  kind: string;
  value: string | null;
  numeric: boolean;
}

/** 変数の表の1行。changed は前に止まったときから変わった、edited は手で書き換えた */
type VarRow = Var & { changed: boolean; edited: boolean };

/** 画面に渡す値の文字数の上限（src/debug.rs の MAX_CHARS）。これより長い値は切られているので、書き換えさせない */
const MAX_CHARS = 500;

/** 止める点（ui/src-tauri/src/lib.rs の BreakpointMessage） */
export interface Breakpoint {
  line: number;
  /** 条件（IF の条件と同じ書き方）。あれば、真のときだけ止まる */
  condition: string | null;
}

/** 止める点。文を書き足して行がずれても、付けた行についていく */
export function createBreakpoints(editor: monaco.editor.IStandaloneCodeEditor) {
  const model = editor.getModel()!;
  const conditions = new Map<string, string | null>(); // 印の id → 条件
  /** 今の止める点（行の順。行を消して2つが同じ行に来たら1つにする） */
  const list = (): Breakpoint[] => {
    const at = new Map<number, Breakpoint>();
    for (const [id, condition] of conditions) {
      const line = model.getDecorationRange(id)?.startLineNumber;
      if (line !== undefined && !at.has(line)) at.set(line, { line, condition });
    }
    return [...at.values()].sort((a, b) => a.line - b.line);
  };
  const set = (next: Breakpoint[]) => {
    next = next.filter((b) => b.line <= model.getLineCount());
    const ids = model.deltaDecorations(
      [...conditions.keys()],
      next.map((b) => ({
        range: new monaco.Range(b.line, 1, b.line, 1),
        options: {
          glyphMarginClassName: b.condition ? "breakpoint conditional" : "breakpoint",
          glyphMarginHoverMessage: [{ value: b.condition ? tx("止める点。条件:\n```etl\n") + b.condition + "\n```" : tx("止める点") }, { value: tx("クリック（F9）で外す、右クリック（Shift+F9）で条件を付ける") }],
          stickiness: monaco.editor.TrackedRangeStickiness.NeverGrowsWhenTypingAtEdges,
        },
      })),
    );
    conditions.clear();
    ids.forEach((id, i) => conditions.set(id, next[i].condition));
  };
  const save = () => localStorage.setItem("breakpoints", JSON.stringify(list()));
  const change = (next: Breakpoint[]) => {
    set(next);
    save();
    invoke("set_breakpoints", { breakpoints: list() }); // 実行の途中でも効く
  };
  const toggle = (line: number) => {
    const now = list();
    const rest = now.filter((b) => b.line !== line);
    change(rest.length < now.length ? rest : [...now, { line, condition: null }]);
  };

  // ---- 条件を書く小さなウインドウ ----
  const dialog = document.createElement("dialog");
  dialog.className = "lookup condition";
  const title = document.createElement("h2");
  const input = document.createElement("input");
  input.placeholder = tx("例: 顧客ID = 'C001' and 金額 > 1000");
  input.spellcheck = false;
  const hint = document.createElement("div");
  hint.className = "note";
  hint.textContent = tx("IF の条件と同じ書き方です。この行を実行する直前の値で確かめ、真のときだけ止まります。空にすると、いつも止まります。");
  const foot = document.createElement("div");
  foot.className = "foot";
  const problem = document.createElement("span");
  problem.className = "problem";
  const ok = document.createElement("button");
  ok.textContent = tx("決定 (Enter)");
  const cancel = document.createElement("button");
  cancel.className = "close"; // 右上の ×（ほかのウインドウと同じ）
  cancel.textContent = "×";
  cancel.title = tx("閉じる");
  foot.append(problem, ok);
  dialog.append(title, input, hint, foot, cancel);
  document.body.append(dialog);
  let editing = 0; // 条件を書いている行

  function editCondition(line: number) {
    editing = line;
    title.textContent = tx(`{0}行目で止まる条件`, line);
    input.value = list().find((b) => b.line === line)?.condition ?? "";
    problem.textContent = "";
    dialog.showModal();
    input.select();
  }
  async function decide() {
    const condition = input.value.trim() || null;
    const error = condition && (await invoke<string | null>("check_condition", { condition }));
    if (error) {
      problem.textContent = error;
      return;
    }
    change([...list().filter((b) => b.line !== editing), { line: editing, condition }]);
    dialog.close();
  }
  ok.addEventListener("click", decide);
  cancel.addEventListener("click", () => dialog.close());
  input.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.isComposing) decide(); // 日本語の変換を決める Enter では閉じない
  });
  dialog.addEventListener("close", () => editor.focus());

  // 前回の止める点（条件の無いころは、行番号だけを保存していた）
  const saved: (Breakpoint | number)[] = JSON.parse(localStorage.getItem("breakpoints") ?? "[]");
  set(saved.map((b) => (typeof b === "number" ? { line: b, condition: null } : b)));
  model.onDidChangeContent(save);
  const onGlyph = (e: monaco.editor.IEditorMouseEvent) => (e.target.type === monaco.editor.MouseTargetType.GUTTER_GLYPH_MARGIN ? e.target.position.lineNumber : null);
  editor.onMouseDown((e) => {
    const line = onGlyph(e);
    if (line && e.event.leftButton) toggle(line);
  });
  editor.onContextMenu((e) => {
    const line = onGlyph(e);
    if (line) editCondition(line);
  });
  editor.addCommand(monaco.KeyCode.F9, () => toggle(editor.getPosition()!.lineNumber));
  editor.addCommand(monaco.KeyMod.Shift | monaco.KeyCode.F9, () => editCondition(editor.getPosition()!.lineNumber));
  return { list };
}

/** 止まっている行の印と、変数の表 */
export function createPauseView(editor: monaco.editor.IStandaloneCodeEditor, pane: HTMLElement) {
  const mark = editor.createDecorationsCollection();
  let before: Pause | null = null; // 1つ前に止まったとき（変わった値に色を付けるため）
  let now: { pause: Pause; old: Map<string, string | null>; compare: boolean } | null = null; // 今止まっている所と、1つ前の値（compare は、1つ前があるか）

  // 止まっている間、コードの変数にマウスを置くと値を出す（文法の説明のホバーと並べて出る）
  monaco.languages.registerHoverProvider("etl", {
    async provideHover(model, position) {
      const at = now;
      const word = model.getWordAtPosition(position);
      if (!at || !word) return null;
      const text = model.getLineContent(position.lineNumber);
      // データセット名（ライブラリ.名前）の一部は変数ではない
      if (text[word.startColumn - 2] === "." || text[word.endColumn - 1] === ".") return null;
      // 注釈・文字列の中は対象外
      const tokens = monaco.editor.tokenize(model.getValue(), "etl")[position.lineNumber - 1] ?? [];
      const token = tokens.filter((t) => t.offset < word.startColumn).pop();
      if (token && /comment|string/.test(token.type)) return null;
      const v = at.pause.vars.find((v) => v.name.toLowerCase() === word.word.toLowerCase());
      if (!v) return null;
      // 同じ名前でも、ほかのステップの変数は別のもの
      const starts = await invoke<number[]>("list_steps", { source: model.getValue() });
      const stepOf = (line: number) => starts.filter((s) => s <= line).length;
      if (stepOf(position.lineNumber) !== stepOf(at.pause.line) || now !== at) return null;
      // 後ろの空白が見えるように、文字列は引用符で囲む
      const show = (value: string | null) => (value === null ? "NULL" : v.kind === "文字列" ? `'${value}'` : value);
      const old = at.old.get(v.name);
      const lines = [`${v.name} = ${show(v.value)}`];
      if (old !== undefined && old !== v.value) lines.push(tx(`（前に止まったとき: {0}）`, show(old)));
      return {
        range: new monaco.Range(position.lineNumber, word.startColumn, position.lineNumber, word.endColumn),
        contents: [{ value: "`````text\n" + lines.join("\n") + "\n`````" }, { value: tx(`{0}。{1}の値`, v.kind, at.pause.at_end ? tx("この行の処理の終わり") : tx(`{0}行目を実行する直前`, at.pause.line)) }],
      };
    },
  });

  function text(tag: "div" | "th" | "td", value: string, cls = "") {
    const e = document.createElement(tag);
    e.textContent = value;
    e.className = cls;
    return e;
  }

  // 変数の表（Tabulator）。止まるたびに中身だけを入れ替える（作り直さないので、列の幅や絞り込みが残る）
  // 上に絞り込みの欄、下に「どこで止まっているか」のステータスバー
  const view = document.createElement("div");
  view.className = "vars-view";
  const filter = document.createElement("input");
  filter.placeholder = tx("名前の一部");
  filter.spellcheck = false;
  const filterLabel = document.createElement("label");
  filterLabel.className = "vars-filter";
  filterLabel.append(tx("変数の絞り込み "), filter);
  const head = text("div", "", "status");
  const problem = text("div", "", "error");
  const host = document.createElement("div");
  host.className = "vars-grid";
  view.append(filterLabel, problem, host, head);
  const applyFilter = () => {
    const word = filter.value.trim();
    if (word) grid?.setFilter("name", "like", word);
    else grid?.clearFilter(true);
  };
  filter.addEventListener("input", applyFilter);
  /** 行の色: 前に止まったときから変わった（黄）、手で書き換えた（水色）。どの列のセルにも同じ印を付ける */
  const paint = (cell: CellComponent) => {
    const d = cell.getRow().getData() as VarRow;
    cell.getElement().classList.toggle("changed", d.changed && !d.edited);
    cell.getElement().classList.toggle("edited", d.edited);
  };
  const plain = (cell: CellComponent) => {
    paint(cell);
    return document.createTextNode(String(cell.getValue() ?? ""));
  };
  let grid: Tabulator | null = null;
  let edited = new Set<string>(); // 今止まっている所で、手で書き換えた変数

  const rows = (vars: Var[], old: Map<string, string | null>, compare: boolean): VarRow[] =>
    vars.map((v) => ({ ...v, changed: compare && old.get(v.name) !== v.value, edited: edited.has(v.name) }));
  const cut = (v: Var) => v.value !== null && !isVector(v) && [...v.value].length > MAX_CHARS;
  /** ベクトルの変数か（値は色の帯で出す。書き換えはできない） */
  const isVector = (v: Var) => v.kind.startsWith("ベクトル");

  /** 値のセルに打った文字を、エンジンに渡して書き換える。できなければ理由を出して、元の値に戻す */
  async function write(cell: CellComponent, typed: string) {
    const at = now;
    const v = cell.getRow().getData() as VarRow;
    problem.textContent = "";
    try {
      const vars = await invoke<Var[] | null>("set_variable", { name: v.name, value: typed });
      if (now !== at || !at) return;
      if (!vars) {
        problem.textContent = tx("止まっている間だけ、値を書き換えられます");
        return;
      }
      edited.add(v.name);
      at.pause.vars = vars;
      await grid?.setData(rows(vars, at.old, at.compare));
    } catch (e) {
      problem.textContent = String(e);
    }
  }

  function makeGrid() {
    // Tabulator は渡した要素そのものを表にする（class="tabulator" が付く）。見た目の指定は「.vars-grid の中の .tabulator」なので、中に1つ作って渡す
    const table = document.createElement("div");
    host.replaceChildren(table);
    grid = new Tabulator(table, {
      data: [],
      index: "name",
      layout: "fitDataStretch",
      nestedFieldSeparator: false,
      headerSort: false,
      columnDefaults: { resizable: "header" },
      placeholder: tx("変数がありません"),
      columns: [
        { title: tx("変数"), field: "name", formatter: plain },
        { title: tx("型"), field: "kind", cssClass: "kind", formatter: plain },
        {
          title: tx("値"),
          field: "value",
          formatter: (cell: CellComponent) => {
            const d = cell.getRow().getData() as VarRow;
            paint(cell);
            if (d.value !== null && isVector(d)) {
              cell.getElement().style.textAlign = "left";
              return vectorCell(d.value);
            }
            const e = document.createElement("span");
            e.textContent = d.value ?? "(NULL)";
            e.className = d.value === null ? "null" : d.numeric ? "num" : "text";
            cell.getElement().style.textAlign = d.numeric && d.value !== null ? "right" : "left";
            return e;
          },
          // 止まっている間だけ。途中で切られている長い値は、書き換えると後ろが消えるので、させない
          editable: (cell: CellComponent) => now !== null && !cut(cell.getRow().getData() as VarRow) && !isVector(cell.getRow().getData() as VarRow),
          tooltip: (_e: unknown, cell: CellComponent) =>
            isVector(cell.getRow().getData() as VarRow) ? tx("ベクトルは、ここでは書き換えられません（色の帯は、マイナスが青、プラスが赤です）") :
            cut(cell.getRow().getData() as VarRow) ? tx("長い値は途中までを出しているので、ここでは書き換えられません") : tx("ダブルクリックで書き換えます（Enter で確定、Esc でやめる。NULL にするには null。null という文字列は 'null'）"),
          editor: (cell: CellComponent, onRendered: (f: () => void) => void, _success: (v: unknown) => void, cancel: () => void) => {
            const d = cell.getRow().getData() as VarRow;
            const input = document.createElement("input");
            // 文字列の null という4文字は、そのまま確定すると NULL になってしまうので、引用符を付けて出す
            const shown = d.value === null ? "null" : d.kind === "文字列" && /^\s*null\s*$/i.test(d.value) ? `'${d.value}'` : d.value;
            input.value = shown;
            input.spellcheck = false;
            input.className = "var-editor";
            let done = false;
            const finish = (save: boolean) => {
              if (done) return;
              done = true;
              cancel(); // 表の値は、エンジンの答えで入れ替える
              if (save && input.value !== shown) write(cell, input.value);
            };
            input.addEventListener("keydown", (e) => {
              if (e.key === "Enter") finish(true);
              if (e.key === "Escape") finish(false);
              e.stopPropagation();
            });
            input.addEventListener("blur", () => finish(false));
            onRendered(() => {
              input.focus();
              input.select();
            });
            return input;
          },
        },
      ],
      editTriggerEvent: "dblclick",
    } as unknown as ConstructorParameters<typeof Tabulator>[1]); // 型の定義が、自作の編集欄の引数に合わない
  }

  return {
    /** デバッグを始める */
    start() {
      before = null;
      grid?.destroy();
      grid = null;
      pane.replaceChildren(text("div", tx("止まるのを待っています"), "note"));
    },
    show(p: Pause) {
      mark.set([{ range: new monaco.Range(p.line, 1, p.line, 1), options: { isWholeLine: true, className: "paused-line", glyphMarginClassName: "paused-glyph" } }]);
      editor.revealLineInCenterIfOutsideViewport(p.line);
      const where = p.at_end ? tx("この行の処理の終わり") : tx(`{0}行目を実行する直前`, p.line);
      const old = new Map(before?.vars.map((v) => [v.name, v.value]));
      now = { pause: p, old, compare: before !== null };
      edited = new Set();
      head.textContent = head.title = tx(`{0} の {1} 行目 — {2}`, p.dataset, p.row.toLocaleString(), where);
      problem.textContent = p.note ?? "";
      const data = rows(p.vars, old, before !== null);
      if (!grid || !pane.contains(view)) {
        grid?.destroy();
        pane.replaceChildren(view);
        makeGrid();
        grid!.on("tableBuilt", () => {
          grid!.setData(data);
          applyFilter();
        });
      } else {
        grid.setData(data);
      }
      // 次に止まったときに比べるのは、書き換える前の値（自分で書き換えた値は「変わった」に数えない方が紛らわしいので、書き換えた後の値と比べる）
      before = p;
    },
    /** 変数のタブを開いた（隠れている間に変わった表を、描き直す） */
    opened() {
      grid?.redraw(true);
    },
    /** 動き出した（行の印だけ消し、変数の表は次に止まるまで残す） */
    resume() {
      now = null;
      mark.clear();
    },
    /** デバッグが終わった */
    end() {
      now = null;
      mark.clear();
      grid?.destroy();
      grid = null;
      pane.replaceChildren();
    },
  };
}
