import { tx } from "./i18n";
// STREAM の内側にデータセットを落としたときのウインドウ。LOOKUP / FOREACH と、key=・keep= の列を選ぶ。
// 列と変数は Rust 側（etl_engine::insert::lookup_form）が調べ、選んだ結果も Rust 側（lookup_text）が文にする

/** Rust 側の drop_dataset が返す、ウインドウに出すもの（ui/src-tauri/src/lib.rs の DropReply::Inside） */
export interface LookupForm {
  is_virtual: boolean;
  /** どんな入力にも1行を返すデータセット（文の埋め込み）。見つからないときの処理は出さない */
  always_found: boolean;
  columns: {
    name: string;
    ty: string;
    /** 仮想データセットの引数 */
    arg: boolean;
    required: boolean;
    /** key= の相手として最初から選んでおく変数 */
    variable: string | null;
    /** 同じ名前の変数がもうある */
    exists: boolean;
    /** スクリプトに書ける名前か */
    writable: boolean;
  }[];
  /** 使える変数の名前と型 */
  variables: [string, string][];
  /** in= に使う、まだ使っていない名前 */
  flag: string;
}

/** 選んだもの（ui/src-tauri/src/lib.rs の LookupChoice） */
export interface LookupChoice {
  foreach: boolean;
  keys: [string, string][];
  vars: [string, string][];
  /** sortkey= の列（FOREACH で、行を回す順番） */
  order: string | null;
  rows: string | null;
  /** in= の変数（見つからないときの処理も入れる） */
  flag: string | null;
}

/** STREAM で読む列（ui/src-tauri/src/lib.rs の StreamColumn） */
export interface StreamColumn {
  name: string;
  ty: string;
  writable: boolean;
}

type Column = LookupForm["columns"][number];

/** ウインドウの下に出すもの: データの見本（先頭の何行か。condition があれば、それに合う行の先頭）と、今の選び方で挿入するコード（まだ決まらなければ null） */
export interface Preview<Choice> {
  rows: (condition?: string) => Promise<{ columns: string[]; numeric: boolean[]; rows: (string | null)[][] }>;
  code: (choice: Choice) => Promise<string | null>;
}

/** スニペット（${1:名前}・$0 の印が入っている）を、挿入されるコードの見た目にする */
function shownCode(snippet: string): string {
  return snippet
    .replace(/\$\{\d+:([^}]*)\}/g, "$1")
    .replace(/\$\{\d+\}|\$\d+/g, "")
    .replace(/\\([$}\\])/g, "$1")
    .replace(/^\n+|\s+$/g, ""); // 前後の空の行は出さない
}

/** ウインドウの下の 2 つの欄（データの見本・挿入するコード）。refresh を呼ぶと、今の選び方でコードを出し直す。
 * reload は、見本を読み直す（condition があれば、それに合う行）。条件に誤りがあれば、その説明を返す（見本は前のまま） */
export function previewPart<Choice>(preview: Preview<Choice>, current: () => Choice | null) {
  const data = el("div", { className: "preview-data" }, el("div", { className: "hint", textContent: tx("読んでいます…") }));
  const code = el("pre", { className: "preview-code" });
  let reading = 0;
  const reload = async (condition?: string): Promise<string> => {
    const mine = ++reading;
    try {
      const t = await preview.rows(condition);
      if (mine !== reading) return "";
      const table = el("table", {}, el("tr", {}, ...t.columns.map((name) => el("th", { textContent: name }))));
      for (const r of t.rows) table.append(el("tr", {}, ...r.map((v, i) => el("td", { textContent: v ?? "(NULL)", className: v === null ? "null" : t.numeric[i] ? "num" : "" }))));
      data.replaceChildren(table);
      if (!t.rows.length) data.append(el("div", { className: "hint", textContent: condition ? tx("（条件に合う行がありません）") : tx("（0 行です）") }));
      return "";
    } catch (e) {
      if (condition) return String(e);
      if (mine === reading) data.replaceChildren(el("div", { className: "hint", textContent: tx("（ここでは、中身を出せないデータセットです）") }));
      return "";
    }
  };
  reload();
  let seq = 0;
  let timer: number | undefined;
  const refresh = () => {
    clearTimeout(timer);
    timer = setTimeout(async () => {
      const mine = ++seq;
      const choice = current();
      const text = choice === null ? null : await preview.code(choice).catch(() => null);
      if (mine !== seq) return;
      code.textContent = text === null ? tx("（選ぶと、ここに出ます）") : shownCode(text);
      code.classList.toggle("empty", text === null);
    }, 120);
  };
  const dataNodes = [el("h3", {}, tx("データの見本"), el("span", { className: "hint", textContent: tx("5 行まで") })), data];
  const codeNodes = [el("h3", {}, tx("挿入するコード")), code];
  return { dataNodes, codeNodes, refresh, reload };
}

export function el<K extends keyof HTMLElementTagNameMap>(tag: K, props: Partial<HTMLElementTagNameMap[K]> = {}, ...children: (Node | string)[]): HTMLElementTagNameMap[K] {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
}

/** ウインドウを開き、選んだものを返す（やめたら null） */
export function askLookup(dataset: string, form: LookupForm, preview: Preview<LookupChoice>): Promise<LookupChoice | null> {
  const lookupRadio = el("input", { type: "radio", name: "lookup-kind", checked: true });
  const foreachRadio = el("input", { type: "radio", name: "lookup-kind" });

  // key=: 列と、値を渡す変数。仮想データセットでは引数だけを出す
  const variables = el("datalist", { id: "lookup-variables" }, ...form.variables.map(([name, ty]) => el("option", { value: name, label: ty })));
  const keyRows = form.columns
    .filter((c) => !form.is_virtual || c.arg)
    .map((column) => {
      const check = el("input", { type: "checkbox", checked: column.writable && (column.required || column.variable !== null), disabled: !column.writable || column.required });
      const value = el("input", { type: "text", value: column.variable ?? "", placeholder: form.is_virtual ? tx("変数か定数") : tx("変数") });
      value.setAttribute("list", "lookup-variables");
      value.disabled = !column.writable;
      // 変数を書いたら、列も選んだことにする
      value.addEventListener("input", () => {
        if (!column.required) check.checked = value.value.trim() !== "";
      });
      return { column, check, value, row: row(column, check, "", "←", value) };
    });

  // keep=: 受け取る列
  const varRows = form.columns
    .filter((c) => !c.arg)
    .map((column) => {
      const check = el("input", { type: "checkbox", disabled: !column.writable });
      const name = el("input", { type: "text", placeholder: tx("別の名前で受け取る") });
      const extra = column.exists && column.writable ? ["→", name] : [];
      return { column, check, name, row: row(column, check, column.exists ? tx("同じ名前の変数があります") : "", ...extra) };
    });
  const all = el("button", { type: "button", textContent: tx("全部選ぶ") });
  all.addEventListener("click", () => {
    // 同じ名前の変数があるもの（上書きになる）は選ばない
    for (const r of varRows) if (!r.check.disabled && !r.column.exists) r.check.checked = true;
    update();
  });

  // sortkey=（FOREACH で、行を回す順番。いつも小さい順）
  const orderColumn = el("select", {}, el("option", { value: "", textContent: tx("（指定しない）") }), ...form.columns.filter((c) => c.writable).map((c) => el("option", { value: c.name, textContent: c.name })));
  const orderPart = el("div", {}, el("h3", {}, "sortkey=", el("span", { className: "hint", textContent: tx("行を回す順番（小さい順・古い順）。順にたどるときに選ぶ") })), orderColumn);

  // in= と、見つからないときの処理（LOOKUP だけ）。文の埋め込みは、どんな入力にもベクトルを返すので出さない
  const flag = el("input", { type: "checkbox", checked: !form.always_found });
  const flagPart = el("label", { className: "flag" }, flag, tx(` 見つからないときの処理も入れる（in={0} と IF {1} = 0 THEN do; … END;）`, form.flag, form.flag));

  // rows=（仮想データセットの FOREACH では必須）
  const rows = el("input", { type: "text", value: "10", size: 8 });
  const rowsPart = el("div", {}, el("h3", {}, "rows=", el("span", { className: "hint", textContent: tx("受け取る行の数") })), rows);

  const problem = el("span", { className: "problem" });
  const ok = el("button", { type: "submit", textContent: tx("挿入") });
  const cancel = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  /** 今の選び方（足りないものがあれば null） */
  const chosen = (): LookupChoice | null =>
    missing()
      ? null
      : {
          foreach: foreachRadio.checked,
          keys: keyRows.filter((r) => r.check.checked).map((r) => [r.column.name, r.value.value.trim()]),
          vars: varRows.filter((r) => r.check.checked).map((r) => [r.column.name, r.name.value.trim() || r.column.name]),
          order: orderPart.hidden ? null : orderColumn.value || null,
          rows: rowsPart.hidden ? null : rows.value.trim(),
          flag: !flagPart.hidden && flag.checked ? form.flag : null,
        };
  const shown = previewPart(preview, chosen);
  const body = el(
    "form",
    { method: "dialog" },
    el("h2", { textContent: tx(`{0} を引く`, dataset) }),
    el(
      "div",
      { className: "kinds" },
      el("label", {}, lookupRadio, tx(" LOOKUP（1件）")),
      el("label", {}, foreachRadio, form.is_virtual ? tx(" FOREACH（何行か）") : tx(" FOREACH（該当する行すべて）")),
    ),
    ...(keyRows.length ? [el("h3", {}, "key=", el("span", { className: "hint", textContent: form.is_virtual ? tx("引数に渡す変数か定数") : tx("列の値が、この変数と同じ行を探す") })), el("div", { className: "list" }, ...keyRows.map((r) => r.row))] : []),
    el("h3", {}, "keep=", el("span", { className: "hint", textContent: tx("受け取る列") }), all),
    el("div", { className: "list" }, ...varRows.map((r) => r.row)),
    orderPart,
    rowsPart,
    flagPart,
    variables,
    ...shown.dataNodes,
    ...shown.codeNodes,
    el("div", { className: "foot" }, problem, ok),
    cancel,
  );
  const dialog = el("dialog", { className: "lookup" }, body);

  /** 足りないもの（無ければ空） */
  function missing(): string {
    const keys = keyRows.filter((r) => r.check.checked);
    if (!form.columns.length) return tx("列を読めないデータセットです");
    if (!form.is_virtual && !keys.length) return tx("key= の列を選んでください");
    const empty = keys.find((r) => !r.value.value.trim());
    if (empty) return tx(`key= の「{0}」に渡す変数を選んでください`, empty.column.name);
    if (!varRows.some((r) => r.check.checked)) return tx("keep= の列を選んでください");
    if (form.is_virtual && foreachRadio.checked && !rows.value.trim()) return tx("rows= を書いてください");
    return "";
  }

  function update() {
    orderPart.hidden = form.is_virtual || !foreachRadio.checked;
    rowsPart.hidden = !form.is_virtual || !foreachRadio.checked;
    flagPart.hidden = foreachRadio.checked || form.always_found;
    problem.textContent = missing();
    ok.disabled = problem.textContent !== "";
    shown.refresh();
  }
  body.addEventListener("input", update);
  update();

  return new Promise((resolve) => {
    let choice: LookupChoice | null = null;
    cancel.addEventListener("click", () => dialog.close());
    body.addEventListener("submit", (e) => {
      choice = chosen();
      if (!choice) e.preventDefault();
    });
    // Esc・右上の ×・「挿入」のどれでも、閉じたら終わり
    dialog.addEventListener("close", () => {
      dialog.remove();
      resolve(choice);
    });
    document.body.append(dialog);
    dialog.showModal();
  });
}

/** STREAM の外側に落としたとき: データの見本を見て、読む行の範囲（where= の条件）を書けるウインドウを開く。
 * 返すのは条件（書かなければ空の文字列）、やめたら null。読む列は選ばない（使う列だけを、STREAM が自動で読む） */
export function askStream(dataset: string, preview: Preview<string>): Promise<string | null> {
  const where = el("input", { type: "text", className: "where", placeholder: tx("例: 数量 >= 2（書かなければ、全部の行を読みます）"), spellcheck: false });
  const problem = el("span", { className: "problem" });
  const ok = el("button", { type: "submit", textContent: tx("挿入") });
  const cancel = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  let bad = ""; // 条件の誤り（あれば、挿入できない）
  const shown = previewPart(preview, () => (bad ? null : where.value.trim()));
  const body = el(
    "form",
    { method: "dialog" },
    el("h2", { textContent: tx(`{0} を 1 行ずつ読み込む`, dataset) }),
    ...shown.dataNodes,
    el("h3", {}, tx("読み込むデータの範囲を指定"), el("span", { className: "hint", textContent: tx("where= に書く条件。データの見本も、この条件で絞ります") })),
    where,
    ...shown.codeNodes,
    el("div", { className: "foot" }, problem, ok),
    cancel,
  );
  const dialog = el("dialog", { className: "lookup" }, body);

  // 書いている間は待ち、手が止まったら、条件で見本を読み直す（誤りがあれば、ここで分かる）
  let seq = 0;
  let timer: number | undefined;
  const check = async () => {
    clearTimeout(timer);
    const mine = ++seq;
    const error = await shown.reload(where.value.trim() || undefined);
    if (mine !== seq) return;
    bad = error;
    problem.textContent = bad;
    ok.disabled = bad !== "";
    shown.refresh();
  };
  where.addEventListener("input", () => {
    clearTimeout(timer);
    timer = setTimeout(check, 300);
  });
  shown.refresh();

  return new Promise((resolve) => {
    let condition: string | null = null;
    cancel.addEventListener("click", () => dialog.close());
    body.addEventListener("submit", (e) => {
      if (bad) e.preventDefault();
      else condition = where.value.trim();
    });
    dialog.addEventListener("close", () => {
      clearTimeout(timer);
      dialog.remove();
      resolve(condition);
    });
    document.body.append(dialog);
    dialog.showModal();
    ok.focus(); // Enter だけで、全部の行のまま入れられる
  });
}

function row(column: Column, check: HTMLInputElement, note: string, ...extra: (Node | string)[]): HTMLElement {
  const text = column.writable ? [column.ty, note].filter(Boolean).join(tx("・")) : tx("空白・記号のある名前は、まだスクリプトに書けません");
  const label = el("label", {}, check, " " + column.name, el("span", { className: "detail", textContent: text }));
  return el("div", { className: column.writable ? "row" : "row disabled" }, label, ...extra);
}
