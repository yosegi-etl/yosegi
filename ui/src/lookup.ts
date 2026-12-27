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
  order: [string, boolean] | null;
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

function el<K extends keyof HTMLElementTagNameMap>(tag: K, props: Partial<HTMLElementTagNameMap[K]> = {}, ...children: (Node | string)[]): HTMLElementTagNameMap[K] {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
}

/** ウインドウを開き、選んだものを返す（やめたら null） */
export function askLookup(dataset: string, form: LookupForm): Promise<LookupChoice | null> {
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

  // sort=（LOOKUP で、同じキーの行が複数あるときに、どの1件を取るか）
  const orderColumn = el("select", {}, el("option", { value: "", textContent: tx("（指定しない）") }), ...form.columns.filter((c) => c.writable).map((c) => el("option", { value: c.name, textContent: c.name })));
  const orderDesc = el("select", {}, el("option", { value: "desc", textContent: tx("大きい・新しい順") }), el("option", { value: "asc", textContent: tx("小さい・古い順") }));
  const orderPart = el(
    "div",
    {},
    el("h3", {}, "sort=", el("span", { className: "hint", textContent: tx("同じキーの行が複数あるとき、この順の先頭の1件を取る") })),
    orderColumn,
    " ",
    orderDesc,
  );

  // in= と、見つからないときの処理（LOOKUP だけ）。文の埋め込みは、どんな入力にもベクトルを返すので出さない
  const flag = el("input", { type: "checkbox", checked: !form.always_found });
  const flagPart = el("label", { className: "flag" }, flag, tx(` 見つからないときの処理も入れる（in={0} と IF {1} = 0 THEN do; … END;）`, form.flag, form.flag));

  // rows=（仮想データセットの FOREACH では必須）
  const rows = el("input", { type: "text", value: "10", size: 8 });
  const rowsPart = el("div", {}, el("h3", {}, "rows=", el("span", { className: "hint", textContent: tx("受け取る行の数") })), rows);

  const problem = el("span", { className: "problem" });
  const ok = el("button", { type: "submit", textContent: tx("挿入") });
  const cancel = el("button", { type: "button", textContent: tx("やめる") });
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
    el("div", { className: "foot" }, problem, ok, cancel),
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
    orderPart.hidden = form.is_virtual || foreachRadio.checked;
    rowsPart.hidden = !form.is_virtual || !foreachRadio.checked;
    flagPart.hidden = foreachRadio.checked || form.always_found;
    problem.textContent = missing();
    ok.disabled = problem.textContent !== "";
  }
  body.addEventListener("input", update);
  update();

  return new Promise((resolve) => {
    let choice: LookupChoice | null = null;
    cancel.addEventListener("click", () => dialog.close());
    body.addEventListener("submit", (e) => {
      if (missing()) {
        e.preventDefault();
        return;
      }
      choice = {
        foreach: foreachRadio.checked,
        keys: keyRows.filter((r) => r.check.checked).map((r) => [r.column.name, r.value.value.trim()]),
        vars: varRows.filter((r) => r.check.checked).map((r) => [r.column.name, r.name.value.trim() || r.column.name]),
        order: !orderPart.hidden && orderColumn.value ? [orderColumn.value, orderDesc.value === "desc"] : null,
        rows: rowsPart.hidden ? null : rows.value.trim(),
        flag: !flagPart.hidden && flag.checked ? form.flag : null,
      };
    });
    // Esc・「やめる」・「挿入」のどれでも、閉じたら終わり
    dialog.addEventListener("close", () => {
      dialog.remove();
      resolve(choice);
    });
    document.body.append(dialog);
    dialog.showModal();
  });
}

/** STREAM の外側に落としたとき: 読む列を選ぶウインドウを開く。全部なら空の配列（keep= を書かない）、やめたら null */
export function askColumns(dataset: string, columns: StreamColumn[]): Promise<string[] | null> {
  // 書けない名前の列は、全部を読むときだけ入る
  const rows = columns.map((column) => ({ column, check: el("input", { type: "checkbox", checked: true, disabled: !column.writable }) }));
  const writable = rows.filter((r) => r.column.writable);
  const setAll = (textContent: string, checked: boolean) => {
    const b = el("button", { type: "button", textContent });
    b.addEventListener("click", () => {
      for (const r of writable) r.check.checked = checked;
      update();
    });
    return b;
  };
  const count = el("span", { className: "hint" });
  const problem = el("span", { className: "problem" });
  const ok = el("button", { type: "submit", textContent: tx("挿入") });
  const cancel = el("button", { type: "button", textContent: tx("やめる") });
  const body = el(
    "form",
    { method: "dialog" },
    el("h2", { textContent: tx(`{0} を読む`, dataset) }),
    el("h3", {}, "keep=", count, setAll(tx("全部選ぶ"), true), setAll(tx("全部外す"), false)),
    el(
      "div",
      { className: "list tall" },
      ...rows.map(({ column, check }) => {
        const text = column.writable ? column.ty : tx("空白・記号のある名前は、まだスクリプトに書けません");
        return el("div", { className: column.writable ? "row" : "row disabled" }, el("label", {}, check, " " + column.name, el("span", { className: "detail", textContent: text })));
      }),
    ),
    el("div", { className: "foot" }, problem, ok, cancel),
  );
  const dialog = el("dialog", { className: "lookup" }, body);

  const chosen = () => writable.filter((r) => r.check.checked).map((r) => r.column.name);
  const whole = () => chosen().length === writable.length;
  function update() {
    const n = whole() ? rows.length : chosen().length;
    count.textContent = whole() ? tx(`全部の列（{0} 列。keep= は書きません）`, n) : tx(`{0} / {1} 列`, n, rows.length);
    for (const r of rows) if (!r.column.writable) r.check.checked = whole();
    problem.textContent = n ? "" : tx("読む列を選んでください");
    ok.disabled = !n;
  }
  body.addEventListener("input", update);
  update();

  return new Promise((resolve) => {
    let keep: string[] | null = null;
    cancel.addEventListener("click", () => dialog.close());
    body.addEventListener("submit", () => (keep = whole() ? [] : chosen()));
    dialog.addEventListener("close", () => {
      dialog.remove();
      resolve(keep);
    });
    document.body.append(dialog);
    dialog.showModal();
    ok.focus(); // Enter だけで、全部の列のまま入れられる
  });
}

function row(column: Column, check: HTMLInputElement, note: string, ...extra: (Node | string)[]): HTMLElement {
  const text = column.writable ? [column.ty, note].filter(Boolean).join(tx("・")) : tx("空白・記号のある名前は、まだスクリプトに書けません");
  const label = el("label", {}, check, " " + column.name, el("span", { className: "detail", textContent: text }));
  return el("div", { className: column.writable ? "row" : "row disabled" }, label, ...extra);
}
