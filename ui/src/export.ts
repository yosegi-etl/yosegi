// データセットを右クリック →「エクスポート…」のウインドウ。
// 出力先は、CSV のファイルに直接（OUTPUT CSV 'ファイル'）か、ライブラリ。ライブラリは、今あるもの（CSV_W・LIB_W・ODBC_W）から選ぶか、その場で追加すると、書き出しのステップ（と、追加したライブラリの文）を作る。
// 作ったコードは、呼んだ側がエディタに差し込む（書き出しはスクリプトに残り、実行すると書き出される）
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { el, previewPart, type Preview } from "./lookup";

/** 選んだ出力先。statement は、新しく足すライブラリの文（今あるライブラリに書くなら null）。target は「ライブラリ.名前」か「CSV 'ファイル' オプション」 */
export interface ExportChoice {
  statement: string | null;
  target: string;
  /** ステップの変数を選んだとき: drop が false なら書き出す変数、true なら除く変数（空なら全部） */
  names: string[];
  drop: boolean;
}

/** ステップの変数など（ui/src-tauri/src/lib.rs の StepExport） */
export interface StepExport {
  variables: { name: string; ty: string; writable: boolean }[];
  complete: boolean;
  grouped: boolean;
  taken: string[];
  name: string;
}

/** 何を書き出すか: データセットの全部の行（rows は見本）か、ステップの 1 行ずつ */
export type ExportSource = { dataset: string; rows: Preview<ExportChoice>["rows"] } | { step: StepExport };

/** 書けるライブラリ（list_libraries が返すもののうち、使うもの） */
interface Library {
  name: string;
  written: string;
  access: string;
  /** 使えない理由など（フォルダが見つからない・S3） */
  note: string | null;
}

type Kind = "csv" | "parquet" | "odbc";
/** 種類ごとの、書けるライブラリの印（access）と、追加するときの文の名前 */
const KINDS: Record<Kind, { access: string; word: string; label: string }> = {
  csv: { access: "csv-write", word: "CSV_W", label: "CSV" },
  parquet: { access: "write", word: "LIB_W", label: "Parquet" },
  odbc: { access: "odbc-write", word: "ODBC_W", label: "DB" },
};
const kindOf = (access: string) => (Object.keys(KINDS) as Kind[]).find((k) => KINDS[k].access === access);

/** 出力先に選べない理由（選べるなら空） */
function blocked(lib: Library): string {
  if (lib.access.startsWith("hive")) return tx("HIVE は、まだ選べません");
  if (lib.access.endsWith("append")) return tx("行を足すことだけできます");
  if (!kindOf(lib.access)) return tx("読み取り専用");
  // S3 のライブラリの note は「中身は出しません」なので、書くのには差し支えない
  return lib.note && !lib.written.toLowerCase().startsWith("s3://") ? lib.note : "";
}

/** 文に書く文字列（' で囲む。中に ' があれば " で囲む） */
const quoted = (text: string) => (text.includes("'") ? `"${text}"` : `'${text}'`);

function field(label: string, input: HTMLElement, hint = ""): HTMLElement {
  const row = el("div", { className: "field" }, el("span", { className: "name", textContent: label }), input);
  if (hint) row.append(el("span", { className: "hint", textContent: hint }));
  return row;
}

/** 書き出す変数を選ぶ欄。picked は、今の選び方（1 つも選んでいなければ null） */
function variablesPart(step: StepExport) {
  const checks = step.variables.map((v) => el("input", { type: "checkbox", checked: true, disabled: !v.writable }));
  const all = el("input", { type: "checkbox", checked: true });
  const count = el("span", { className: "hint" });
  const show = () => {
    const on = checks.filter((c) => c.checked).length;
    all.checked = on === checks.length;
    all.indeterminate = on > 0 && on < checks.length;
    count.textContent = tx(`{0} 個中 {1} 個`, String(checks.length), String(on));
  };
  all.addEventListener("change", () => {
    checks.forEach((c) => (c.checked = c.disabled || all.checked));
    show();
  });
  checks.forEach((c) => c.addEventListener("change", show));
  show();
  const list = el("div", { className: "columns" }, ...step.variables.map((v, i) => el("div", { className: "row" }, el("label", {}, checks[i], " " + v.name, el("span", { className: "detail", textContent: v.ty })))));
  const nodes: Node[] = [el("h3", {}, tx("書き出す変数"), el("label", {}, all, tx(" 全部")), count), list];
  if (!step.complete) nodes.push(el("div", { className: "hint", textContent: tx("ほかにも変数があるかもしれません（読むデータセットの列が、まだ分かりません。前のステップを実行すると出ます）") }));
  if (step.grouped) nodes.push(el("div", { className: "hint note", textContent: tx("書き出すのは、GROUPBY で集計する前の 1 行ずつです。集計の結果は、できたデータセットの右クリックから書き出せます") }));
  const picked = (): { names: string[]; drop: boolean } | null => {
    const names = (on: boolean) => step.variables.filter((_, i) => checks[i].checked === on).map((v) => v.name);
    const off = names(false);
    if (!off.length) return { names: [], drop: false };
    // 一覧に出せない変数や、keep= に書けない名前があるときは、外した変数を drop= で書く（keep= だと、その変数が黙って消える）
    if (!step.complete || step.variables.some((v) => !v.writable)) return { names: off, drop: true };
    return names(true).length ? { names: names(true), drop: false } : null;
  };
  return { nodes, picked };
}

/** エクスポートのウインドウ。「挿入」を押したら、選んだ出力先を返す（やめたら null）。
 * context.folder はスクリプトのフォルダ、root は相対パスの基準（ROOT）。code は、選んだ出力先で挿入するコード（誤りがあれば、その説明を投げる） */
export async function askExport(from: ExportSource, context: { source: string; folder: string; root: string }, code: (choice: ExportChoice) => Promise<string>): Promise<ExportChoice | null> {
  const step = "step" in from ? from.step : null;
  const taken = "step" in from ? from.step.taken : [from.dataset];
  const variables = step && variablesPart(step);
  // work・bind・sys は、出力先にしない
  const libraries = (await invoke<Library[]>("list_libraries", { source: context.source, folder: context.folder }).catch((): Library[] => [])).filter((l) => !["work", "bind", "sys"].includes(l.name.toLowerCase()));
  const used = ["work", "bind", "sys", "youtube", ...libraries.map((l) => l.name.toLowerCase())];
  const sources = await invoke<[string, string][]>("odbc_sources").catch((): [string, string][] => []);
  const member = "step" in from ? from.step.name : from.dataset.slice(from.dataset.indexOf(".") + 1);
  const usable = libraries.filter((l) => !blocked(l));

  // 出力先: CSV のファイルに直接 ／ 今あるライブラリから選ぶ ／ ライブラリを追加する
  const useFile = el("input", { type: "radio", name: "to", checked: true });
  const useOld = el("input", { type: "radio", name: "to", disabled: !usable.length });
  const useNew = el("input", { type: "radio", name: "to" });
  const file = el("input", { type: "text", value: `${member}.csv`, placeholder: tx("例: データ/出力/売上.csv") });
  const pickFile = el("button", { type: "button", textContent: tx("選択…") });
  const encoding = el("select", {}, el("option", { value: "utf8_bom", textContent: tx("UTF-8（BOM 付き。Excel で開けます）") }), el("option", { value: "", textContent: "UTF-8" }), el("option", { value: "sjis", textContent: "Shift_JIS" }));
  const library = el(
    "select",
    {},
    ...libraries.map((l) => {
      const why = blocked(l);
      const kind = kindOf(l.access);
      return el("option", { value: l.name, disabled: why !== "", textContent: `${l.name}  [${kind ? `${KINDS[kind].label}: ` : ""}${l.written}]${why ? `  — ${why}` : ""}` });
    }),
  );
  if (usable.length) library.value = usable[0].name;
  const kind = el("select", {}, el("option", { value: "csv", textContent: tx("CSV のフォルダ（CSV_W）") }), el("option", { value: "parquet", textContent: tx("Parquet のフォルダ（LIB_W）") }), el("option", { value: "odbc", textContent: tx("DB の表（ODBC_W）") }));
  const place = el("input", { type: "text", placeholder: tx("例: データ/出力") });
  const pick = el("button", { type: "button", textContent: tx("選択…") });
  const dsn = el("select", {}, ...sources.map(([name]) => el("option", { value: name, textContent: name })));
  const libName = el("input", { type: "text" });
  const name = el("input", { type: "text", value: member });
  const problem = el("span", { className: "problem" });
  const ok = el("button", { type: "submit", textContent: tx("挿入") });
  const cancel = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  const fileField = field(tx("ファイル"), el("div", { className: "file" }, file, pickFile), tx("相対パスは、ルートフォルダから見た場所です。同じ名前のファイルがあれば、置き換えます"));
  const encodingField = field(tx("文字コード"), encoding);
  const libraryField = field(tx("ライブラリ"), library);
  const kindField = field(tx("種類"), kind);
  const placeField = field(tx("フォルダ"), el("div", { className: "file" }, place, pick), tx("このフォルダに書き出します（今あるフォルダを選びます）"));
  const dsnField = field(tx("データ ソース"), dsn, sources.length ? tx("Windows の「ODBC データ ソース」に作った接続先です") : tx("データ ソース（DSN）がありません。Windows の「ODBC データ ソース」で作ってください"));
  const libField = field(tx("ライブラリ名"), libName, tx("スクリプトに足す、出力先の名前です"));
  const nameField = field("", name, " ");
  const nameLabel = nameField.querySelector<HTMLElement>(".name")!;
  const nameHint = nameField.querySelector<HTMLElement>(".hint")!;

  /** 今の出力先の種類 */
  const kindNow = (): Kind => (useNew.checked ? (kind.value as Kind) : (kindOf(libraries.find((l) => l.name === library.value)?.access ?? "") ?? "csv"));
  /** 今の選び方（まだ決まらなければ null） */
  const choice = (): ExportChoice | null => {
    const out = name.value.trim();
    const vars = variables ? variables.picked() : { names: [], drop: false };
    if (!vars) return null;
    if (useFile.checked) {
      const path = file.value.trim();
      return path ? { statement: null, target: `CSV '${path.replace(/'/g, "''")}'${encoding.value ? ` encoding=${encoding.value}` : ""}`, ...vars } : null;
    }
    if (!out) return null;
    if (useOld.checked) return library.value ? { statement: null, target: `${library.value}.${out}`, ...vars } : null;
    const k = kindNow();
    const lib = libName.value.trim();
    const at = k === "odbc" ? (dsn.value ? `DSN=${dsn.value}` : "") : place.value.trim();
    if (!lib || !at) return null;
    return { statement: `${KINDS[k].word} ${lib} ${quoted(at)};`, target: `${lib}.${out}`, ...vars };
  };
  let bad = "";
  const shown = previewPart<ExportChoice>({ rows: "rows" in from ? from.rows : async () => ({ columns: [], numeric: [], rows: [] }), code: (c) => code(c).catch(() => null) }, () => choice());

  // まだ使われていないライブラリ名（出力・出力2・…）を入れておく
  const base = tx("出力");
  for (let n = 1; !libName.value; n++) {
    const made = n === 1 ? base : `${base}${n}`;
    if (!used.includes(made.toLowerCase())) libName.value = made;
  }
  /** 選び方に合わせて、欄を出し入れする */
  const showFields = () => {
    const fresh = useNew.checked;
    const k = kindNow();
    fileField.hidden = encodingField.hidden = !useFile.checked;
    nameField.hidden = useFile.checked;
    libraryField.hidden = !useOld.checked;
    kindField.hidden = libField.hidden = !fresh;
    placeField.hidden = !fresh || k === "odbc";
    dsnField.hidden = !fresh || k !== "odbc";
    nameLabel.textContent = k === "csv" ? tx("ファイルの名前") : k === "parquet" ? tx("データセットの名前") : tx("表の名前");
    nameHint.textContent = k === "csv" ? tx("「名前.csv」に書きます。同じ名前のファイルがあれば、置き換えます") : k === "parquet" ? tx("「名前.parquet」に書きます。同じ名前があれば、置き換えます") : tx("表の行をすべて消してから、書きます（表は、先に作っておきます）");
  };

  // 欄が変わったら、コードを出し直し、誤りを確かめる
  let seq = 0;
  const update = async () => {
    const mine = ++seq;
    const c = choice();
    showFields();
    const duplicate = useNew.checked && used.includes(libName.value.trim().toLowerCase());
    let found = duplicate ? tx("既にこのライブラリ名は使用されています。") : "";
    if (!found && c && taken.some((d) => d.toLowerCase() === c.target.replace(/ encoding=\w+$/, "").toLowerCase())) found = step ? tx("このステップで、もう読み書きしている名前です。別の出力先か、別の名前にしてください") : tx("元のデータセットと同じ名前です。別のライブラリか、別の名前にしてください");
    if (!found && c) found = await code(c).then(() => "", (e) => String(e));
    if (mine !== seq) return;
    bad = found;
    problem.textContent = bad;
    ok.disabled = bad !== "" || c === null;
    shown.refresh();
  };
  pickFile.addEventListener("click", async () => {
    const picked = await invoke<string | null>("pick_csv_target", { folder: context.root, name: file.value.trim() }).catch(() => null);
    if (picked === null) return;
    file.value = picked;
    update();
  });
  pick.addEventListener("click", async () => {
    const picked = await invoke<string | null>("pick_library_folder", { folder: context.root }).catch(() => null);
    if (picked === null) return;
    place.value = picked;
    update();
  });

  const body = el(
    "form",
    { method: "dialog" },
    el("h2", { textContent: "dataset" in from ? tx(`{0} をエクスポート`, from.dataset) : tx("このステップのエクスポート設定") }),
    ...(variables ? variables.nodes : shown.dataNodes),
    el("h3", {}, tx("出力先"), el("span", { className: "hint", textContent: step ? tx("RUN; の前まで来た行を、書き出します") : tx("実行すると、全部の行を書き出します") })),
    el("div", { className: "choices" }, el("label", {}, useFile, tx(" CSV ファイルに直接")), el("label", {}, useOld, tx(" 今あるライブラリから選ぶ")), el("label", {}, useNew, tx(" ライブラリを追加する"))),
    fileField,
    encodingField,
    libraryField,
    kindField,
    placeField,
    dsnField,
    libField,
    nameField,
    ...shown.codeNodes,
    el("div", { className: "foot" }, problem, ok),
    cancel,
  );
  const dialog = el("dialog", { className: "lookup vds libdef export" }, body);
  body.addEventListener("input", update);
  body.addEventListener("change", update);
  update();

  return new Promise((resolve) => {
    let picked: ExportChoice | null = null;
    cancel.addEventListener("click", () => dialog.close());
    body.addEventListener("submit", (e) => {
      const c = choice();
      if (bad || !c) e.preventDefault();
      else picked = c;
    });
    dialog.addEventListener("close", () => {
      dialog.remove();
      resolve(picked);
    });
    document.body.append(dialog);
    dialog.showModal();
  });
}
