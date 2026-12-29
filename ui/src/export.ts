// データセットを右クリック →「エクスポート…」のウインドウ。
// 出力先（CSV・Parquet・DB の表）を選ぶと、書き出しのステップ（と、要ればライブラリの文）を作る。
// 作ったコードは、呼んだ側がエディタに差し込む（書き出しはスクリプトに残り、実行すると書き出される）
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { el, previewPart } from "./lookup";

/** 選んだ出力先。statement は、新しく足すライブラリの文（今あるライブラリに書くなら null）。target は「ライブラリ.名前」 */
export interface ExportChoice {
  statement: string | null;
  target: string;
}

/** 書けるライブラリ（list_libraries が返すもののうち、使うもの） */
interface Library {
  name: string;
  written: string;
  access: string;
}

type Kind = "csv" | "parquet" | "odbc";
/** 種類ごとの、書けるライブラリの印（access）と、新しく足すときの文の名前 */
const KINDS: Record<Kind, { access: string; word: string }> = {
  csv: { access: "csv-write", word: "CSV_W" },
  parquet: { access: "write", word: "LIB_W" },
  odbc: { access: "odbc-write", word: "ODBC_W" },
};

/** 文に書く文字列（' で囲む。中に ' があれば " で囲む） */
const quoted = (text: string) => (text.includes("'") ? `"${text}"` : `'${text}'`);

function field(label: string, input: HTMLElement, hint = ""): HTMLElement {
  const row = el("div", { className: "field" }, el("span", { className: "name", textContent: label }), input);
  if (hint) row.append(el("span", { className: "hint", textContent: hint }));
  return row;
}

/** エクスポートのウインドウ。「挿入」を押したら、選んだ出力先を返す（やめたら null）。
 * folder は相対パスの基準。code は、選んだ出力先で挿入するコード（誤りがあれば、その説明を投げる） */
export async function askExport(dataset: string, context: { source: string; folder: string }, rows: () => Promise<{ columns: string[]; numeric: boolean[]; rows: (string | null)[][] }>, code: (choice: ExportChoice) => Promise<string>): Promise<ExportChoice | null> {
  const libraries = await invoke<Library[]>("list_libraries", context).catch((): Library[] => []);
  const used = ["work", "bind", "sys", "youtube", ...libraries.map((l) => l.name.toLowerCase())];
  const sources = await invoke<[string, string][]>("odbc_sources").catch((): [string, string][] => []);
  const member = dataset.slice(dataset.indexOf(".") + 1);

  const kind = el("select", {}, el("option", { value: "csv", textContent: tx("CSV のファイル") }), el("option", { value: "parquet", textContent: tx("Parquet のファイル") }), el("option", { value: "odbc", textContent: tx("DB（ODBC）の表") }));
  const library = el("select", {});
  const place = el("input", { type: "text", placeholder: tx("例: データ/出力") });
  const pick = el("button", { type: "button", textContent: tx("選択…") });
  const dsn = el("select", {}, ...sources.map(([name]) => el("option", { value: name, textContent: name })));
  const libName = el("input", { type: "text" });
  const name = el("input", { type: "text", value: member });
  const problem = el("span", { className: "problem" });
  const ok = el("button", { type: "submit", textContent: tx("挿入") });
  const cancel = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  const placeField = field(tx("フォルダ"), el("div", { className: "file" }, place, pick), tx("このフォルダに書き出します（今あるフォルダを選びます）"));
  const dsnField = field(tx("データ ソース"), dsn, sources.length ? tx("Windows の「ODBC データ ソース」に作った接続先です") : tx("データ ソース（DSN）がありません。Windows の「ODBC データ ソース」で作ってください"));
  const libField = field(tx("ライブラリ名"), libName, tx("スクリプトに足す、出力先の名前です"));
  const nameField = field("", name);
  const nameLabel = nameField.querySelector<HTMLElement>(".name")!;
  const NEW = "\u0000new";

  /** 今の選び方（まだ決まらなければ null） */
  const choice = (): ExportChoice | null => {
    const k = kind.value as Kind;
    const out = name.value.trim();
    if (!out) return null;
    if (library.value !== NEW) return { statement: null, target: `${library.value}.${out}` };
    const lib = libName.value.trim();
    const at = k === "odbc" ? (dsn.value ? `DSN=${dsn.value}` : "") : place.value.trim();
    if (!lib || !at) return null;
    return { statement: `${KINDS[k].word} ${lib} ${quoted(at)};`, target: `${lib}.${out}` };
  };
  let bad = "";
  const shown = previewPart<ExportChoice>({ rows, code: (c) => code(c).catch(() => null) }, () => choice());

  /** まだ使われていないライブラリ名（出力・出力2・…） */
  const freeName = () => {
    const base = tx("出力");
    for (let n = 1; ; n++) {
      const made = n === 1 ? base : `${base}${n}`;
      if (!used.includes(made.toLowerCase())) return made;
    }
  };
  /** 種類を変えたとき: その種類の書けるライブラリを並べ、欄の名前を変える */
  const showKind = () => {
    const k = kind.value as Kind;
    const mine = libraries.filter((l) => l.access === KINDS[k].access);
    library.replaceChildren(...mine.map((l) => el("option", { value: l.name, textContent: `${l.name}  [${l.written}]` })), el("option", { value: NEW, textContent: tx("新しい出力先を足す…") }));
    nameLabel.textContent = k === "csv" ? tx("ファイルの名前") : k === "parquet" ? tx("データセットの名前") : tx("表の名前");
    const hint = nameField.querySelector<HTMLElement>(".hint") ?? nameField.appendChild(el("span", { className: "hint" }));
    hint.textContent = k === "csv" ? tx("「名前.csv」に書きます。同じ名前のファイルがあれば、置き換えます") : k === "parquet" ? tx("「名前.parquet」に書きます。同じ名前があれば、新しい版になります") : tx("表の行をすべて消してから、書きます（表は、先に作っておきます）");
    showLibrary();
  };
  /** 出力先を変えたとき: 新しく足すときだけ、場所と名前の欄を出す */
  const showLibrary = () => {
    const fresh = library.value === NEW;
    const k = kind.value as Kind;
    placeField.hidden = !fresh || k === "odbc";
    dsnField.hidden = !fresh || k !== "odbc";
    libField.hidden = !fresh;
    if (fresh && !libName.value.trim()) libName.value = freeName();
  };

  // 欄が変わったら、コードを出し直し、誤りを確かめる
  let seq = 0;
  const update = async () => {
    const mine = ++seq;
    const c = choice();
    const taken = library.value === NEW && used.includes(libName.value.trim().toLowerCase());
    let found = taken ? tx("既にこのライブラリ名は使用されています。") : "";
    if (!found && c) found = await code(c).then(() => "", (e) => String(e));
    if (mine !== seq) return;
    bad = found;
    problem.textContent = bad;
    ok.disabled = bad !== "" || c === null;
    shown.refresh();
  };
  kind.addEventListener("change", showKind);
  library.addEventListener("change", showLibrary);
  pick.addEventListener("click", async () => {
    const picked = await invoke<string | null>("pick_library_folder", { folder: context.folder }).catch(() => null);
    if (picked === null) return;
    place.value = picked;
    update();
  });

  const body = el(
    "form",
    { method: "dialog" },
    el("h2", { textContent: tx(`{0} をエクスポート`, dataset) }),
    ...shown.dataNodes,
    el("h3", {}, tx("出力先"), el("span", { className: "hint", textContent: tx("実行すると、全部の行を書き出します") })),
    el("div", { className: "export-fields" }, field(tx("種類"), kind), field(tx("出力先"), library), placeField, dsnField, libField, nameField),
    ...shown.codeNodes,
    el("div", { className: "foot" }, problem, ok),
    cancel,
  );
  const dialog = el("dialog", { className: "lookup vds libdef export" }, body);
  body.addEventListener("input", update);
  body.addEventListener("change", update);
  showKind();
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
