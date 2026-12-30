import { language, translatePage, tx } from "./i18n";
import { Channel, invoke } from "@tauri-apps/api/core";
import { getCurrentWindow } from "@tauri-apps/api/window";
import { createEditor, monaco } from "./editor";
import { registerCompletion, registerHover, registerLanguage, registerStepButtons, setLanguageInfo, showDiagnostics, type Diagnostic, type LanguageInfo } from "./language";
import { createAsk, sampleTables, WITHHELD } from "./ask";
import { createRewrite } from "./rewrite";
import { createResults, resultName, type Result } from "./results";
import { createRecords } from "./records";
import { createKeyDialog } from "./keys";
import { showLicenses } from "./licenses";
import { createBreakpoints, createPauseView, type Pause } from "./debug";
import { registerDrop } from "./drop";
import { createTablesView } from "./tables";
import { createTabs } from "./tabs";
import { createBindLog } from "./bindlog";
import { createTree, isBuiltin } from "./tree";
import { askExport, type ExportChoice, type ExportSource, type StepExport } from "./export";
import { askCsvLibrary, askExcelLibrary, askOdbcLibrary, askParquetLibrary, askHiveLibrary, type Editing } from "./libdef";
import { askApiDef } from "./apidef";
import { createFlow, type FlowStep, type Progress } from "./flow";
import { copyName, showMenu } from "./vds";
import { datasetSummary, showProperties } from "./properties";
import { createMenuBar, type MenuItem } from "./menu";
import { foldButton, renderStats, shareText, type StatNode } from "./stats";

/** Rust 側の run_script が返す結果（ui/src-tauri/src/lib.rs の RunReply） */
interface RunReply {
  error: string | null;
  /** 停止ボタンで、ステップの途中で止めた */
  stopped: boolean;
  /** 終わったステップ（エラーで止まったら、その前まで） */
  steps: StepReply[];
  /** 書いたデータセット（書いた順） */
  results: Result[];
  /** エラーで止まったステップが、システム仮想データセット（sys.*）の中身が入りうるステップだった */
  secret_error: boolean;
}

interface StepReply {
  /** 何番目のステップか（1 から） */
  number: number;
  line: number;
  dataset: string;
  /** ステップの頭の文の名前（STREAM か、行を足すステップの APPEND） */
  verb: string;
  stats: string[];
  /** 文ごとにまとめた統計 */
  nodes: StatNode[];
  /** 同じ数値の Markdown（AI に相談） */
  numbers: string;
  pandora: string[];
  /** システム仮想データセット（sys.*）の中身が入りうるステップ（AI への相談には、記録とパンドラの箱を渡さない） */
  secret: boolean;
}

/** どこを実行するか（Rust 側の Target） */
type Target = { kind: "all" } | { kind: "until" | "only"; step: number };

type Tab = "output" | "result" | "problems" | "bindlog" | "records";

const $ = <T extends HTMLElement>(sel: string) => document.querySelector<T>(sel)!;
const statusEl = $<HTMLSpanElement>("#status");
// 右下の状態の欄。頭の印は data-state で決める（ready: 緑の丸、bad: 赤の丸、run: 緑の三角、stop: 赤の四角。styles.css）
let statusStale = true; // スクリプトを書き換えた（実行の結果などの文を、今の状態の文に戻してよい）
/** 実行していないときの状態: 誤りが無ければ「実行可能」、あれば「構文エラー」 */
function idleStatus(errors: number) {
  const state = statusEl.dataset.state;
  if (running || !(statusStale || state === undefined || state === "idle-ready" || state === "idle-bad")) return;
  statusStale = false;
  statusEl.className = "";
  statusEl.dataset.state = errors ? "idle-bad" : "idle-ready";
  statusEl.textContent = errors ? tx("構文エラー") : tx("実行可能");
}
const sourceEl = $<HTMLDivElement>("#source");
const panes = { output: $("#pane-output"), result: $("#pane-result"), problems: $("#pane-problems"), bindlog: $("#pane-bindlog"), records: $("#pane-records") };
const problemsCountEl = $("#problems-count");

/** 覚えておく設定（開き直しても残す。スクリプトと編集欄の高さは、別に覚えている） */
const settings = {
  /** ルートフォルダ（相対パスの基準）。スクリプトのファイルを開く・保存すると、そのフォルダになる。ROOT の文があれば、そちらが先 */
  folder: localStorage.getItem("folder") ?? "",
  /** スクリプトに渡す値（名前=値 を空白で区切ったもの。sys.args で受け取る） */
  args: localStorage.getItem("args") ?? "",
  /** 実行の前に work を空にするか（外すと、前の実行の結果を残したまま実行する） */
  clearWork: localStorage.getItem("clearWork") !== "0",
  /** 画面の言葉（ヘルプ → 言語）。初めは日本語 */
  language: (localStorage.getItem("language") === "en" ? "en" : "ja") as "ja" | "en",
};
// 言語を登録してから編集欄を作る。語の一覧は Rust 側から受け取り、届いたら色分けを始める
registerLanguage();
registerCompletion(() => settings.folder);
registerHover(() => settings.folder);
invoke<LanguageInfo>("language_info").then(setLanguageInfo);
translatePage(); // index.html に直接書いてある文を、今の言語にする
// エンジンが作る文（エラー・統計など）の言語も、同じにする（エンジンの側は、今は土台だけで、まだ日本語のまま）
invoke("set_language", { language }).catch(() => {});
/** 新しいスクリプトの、初めの中身: そのまま F5 で動く見本 3 つ（利用者が書いた見本。初めて起動したときも、これを出す） */
const NEW_SCRIPT = [
  tx("/* サンプル：Hello World を 3 行作って work.hello に格納 */"),
  "stream sys.for keep=i rows=3;",
  "   message = 'Hello World';",
  "   output work.hello;",
  "run;",
  "",
  tx("/* サンプル：プロセスごとメモリ使用量をアプリ名ごとに合計して work.memory_usage に格納 */"),
  "stream sys.process;",
  "   groupby work.memory_usage key=(name) sum=(memory);",
  "run;",
  "",
  tx("/* サンプル：500MB以上メモリを使用しているアプリを報告 */"),
  "stream work.memory_usage;",
  "   if memory >= (500 * 1024 * 1024) then output work.memory_report;",
  "run;",
  "",
].join("\n");
const editor = createEditor(sourceEl, localStorage.getItem("source") ?? NEW_SCRIPT);
const breakpoints = createBreakpoints(editor);
const pauseView = createPauseView(editor, $("#pane-vars"));
const tablesView = createTablesView($("#pane-tables"), false);
const groupsView = createTablesView($("#pane-groups"), true);
const records = createRecords($("#pane-records"));
const context = () => ({ source: editor.getValue(), folder: settings.folder, args: settings.args });
const tabs = createTabs($("#editor-tabs"), $("#editor-stack"), sourceEl, $("#flow-pane"), context);
const results = createResults($("#steps"), $("#step-view"), () => panes.output.classList.contains("active"), tabs.open);

// ---- 左のライブラリのツリー ----
const tree = createTree($("#tree"), context, (d, v) => tabs.open(d, v), async (kind, name) => {
  if (kind === "api") {
    // Web API の定義: ファイルはウインドウが作る。新しいフォルダに作ったときだけ、その LIB の文を差し込む
    const made = await askApiDef({ ...context(), root: declaredRoot ?? settings.folder });
    if (!made) return;
    if (made.statement) insertLibrary(await invoke<string>("with_library", { source: editor.getValue(), statement: made.statement }), made.statement);
    tree.reload();
    return;
  }
  // インポート設定の追加: ウインドウで作ったライブラリの文を、今あるライブラリの文の次の行に差し込む（Ctrl+Z で戻せる）
  const libraries = await invoke<{ name: string }[]>("list_libraries", context()).catch((): { name: string }[] => []);
  const used = ["work", "bind", "sys", ...libraries.map((l) => l.name)];
  // name があれば、そのライブラリのプロパティ: 今の文の中身を入れて開き、その文を置き換える。無ければ、新しい文を差し込む
  let edit: Editing | undefined;
  if (name !== undefined) {
    const found = await invoke<[string, string, [string, string][]] | null>("library_statement", { source: context().source, name });
    if (!found) return;
    edit = { name, path: found[1], options: found[2], kind: found[0] };
  }
  const ask = kind === "csv" ? askCsvLibrary : kind === "odbc" ? askOdbcLibrary : kind === "parquet" ? askParquetLibrary : kind === "hive" ? askHiveLibrary : askExcelLibrary;
  const statement = await ask(settings.folder, used, edit);
  if (statement === null) return;
  const model = editor.getModel()!;
  const text = edit ? await invoke<string | null>("replace_library", { source: model.getValue(), name: edit.name, statement }) : await invoke<string>("with_library", { source: model.getValue(), statement });
  if (text !== null) insertLibrary(text, statement);
}, (dataset) => void exportDataset(dataset));
/** ライブラリの文を差し込んだスクリプトにして、その行を見せる（Ctrl+Z で戻せる） */
function insertLibrary(text: string, statement: string) {
  const model = editor.getModel()!;
  tabs.showScript();
  editor.pushUndoStop();
  editor.executeEdits("library", [{ range: model.getFullModelRange(), text }]);
  editor.pushUndoStop();
  const line = text.split("\n").findIndex((l) => l.includes(statement)) + 1;
  editor.setPosition({ lineNumber: Math.max(line, 1), column: 1 });
  editor.revealLine(Math.max(line, 1));
  editor.focus();
}
/** データセットの右クリック →「エクスポート…」: 出力先を選んでもらい、書き出しのコードを差し込む（Ctrl+Z で戻せる） */
async function exportDataset(dataset: string) {
  const model = editor.getModel()!;
  const at = context();
  const made = (c: ExportChoice) => invoke<ExportEdit>("export_code", { source: model.getValue(), folder: at.folder, statement: c.statement, dataset, target: c.target });
  const rows = () => invoke<{ columns: string[]; numeric: boolean[]; rows: (string | null)[][] }>("preview_dataset", { source: at.source, folder: at.folder, dataset });
  await insertExport({ dataset, rows }, made);
}
/** ステップの右クリック →「エクスポート設定…」: 変数と出力先を選んでもらい、line 行目を含むステップの RUN; の前に OUTPUT を差し込む */
async function exportStep(line: number) {
  const model = editor.getModel()!;
  const at = context();
  const step = await invoke<StepExport | null>("step_export", { source: at.source, folder: at.folder, line });
  if (!step) return;
  await insertExport({ step }, (c) => invoke<ExportEdit>("step_export_code", { source: model.getValue(), folder: at.folder, line, statement: c.statement, target: c.target, names: c.names, drop: c.drop }));
}
type ExportEdit = { text: string; line: number; code: string };
async function insertExport(from: ExportSource, made: (c: ExportChoice) => Promise<ExportEdit>) {
  const choice = await askExport(from, { ...context(), root: declaredRoot ?? settings.folder }, async (c) => (await made(c)).code);
  if (!choice) return;
  const edit = await made(choice).catch(() => null);
  if (!edit) return;
  tabs.showScript();
  editor.pushUndoStop();
  editor.executeEdits("export", [{ range: editor.getModel()!.getFullModelRange(), text: edit.text }]);
  editor.pushUndoStop();
  editor.setPosition({ lineNumber: edit.line, column: 1 });
  editor.revealLineInCenter(edit.line);
  editor.focus();
}
// データセットのタブを見ているときにドラッグを始めたら、落とす先のスクリプトを出す
$("#tree").addEventListener("dragstart", () => setTimeout(tabs.showScript));
$("#tree-refresh").addEventListener("click", () => tree.reload());
$("#tree-add").addEventListener("click", (e) => {
  const at = (e.currentTarget as HTMLElement).getBoundingClientRect();
  tree.addMenu(at.left, at.bottom + 2);
});
// 下のステータスバーの左端に、スクリプトのファイルのフォルダ。その右に、ルートフォルダ（相対パスの基準。ROOT の文で変えてあるときだけ出す）
const folderEl = $("#folder");
const rootEl = $<HTMLButtonElement>("#root");
let declaredRoot: string | null = null; // スクリプトの ROOT 'フォルダ'; のフォルダ（書いてあれば、こちらが基準）
const showRoot = () => {
  const own = settings.folder.trim();
  folderEl.textContent = own ? "\u200e" + own : tx("（フォルダは未設定）");
  folderEl.title = tx("スクリプトのファイルのあるフォルダ（ROOT の文が無ければ、相対パスの基準になります）");
  folderEl.classList.toggle("unset", !own);
  rootEl.hidden = declaredRoot === null;
  const folder = declaredRoot ?? own;
  // 長いパスは、頭を「…」にして終わりのほうを見せる（styles.css の direction: rtl。\u200e は、記号の並びを崩さないための印）
  rootEl.textContent = folder ? tx(`\u200eルートフォルダ: {0}{1}`, folder, declaredRoot ? "（ROOT）" : "") : tx("ルートフォルダ: （未設定）");
  rootEl.title = declaredRoot
    ? tx("相対パスの基準のフォルダ（ルートフォルダ）。スクリプトの最初の ROOT の文で決まっています。押すと、フォルダを選んで、ROOT の文を書き換えます")
    : tx("相対パスの基準のフォルダ（ルートフォルダ）。スクリプトのファイルを開く・保存すると、そのフォルダになります。押すと、フォルダを選んで、スクリプトの最初に ROOT 'フォルダ'; を書きます");
  rootEl.classList.toggle("unset", !folder);
};
/** フォルダを選んで、スクリプトの最初に ROOT 'フォルダ'; を書く（もう書いてあれば、そのフォルダを書き換える） */
async function pickRoot() {
  const picked = await invoke<string | null>("pick_folder", { folder: declaredRoot ?? settings.folder }).catch(() => null);
  if (picked === null) return;
  const model = editor.getModel()!;
  const text = await invoke<string>("with_root", { source: model.getValue(), folder: picked });
  if (text === model.getValue()) return;
  // 編集として入れる（Ctrl+Z で戻せる）
  tabs.showScript();
  editor.pushUndoStop();
  editor.executeEdits("root", [{ range: model.getFullModelRange(), text }]);
  editor.pushUndoStop();
  editor.setPosition({ lineNumber: 1, column: 1 });
  editor.revealLine(1);
  editor.focus();
}
rootEl.addEventListener("click", () => void pickRoot());

// 引数（sys.args で受け取る 名前=値）は、ステータスバーに出し、押すと変えられる
const argsShowEl = $<HTMLButtonElement>("#args-show");
const showArgs = () => {
  const args = settings.args.trim();
  argsShowEl.textContent = args ? tx(`引数: {0}`, args) : tx("引数: （なし）");
  argsShowEl.classList.toggle("unset", !args);
};
function askArgs() {
  const dialog = document.createElement("dialog");
  dialog.className = "ask-line";
  const input = document.createElement("input");
  input.value = settings.args;
  input.placeholder = tx("名前=値（例: 月=2612 区分=月次）");
  const ok = el("button", tx("決める"));
  const cancel = el("button", "×", "close"); // 右上の ×（ほかのウインドウと同じ）
  cancel.title = tx("閉じる");
  const foot = el("div", "", "foot");
  foot.append(ok);
  dialog.append(el("h2", tx("引数")), el("p", tx("スクリプトに渡す値です。名前=値 を空白で区切って並べます。スクリプトでは sys.args で受け取ります")), input, foot, cancel);
  const done = () => {
    settings.args = input.value.trim();
    localStorage.setItem("args", settings.args);
    showArgs();
    dialog.close();
  };
  ok.addEventListener("click", done);
  input.addEventListener("keydown", (e) => e.key === "Enter" && done());
  cancel.addEventListener("click", () => dialog.close());
  dialog.addEventListener("close", () => dialog.remove());
  document.body.append(dialog);
  dialog.showModal();
  input.select();
}
argsShowEl.addEventListener("click", askArgs);
showArgs();
showRoot();
/** ルートフォルダを変える（表示とツリーを作り直す） */
function setFolder(folder: string) {
  settings.folder = folder;
  localStorage.setItem("folder", folder);
  showRoot();
  tree.reload();
}
tree.reload();

// ツリーのデータセットをエディタに落とすと、STREAM の構文を挿入する
registerDrop(editor, sourceEl, () => settings.folder, (message) => {
  statusEl.className = statusEl.dataset.state = "";
  statusEl.textContent = message;
});

/** 欄 pane の大きさを、境目のドラッグで変える（key の名前で覚えておく）。side は、境目から見て欄がある側。other は、代わりに狭くなる欄で、keep だけは残す */
function resizable(pane: HTMLElement, border: HTMLElement, side: "left" | "right" | "top" | "bottom", other: HTMLElement, keep: number, key: string) {
  const vertical = side === "top" || side === "bottom";
  const prop = vertical ? "height" : "width";
  const saved = localStorage.getItem(key);
  if (saved) pane.style[prop] = saved;
  border.addEventListener("pointerdown", (e) => {
    border.setPointerCapture(e.pointerId);
    border.classList.add("dragging");
    const at = (ev: PointerEvent) => (side === "top" ? ev.clientY : side === "bottom" ? -ev.clientY : side === "left" ? ev.clientX : -ev.clientX);
    const from = at(e);
    const start = pane.getBoundingClientRect()[prop];
    const max = start + other.getBoundingClientRect()[prop] - keep;
    const move = (ev: PointerEvent) => {
      pane.style[prop] = Math.max(vertical ? 60 : 100, Math.min(max, start + at(ev) - from)) + "px";
    };
    const up = () => {
      border.classList.remove("dragging");
      border.removeEventListener("pointermove", move);
      localStorage.setItem(key, pane.style[prop]);
    };
    border.addEventListener("pointermove", move);
    border.addEventListener("pointerup", up, { once: true });
  });
}
resizable($("#tree-pane"), $("#tree-splitter"), "left", $("#work"), 300, "treeWidth");
resizable($("#debug-pane"), $("#debug-splitter"), "right", $("#editor-area"), 200, "debugWidth");
// 「出力」の左の欄は、番号のボタンだけなので、幅は変えない（境目は出さない）
// 下の欄（出力・統計・問題）の高さを決めておき、ウインドウを広げた分は、上（エディタ・フロー図・変数の欄）が広がる
resizable($("#panel"), $("#splitter"), "bottom", $("#upper"), 100, "panelHeight");

// 右の欄のタブ（変数・バインド・問合せ表・集計表）
for (const b of document.querySelectorAll<HTMLButtonElement>("#debug-pane .tab"))
  b.addEventListener("click", () => {
    for (const o of document.querySelectorAll<HTMLButtonElement>("#debug-pane .tab")) o.classList.toggle("active", o === b);
    for (const p of document.querySelectorAll<HTMLElement>("#debug-pane .pane")) p.classList.toggle("active", p.id === "pane-" + b.dataset.dtab);
    if (b.dataset.dtab === "vars") pauseView.opened();
  });

/** バインド変数の型（見せる名前）と、宣言に書く型の名前（BIND 型 名前） */
const BIND_KINDS = [
  ["文字列", "str"],
  ["整数", "int"],
  ["実数", "float"],
  ["真偽値", "bool"],
  ["日付", "date"],
  ["日時", "datetime"],
  ["データセット", "ds"],
] as const;

/** バインド変数のツリー（このステップを始めるときの値）。型 → @名前 [要素の数] [版] → 要素の中身 */
const openBinds = new Set<string>(); // 開いているバインド変数（止まるたびに同じものを開いておく）
const closedKinds = new Set<string>(); // 手で閉じた型の段（はじめは、開いている）
function showBinds(binds: Pause["binds"]) {
  const pane = $("#pane-binds");
  const item = (b: Pause["binds"][number]) => {
    const d = el("details");
    d.open = openBinds.has(b.name);
    d.addEventListener("toggle", () => (d.open ? openBinds.add(b.name) : openBinds.delete(b.name)));
    const s = el("summary", "@" + b.name);
    s.append(el("span", tx(`{0} 個`, b.values.length), "detail"));
    if (b.version > 1) {
      // 全部の変数をまとめた版の番号は、見せない（読める版は、変数ごとの bind.名前 の版）
      const v = el("span", tx("変更あり"), "detail versioned");
      v.title = tx(`宣言の初期値から変わっています{0}`, b.line ? tx(`（{0}行目からのステップが変えました）`, b.line) : "");
      s.append(v);
    }
    const list = el("div", "", "bind-values");
    if (!b.values.length) list.append(el("div", tx("（空）"), "null"));
    b.values.forEach((v, i) => {
      const row = el("div", "", "bind-value");
      row.append(el("span", String(i + 1), "no"), el("span", v, "text"));
      list.append(row);
    });
    d.append(s, list);
    return d;
  };
  if (!binds.length) {
    pane.replaceChildren(el("div", tx("バインド変数がありません（BIND 型 名前 = 初期値; で宣言します）"), "note"));
    return;
  }
  // 型ごとにまとめる（宣言がある型だけ）
  const groups = BIND_KINDS.filter(([kind]) => binds.some((b) => b.kind === kind)).map(([kind, word]) => {
    const mine = binds.filter((b) => b.kind === kind);
    const d = el("details");
    d.open = !closedKinds.has(kind);
    d.addEventListener("toggle", () => (d.open ? closedKinds.delete(kind) : closedKinds.add(kind)));
    // 型の名前は、エンジンが送ってくる名前（日本語）で比べ、出すときだけ今の言語にする
    const s = el("summary", tx(kind), "kind");
    s.title = tx(`{0}のバインド変数（宣言: BIND {1} 名前;）`, tx(kind), word);
    s.append(el("span", tx(`{0} 個`, mine.length), "detail"));
    const inner = el("div", "", "bind-names");
    inner.append(...mine.map(item));
    d.append(s, inner);
    return d;
  });
  pane.replaceChildren(...groups, el("div", tx("このステップを始めるときの値です。ステップの中で足した・直した分は、ステップが終わってから効きます"), "note"));
}

/** 右の欄（変数・バインド・問合せ表・集計表）を開け閉めする（デバッグの間だけ開く） */
function openDebugPane(open: boolean) {
  $("#debug-pane").hidden = !open;
  $("#debug-splitter").hidden = !open;
}

// ---- その場のエラー: 打つのが止まって 0.3 秒たったら、構文を確かめて波線を引く ----
let checkTimer: number | undefined;
let checkSeq = 0; // 古い確かめの答えが後から届いても使わないための番号
async function check() {
  const seq = ++checkSeq;
  const model = editor.getModel()!;
  const diagnostics = await invoke<Diagnostic[]>("check_script", { source: model.getValue() });
  if (seq !== checkSeq) return;
  // ROOT の文があれば、ステータスバーのルートフォルダはそちら
  declaredRoot = await invoke<string | null>("script_root", { source: model.getValue(), folder: settings.folder });
  showRoot();
  showDiagnostics(editor, diagnostics);
  lastDiagnostics = diagnostics;
  showProblems();
  // フローの図も、スクリプトから作り直す
  const steps = await invoke<FlowStep[]>("flow_script", { source: model.getValue() });
  if (seq === checkSeq) {
    flow.update(steps);
    void refreshUpdates(false);
  }
}

// BIND を書き換えた・初期化した: 開いているバインド変数のタブと、バインドログを読み直す
const bindLog = createBindLog(panes.bindlog, () => editor.getValue());
window.addEventListener("binds-changed", () => {
  tabs.reloadBinds();
  void bindLog.reload();
});
void bindLog.reload();

// プロパティの「版をまとめ直す…」などで、データセットが変わった: ツリー・開いているタブ・フローの図を読み直す
window.addEventListener("datasets-changed", () => {
  tree.reload();
  tabs.reload();
  void bindLog.reload();
  void refreshUpdates(true);
});

/** フローの図の、更新分（UPDATE・DELETE）の行の数を調べ直す。打つたびには調べない（図のデータセットが変わったときと、実行の後だけ） */
let updateNames = "";
async function refreshUpdates(force: boolean) {
  const datasets = flow.datasets();
  const key = datasets.join("\n").toLowerCase() + "\n" + settings.folder;
  if (!force && key === updateNames) return;
  updateNames = key;
  // 箱の左上に出す種類の印（Parquet の絵・[CSV]・[DB]）も、一緒に調べ直す
  const from = { source: editor.getValue(), folder: settings.folder, datasets };
  const [updates, kinds, matches] = await Promise.all([
    invoke<[string, number, number, number, number][]>("list_updates", from).catch(() => []),
    invoke<[string, string][]>("dataset_kinds", from).catch(() => []),
    // 前方一致（ライブラリ.名前の頭:）の箱に出す、今、名前の合うデータセットの数
    invoke<[string, number][]>("list_prefix_counts", from).catch(() => []),
  ]);
  flow.setMatches(matches);
  flow.setKinds(kinds);
  flow.setUpdates(updates);
}

/** 「フロー図」の欄: ステップと、読むデータ・書くデータのつながりの図 */
const flow = createFlow($("#flow-pane"), {
  jump: (line) => {
    tabs.showScript();
    // 隠れていた編集欄は、出した直後は大きさが決まっていない。大きさを測り直してから、その行をまん中に出す
    requestAnimationFrame(() => {
      editor.layout();
      editor.setPosition({ lineNumber: line, column: 1 });
      editor.revealLineInCenter(line, monaco.editor.ScrollType.Immediate);
      editor.focus();
    });
  },
  open: (dataset) => tabs.open(dataset),
  dataMenu: (dataset, x, y) =>
    showMenu(x, y, [
      [tx("中身を開く"), () => tabs.open(dataset)],
      copyName(dataset, true),
      ...(isBuiltin(dataset) || /^bind\./i.test(dataset) ? [] : [[tx("エクスポート…"), () => void exportDataset(dataset)] as [string, () => void]]),
      [tx("プロパティ…"), () => showProperties(dataset, context(), (d, v) => tabs.open(d, v))],
    ]),
  // ステップにマウスを乗せたときに出すコード: 始めの行から、RUN; か LIVE; で閉じる行まで（長ければ、初めの 40 行）。編集欄と同じ色を付ける
  code: async (line, next) => {
    const model = editor.getModel()!;
    const last = Math.min(next ? next - 1 : model.getLineCount(), model.getLineCount());
    const lines: string[] = [];
    for (let l = line; l <= last; l++) {
      const text = model.getLineContent(l);
      lines.push(text);
      if (l > line && /(^|[;\s])(RUN|LIVE)\s*;/i.test(text)) break;
    }
    while (lines.length && !lines[lines.length - 1].trim()) lines.pop();
    const MAX = 40;
    const more = lines.length - MAX;
    const html = await monaco.editor.colorize(lines.slice(0, MAX).join("\n"), "etl", { tabSize: 3 });
    // 実行が終わったステップは、コードの下に、「統計」のタブと同じ数値（処理行数・読込列数・読込サイズ など）を出す（実行した後にスクリプトを直していたら、出さない）
    const ran = running ? undefined : stepStats.get(line);
    const esc = (t: string) => t.replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" })[c]!);
    const stats =
      ran && ran.source === editor.getValue()
        ? `<div class="stats">${ran.node.metrics
            .map((m) => `<div><span>${esc(m.name)}</span><b>${esc(m.shown)}</b>${m.share ? `<i>${esc(shareText(m.share.of, m.share.ratio > 0 && m.share.ratio < 0.01 ? tx("1% 未満") : Math.round(m.share.ratio * 100) + "%"))}</i>` : ""}</div>`)
            .join("")}</div>`
        : "";
    return (more > 0 ? tx(`{0}<div class="more">…（あと {1} 行）</div>`, html, more) : html) + stats;
  },
  // データセットにマウスを乗せたときに出す、行数・大きさ・列の一覧
  info: (dataset) => datasetSummary(dataset, context()),
  // ステップの右クリック: 編集欄のステップの上のボタンと同じ3つ
  menu: (step, x, y) =>
    showMenu(x, y, [
      [tx("▶ このステップを実行"), () => run({ kind: "only", step })],
      [tx("ここまで実行"), () => run({ kind: "until", step })],
      [tx("デバッグ"), () => run({ kind: "only", step }, true)],
    ]),
});

/** 「問題」の欄に出すもの: 打つたびに調べた誤りと注意、前の実行でパンドラの箱に入ったもの */
let lastDiagnostics: Diagnostic[] = [];
/** secret は、システム仮想データセット（sys.*）の中身が入りうるステップの分（AI への相談には渡さない） */
let lastPandora: { line: number; text: string; secret: boolean }[] = [];

/** 「問題」の欄: 誤り・注意・パンドラの箱の一覧。行を押すと、編集欄のその場所へ移る */
function showProblems() {
  const pane = panes.problems;
  const errors = lastDiagnostics.filter((d) => !d.warning).length;
  const warnings = lastDiagnostics.length - errors;
  const total = lastDiagnostics.length + lastPandora.length;
  // タブの件数の色: 誤りがあれば赤、注意があればオレンジ、パンドラの箱だけなら薄い紫
  idleStatus(errors);
  problemsCountEl.textContent = total ? String(total) : "";
  problemsCountEl.classList.toggle("error", errors > 0);
  problemsCountEl.classList.toggle("pandora", errors === 0 && warnings === 0);
  pane.replaceChildren();
  const note = document.createElement("div");
  note.className = "note";
  note.textContent = total
    ? tx(`誤り {0} 件、注意 {1} 件、パンドラの箱 {2} 件（行を押すと、その場所へ移ります。パンドラの箱は、前の実行の分です）`, errors, warnings, lastPandora.length)
    : tx("問題は見つかっていません（スクリプトを読むだけで分かる誤りと注意を、打つたびに調べます。列の名前や型の誤りと、パンドラの箱に入るものは、実行したときに出ます）");
  pane.append(note);
  const add = (cls: string, label: string, line: number, text: string, range: [number, number] | null) => {
    const row = document.createElement("button");
    row.className = "problem " + cls;
    const kind = document.createElement("span");
    kind.className = "kind";
    kind.textContent = label;
    const place = document.createElement("span");
    place.className = "place";
    place.textContent = line ? tx(`{0} 行目`, line) : "";
    const message = document.createElement("span");
    message.className = "message";
    message.textContent = text;
    row.append(kind, place, message);
    row.addEventListener("click", () => {
      if (!line) return;
      tabs.showScript();
      if (range) editor.setSelection({ startLineNumber: line, startColumn: range[0], endLineNumber: line, endColumn: range[1] });
      else editor.setPosition({ lineNumber: line, column: 1 });
      editor.revealLineInCenter(line);
      editor.focus();
    });
    pane.append(row);
  };
  for (const d of lastDiagnostics) add(d.warning ? "warning" : "error", d.warning ? tx("注意") : tx("誤り"), d.line, d.message, [d.col, d.end_col]);
  for (const p of lastPandora) add("pandora", tx("パンドラの箱"), p.line, p.text, null);
}
editor.onDidChangeModelContent(() => {
  statusStale = true;
  showFile();
  clearTimeout(checkTimer);
  checkTimer = setTimeout(() => {
    localStorage.setItem("source", editor.getValue()); // 書きかけも残す
    check();
    tree.update();
  }, 300);
});
check();

// ---- タブ ----
function showTab(tab: Tab) {
  for (const b of document.querySelectorAll<HTMLButtonElement>("#panel .tab")) b.classList.toggle("active", b.dataset.tab === tab);
  for (const [name, pane] of Object.entries(panes)) pane.classList.toggle("active", name === tab);
  if (tab === "output") results.opened();
}
for (const b of document.querySelectorAll<HTMLButtonElement>("#panel .tab")) 
  b.addEventListener("click", () => showTab(b.dataset.tab as Tab));
showTab("output");

// ---- 実行 ----
let running = false;
let stopping = false;
let lastRun: { source: string; values: string } | null = null; // 最後の実行のスクリプトと、結果の表の先頭（AI に相談）
let statsText = ""; // 最後の実行の、文ごとの数値（AI に相談）
/** 終わったステップの統計（ステップの始めの行 → そのときのスクリプトと、STREAM の文の数値）。フロー図のステップに乗せたときに出す */
const stepStats = new Map<number, { source: string; node: StatNode }>();
let logText = ""; // 最後の実行の記録の文章（AI に相談）
let liveLines: string[] = []; // 今の実行の、LIVE; の途中経過

/** 実行を止める。LIVE; は、1回目は書き終えた結果を残して終わり、2回目はすぐに止まる */
function stop() {
  if (!running) return;
  stopping = true;
  paused = null;
  updateRunButtons();
  pauseView.resume();
  tablesView.resume();
  groupsView.resume();
  invoke("stop_script");
}

// ---- デバッグ ----
let paused: Pause | null = null; // 今止まっている所
let pauseCount = 0;


function onPause(p: Pause) {
  if (stopping) return;
  paused = p;
  updateRunButtons();
  pauseCount++;
  tabs.showScript();
  pauseView.show(p);
  tablesView.show(p.tables, p.line);
  groupsView.show(p.tables, p.line);
  showBinds(p.binds);
  void bindLog.reload(); // ここまでに終わったステップが変えた分
  records.show(p);
  statusEl.dataset.state = "stop";
  statusEl.textContent = tx(`{0}行目で停止中{1}`, p.line, p.note ? tx("（止める点の条件が使えません）") : "");
}

/** 止まっているデバッガを進める */
function resume(command: "continue" | "step" | "row") {
  if (!paused) return;
  paused = null;
  updateRunButtons();
  pauseView.resume();
  tablesView.resume();
  groupsView.resume();
  if (command === "continue") records.jump(); // 止める点まで飛ぶと、インスタントログは次に止まった所から始め直す
  invoke("debug_command", { command });
}

/** F5: 止まっていれば続行、動いていなければ全部を実行 */
const f5 = () => (paused ? resume("continue") : run());
/** F10: 止まっていれば1文進む、動いていなければデバッグを始める */
const f10 = () => (paused ? resume("step") : run({ kind: "all" }, true));

async function run(target: Target = { kind: "all" }, debug = false) {
  if (running) return;
  running = true;
  stopping = false;
  updateRunButtons();
  pauseCount = 0;
  if (debug) {
    pauseView.start();
    tablesView.start();
    groupsView.start();
    $("#pane-binds").replaceChildren(el("div", tx("止まると、バインド変数の値を出します"), "note"));
    records.start();
    $("#records-tab").hidden = false;
    showTab("records");
    openDebugPane(true);
    editor.updateOptions({ readOnly: true }); // 行がずれないように
  } else $("#records-tab").hidden = true; // デバッグでない実行では、前のインスタントログは片づける
  localStorage.setItem("source", editor.getValue());
  statusEl.className = statusEl.dataset.state = "";
  const ranSource = editor.getValue();
  const started = performance.now();
  const seconds = () => ((performance.now() - started) / 1000).toFixed(1);
  stopping = false;
  const progress = () => {
    if (paused) return;
    statusEl.dataset.state = stopping ? "stop" : "run";
    statusEl.textContent = tx(`{0}… {1} 秒`, stopping ? tx("停止しています") : tx("実行中"), seconds());
  };
  progress();
  const timer = setInterval(progress, 100);
  // LIVE; の途中経過: 届くたびに「統計」に出す
  liveLines = [];
  const live = new Channel<string>();
  live.onmessage = (message) => {
    if (!liveLines.length) {
      panes.result.replaceChildren();
      showTab("result");
    }
    liveLines.push(message);
    panes.result.append(el("pre", message));
    panes.result.scrollTo(0, panes.result.scrollHeight);
  };
  const pauses = new Channel<Pause>();
  pauses.onmessage = onPause;
  // フローの図: 動かすステップを「待ち」にし、始まり・終わりの知らせで色を変える
  const steps = new Channel<Progress>();
  steps.onmessage = (p) => flow.progress(p);
  flow.start(target.kind === "only" ? target.step : 1, target.kind === "all" ? Infinity : target.step);
  // 実行を始めたら、フローの図を見せる（デバッグは編集欄で止まる行を見るので、スクリプトのまま）
  if (!debug) tabs.showFlow();
  else tabs.showScript();
  try {
    let reply: RunReply;
    try {
      reply = await invoke<RunReply>("run_script", { source: editor.getValue(), folder: settings.folder, args: settings.args, clearWork: settings.clearWork, target, live, breakpoints: debug ? breakpoints.list() : null, paused: pauses, progress: steps });
    } catch (e) {
      reply = { error: tx("エンジンを呼べませんでした: ") + String(e), stopped: false, steps: [], results: [], secret_error: false };
    }
    flow.finish(reply.error !== null, reply.stopped);
    try {
      show(reply, seconds());
      for (const step of reply.steps) {
        const node = step.nodes.find((n) => n.depth === 0 && n.metrics.length);
        if (node) stepStats.set(step.line, { source: ranSource, node });
        else stepStats.delete(step.line);
      }
      lastRun = { source: ranSource, values: sampleTables(reply.results.map((r) => ({ title: resultName(r), ...r.head, total_rows: r.rows, withheld: r.withheld }))) };
    } catch (e) {
      // 画面を作る途中のエラー（エディタの不具合）。エンジンのエラーと区別して出す
      panes.result.prepend(el("pre", tx("画面のエラー（エディタの不具合です）: ") + (e instanceof Error ? e.stack ?? e.message : String(e)), "error"));
      showTab("result");
    }
  } finally {
    clearInterval(timer);
    if (debug) {
      paused = null;
      pauseView.end();
      openDebugPane(false);
      if (!pauseCount && !stopping) statusEl.textContent += tx("。止める点は通りませんでした");
      tablesView.end();
      groupsView.end();
      $("#pane-binds").replaceChildren();
      editor.updateOptions({ readOnly: false });
    }
    running = false;
    updateRunButtons();
    tree.reload(); // OUTPUT で増えたデータセットを出す
    tabs.reload();
    void bindLog.reload();
    void refreshUpdates(true);
  }
}

function el<K extends keyof HTMLElementTagNameMap>(tag: K, text = "", cls = ""): HTMLElementTagNameMap[K] {
  const e = document.createElement(tag);
  e.textContent = text;
  if (cls) e.className = cls;
  return e;
}

/** ステップの見出し（CLI の「[ステップ 1/2] 4行目: STREAM …」と同じ中身） */
function stepTitle(step: StepReply): string {
  return tx(`ステップ {0}: {1}（{2}行目）`, step.number, `${step.verb} ${step.dataset}`, step.line);
}

function show(reply: RunReply, seconds: string) {
  // 状態の欄
  statusEl.textContent = reply.error ? tx(`エラー（{0} 秒）`, seconds) : reply.stopped ? tx(`停止しました（{0} 秒）`, seconds) : tx(`完了（{0} 秒）`, seconds);
  statusEl.className = reply.error ? "error" : "";
  statusEl.dataset.state = reply.error ? "bad" : reply.stopped ? "stop" : "ready";

  // 見出しは、2つ以上のステップがあるとき・途中のステップだけを実行したとき（1つ目が終わって2つ目で止まったときも）だけ付ける
  const many = reply.steps.length > 1 || (reply.stopped && reply.steps.length > 0) || reply.steps.some((s) => s.number > 1) || (reply.steps.length === 1 && reply.error !== null);

  // 結果: エラーと停止の知らせ、LIVE; の途中経過、ステップごとの統計のツリー
  const notices: HTMLElement[] = [];
  if (reply.error) notices.push(el("pre", tx("エラー: ") + reply.error, "error"));
  if (reply.stopped) notices.push(el("pre", tx("停止しました。途中だったステップの結果と、書きかけの OUTPUT は捨てました（先に終わったステップの OUTPUT は残っています）")));
  // AI に相談するときの記録は、文章のまま渡す。システム仮想データセット（sys.*）の中身が入りうるステップの文は、渡さない
  logText = [
    ...(reply.error && reply.secret_error ? [tx(`エラー: （{0}）`, WITHHELD), ...notices.slice(1).map((n) => n.textContent)] : notices.map((n) => n.textContent)),
    ...liveLines.map((s) => "[LIVE] " + s),
    ...reply.steps.flatMap((step) => [...(many || step.secret ? [stepTitle(step)] : []), ...(step.secret ? [`（${WITHHELD}）`] : step.stats.map((s) => tx("[統計] ") + s))]),
    tx(`（{0} 秒）`, seconds),
  ].join("\n");
  statsText = reply.steps.map((step) => `### ${stepTitle(step)}\n${step.secret ? `（${WITHHELD}）` : step.numbers}`).join("\n");
  if (liveLines.length) {
    const live = el("details", "", "live-log");
    live.append(el("summary", tx(`LIVE; の途中経過（{0} 件）`, liveLines.length.toLocaleString())), ...liveLines.map((s) => el("pre", s)));
    notices.push(live);
  }
  const jump = (line: number) => {
    tabs.showScript();
    editor.revealLineInCenterIfOutsideViewport(line);
    editor.setPosition({ lineNumber: line, column: 1 });
    editor.focus();
  };
  panes.result.replaceChildren(...notices, ...(reply.steps.length ? [foldButton(panes.result)] : []), ...reply.steps.map((step) => renderStats(stepTitle(step), step.nodes, jump)));
  if (!panes.result.childElementCount) panes.result.append(el("div", tx("終わったステップがありません"), "note"));
  panes.result.scrollTo(0, 0);

  // パンドラの箱は「問題」の欄に出す。頭の「N行目 」は、行の欄に分ける
  lastPandora = reply.steps.flatMap((step) =>
    step.pandora.map((s) => {
      const m = /^(\d+)行目 /.exec(s);
      return m ? { line: Number(m[1]), text: s.slice(m[0].length), secret: step.secret } : { line: 0, text: s, secret: step.secret };
    }),
  );
  showProblems();

  // どのタブを開くか: エラーなら結果、書いたデータセットがあれば出力、無ければ結果
  showTab(reply.error || reply.stopped || !reply.results.length ? "result" : "output");
  const empty = reply.error ? tx("エラーのため出力はありません（「統計」を見てください）") : reply.stopped ? tx("停止したので、出力はありません") : tx("書いたデータセットがありません（LIVE; で入力ごとに分けて書いたものは、左のツリーにあります）");
  results.show(reply.results, empty);
}

// ---- AI に相談 ----
const rewrite = createRewrite(editor);
// API キーは、ヘルプ → API キーの管理… でまとめて扱う（「AI に相談」は、開くたびにキーの有無を見る）
const openKeys = createKeyDialog(() => {});
const openAsk = createAsk(() => ({
  source: editor.getValue(),
  folder: settings.folder,
  // 動いている間は、書きかけの記録を渡さない
  stats: lastRun && !running ? statsText : "",
  log: lastRun && !running ? logText : "",
  pandora: lastRun && !running ? lastPandora.map((p) => (p.line ? tx(`{0}行目 `, p.line) : "") + (p.secret ? `（${WITHHELD}）` : p.text)).join("\n") : "",
  values: lastRun && !running ? lastRun.values : "",
  stale: lastRun !== null && lastRun.source !== editor.getValue(),
}), rewrite.ask);
// 編集欄の中で F5 を押したときも実行する（Monaco がキーを先に受け取るので、編集欄にも登録する）
editor.addCommand(monaco.KeyCode.F5, f5);
editor.addCommand(monaco.KeyCode.F10, f10);
editor.addCommand(monaco.KeyCode.F11, () => paused && resume("row"));
editor.addCommand(monaco.KeyMod.Shift | monaco.KeyCode.F5, stop);
// STREAM の上の実行ボタン
registerStepButtons(
  editor.addCommand(0, (_ctx, step: number) => run({ kind: "only", step }))!,
  editor.addCommand(0, (_ctx, step: number) => run({ kind: "until", step }))!,
  editor.addCommand(0, (_ctx, step: number) => run({ kind: "only", step }, true))!,
);
// ステータスバーのカーソルの位置
const cursorEl = $("#cursor");
const showCursor = () => {
  const at = editor.getPosition();
  cursorEl.textContent = at ? tx(`{0} 行 {1} 桁`, at.lineNumber, at.column) : "";
};
editor.onDidChangeCursorPosition(showCursor);
showCursor();

// ---- ファイル（開く・保存） ----
let filePath = localStorage.getItem("file") ?? ""; // 開いているファイル（無ければ空）
let savedText: string | null = filePath ? null : NEW_SCRIPT; // ファイルにある中身（保存していない変更があるかを見る。分からなければ null）
const fileName = () => filePath.split(/[\\/]/).pop() ?? "";
const unsaved = () => editor.getValue() !== savedText && !(filePath === "" && editor.getValue() === "");
const fileEl = $("#file");
function showFile() {
  // 保存していない変更がある印は、「エディタ」のタブだけに出す（*エディタ。下の帯とウインドウの題名には出さない。利用者の決め）
  fileEl.textContent = filePath ? fileName() : tx("（名前なし）");
  fileEl.title = filePath || tx("まだ保存していないスクリプト");
  tabs.markUnsaved(unsaved());
  invoke("set_title", { title: `${filePath ? fileName() : tx("名前なし")} — Yosegi ETL` });
}
/** 開いているファイルを決める。folder は、そのファイルのあるフォルダ（ルートフォルダにする） */
function setFile(path: string, text: string, folder: string | null) {
  filePath = path;
  savedText = text;
  localStorage.setItem("file", path);
  if (folder !== null && folder !== settings.folder) setFolder(folder);
  if (path) remember(path);
  showFile();
}
const fail = (e: unknown) => {
  statusEl.className = "error";
  statusEl.dataset.state = "bad";
  statusEl.textContent = String(e);
};
/** 保存していない変更を捨ててよいか */
const mayDiscard = async (what: string) => !unsaved() || (await invoke<boolean>("confirm", { message: tx(`保存していない変更があります。捨てて、{0}か？`, what), yes: tx("捨てる") }));
async function newScript() {
  if (running || !(await mayDiscard(tx("新しいスクリプトにします")))) return;
  tabs.showScript();
  // 初めの見本を入れる（見本のままなら、保存していない変更とは数えない）
  editor.setValue(NEW_SCRIPT);
  setFile("", NEW_SCRIPT, null);
}
// 最近使ったファイル（新しい順。RECENT_MAX 個まで覚える）
const RECENT_MAX = 10;
let recent: string[] = (() => {
  try {
    const saved: unknown = JSON.parse(localStorage.getItem("recentFiles") ?? "[]");
    return Array.isArray(saved) ? saved.filter((p): p is string => typeof p === "string") : [];
  } catch {
    return [];
  }
})();
const saveRecent = () => localStorage.setItem("recentFiles", JSON.stringify(recent));
function remember(path: string) {
  recent = [path, ...recent.filter((p) => p.toLowerCase() !== path.toLowerCase())].slice(0, RECENT_MAX);
  saveRecent();
}
/** 読んだファイルを編集欄に出す */
function showOpened([path, folder, text]: [string, string, string]) {
  tabs.showScript();
  editor.setValue(text);
  setFile(path, text, folder);
  statusEl.className = statusEl.dataset.state = "";
  statusEl.textContent = tx(`{0} を開きました`, fileName());
}
let picking = false; // ファイルを選ぶ画面を出している（重ねて出さない）
async function openScript() {
  if (running || picking || !(await mayDiscard(tx("別のファイルを開きます")))) return;
  picking = true;
  try {
    const picked = await invoke<[string, string, string] | null>("open_script", { folder: settings.folder });
    if (picked) showOpened(picked);
  } catch (e) {
    fail(e);
  } finally {
    picking = false;
  }
}
/** 最近使ったファイルを開く。無くなっていたら、一覧から外す */
async function openRecent(path: string) {
  if (running || !(await mayDiscard(tx("別のファイルを開きます")))) return;
  try {
    showOpened(await invoke<[string, string, string]>("read_script_file", { path }));
  } catch (e) {
    recent = recent.filter((p) => p !== path);
    saveRecent();
    fail(e);
  }
}
async function saveScriptAs() {
  if (picking) return;
  picking = true;
  try {
    const text = editor.getValue();
    const saved = await invoke<[string, string] | null>("save_script_as", { folder: settings.folder, name: fileName(), text });
    if (!saved) return;
    setFile(saved[0], text, saved[1]);
    statusEl.className = statusEl.dataset.state = "";
    statusEl.textContent = tx(`{0} に保存しました`, fileName());
  } catch (e) {
    fail(e);
  } finally {
    picking = false;
  }
}
async function saveScript() {
  if (!filePath) return saveScriptAs();
  try {
    const text = editor.getValue();
    await invoke("save_script", { path: filePath, text });
    setFile(filePath, text, null);
    statusEl.className = statusEl.dataset.state = "";
    statusEl.textContent = tx(`{0} に保存しました`, fileName());
  } catch (e) {
    fail(e);
  }
}
/** エディタを終わる（保存していない変更があれば、確かめる） */
async function exitApp() {
  if (await mayDiscard(tx("エディタを終わります"))) await invoke("exit_app");
}
// ウインドウの × や Alt+F4 で閉じるときも、保存していない変更があれば確かめる（「やめる」なら閉じない）
getCurrentWindow().onCloseRequested(async (event) => {
  if (!(await mayDiscard(tx("エディタを終わります")))) event.preventDefault();
});
// 前に開いていたファイルは、中身を読んで、保存していない変更があるかを見る（無くなっていたら、名前なしに戻す）
if (filePath) {
  invoke<[string, string, string]>("read_script_file", { path: filePath })
    .then(([, , text]) => (savedText = text))
    .catch(() => {
      filePath = "";
      localStorage.removeItem("file");
    })
    .finally(showFile);
}
showFile();
const ctrl = monaco.KeyMod.CtrlCmd;
editor.addCommand(ctrl | monaco.KeyCode.KeyS, () => void saveScript());
editor.addCommand(ctrl | monaco.KeyMod.Shift | monaco.KeyCode.KeyS, () => void saveScriptAs());
editor.addCommand(ctrl | monaco.KeyCode.KeyO, () => void openScript());
editor.addCommand(ctrl | monaco.KeyCode.KeyN, () => void newScript());
window.addEventListener("keydown", (e) => {
  // 編集欄の中のキーは、上で編集欄に登録したほうが受け取る（2回動かさない）
  if (!e.ctrlKey || e.altKey || (e.target instanceof Node && sourceEl.contains(e.target))) return;
  const key = e.key.toLowerCase();
  const action = key === "s" ? (e.shiftKey ? saveScriptAs : saveScript) : key === "o" ? openScript : key === "n" ? newScript : null;
  if (!action) return;
  e.preventDefault();
  void action();
});

// ---- メニューバー ----
// 編集欄の機能（元に戻す・検索など）は、スクリプトを出してから呼ぶ
const inEditor = (action: () => void) => () => {
  tabs.showScript();
  editor.focus();
  action();
};
/** 画面の言葉を変える。文は起動したときに作るので、画面を読み直す（書きかけのスクリプトは残る。実行の結果は消える） */
function setLanguage(language: "ja" | "en") {
  // 実行・デバッグの間は変えない（画面を読み直すと、動いている実行を止められなくなる）
  if (running || language === settings.language) return;
  localStorage.setItem("language", language);
  localStorage.setItem("source", editor.getValue());
  location.reload();
}

createMenuBar($("#menubar"), [
  [
    tx("ファイル"),
    // 最近使ったファイルが変わるので、開くたびに作る
    () => [
      { label: tx("新規"), key: "Ctrl+N", run: () => void newScript(), disabled: () => running },
      { label: tx("開く…"), key: "Ctrl+O", run: () => void openScript(), disabled: () => running },
      "-",
      // 最近使ったファイル（新しい順。名前と、そのフォルダ）
      ...recent.map((path, i): MenuItem => {
        const cut = Math.max(path.lastIndexOf("\\"), path.lastIndexOf("/"));
        return { label: `${i + 1}  ${path.slice(cut + 1)}`, key: path.slice(0, Math.max(cut, 0)), run: () => void openRecent(path), disabled: () => running };
      }),
      ...(recent.length
        ? [
            {
              // 一覧だけを空にする（ファイルと、開いているスクリプトは、そのまま）
              label: tx("最近使ったファイルの履歴を消す"),
              run: () => {
                recent = [];
                saveRecent();
              },
            },
            "-" as const,
          ]
        : []),
      { label: tx("保存"), key: "Ctrl+S", run: () => void saveScript() },
      { label: tx("名前を付けて保存…"), key: "Ctrl+Shift+S", run: () => void saveScriptAs() },
      "-",
      { label: tx("ROOTを別ディレクトリに変更…"), run: () => void pickRoot(), disabled: () => running },
      "-",
      { label: tx("終了"), key: "Alt+F4", run: () => void exitApp() },
    ],
  ],
  [
    tx("編集"),
    [
      { label: tx("元に戻す"), key: "Ctrl+Z", run: inEditor(() => editor.trigger("menu", "undo", null)) },
      { label: tx("やり直し"), key: "Ctrl+Y", run: inEditor(() => editor.trigger("menu", "redo", null)) },
      "-",
      { label: tx("検索"), key: "Ctrl+F", run: inEditor(() => editor.getAction("actions.find")?.run()) },
      { label: tx("置換"), key: "Ctrl+H", run: inEditor(() => editor.getAction("editor.action.startFindReplaceAction")?.run()) },
    ],
  ],
  [
    tx("実行"),
    [
      { label: tx("実行"), key: "F5", run: () => run(), disabled: () => running },
      { label: tx("デバッグ"), key: "F10", run: () => run({ kind: "all" }, true), disabled: () => running },
      { label: tx("停止"), key: "Shift+F5", run: () => stop(), disabled: () => !running },
      "-",
      // デバッグで止まっている間だけ
      { label: tx("続行（次の止める点まで）"), key: "F5", run: () => resume("continue"), disabled: () => !paused },
      { label: tx("1文進む"), key: "F10", run: () => resume("step"), disabled: () => !paused },
      { label: tx("次の行へ（入力の次の行の最初の文まで）"), key: "F11", run: () => resume("row"), disabled: () => !paused },
      "-",
      { label: tx("引数…"), run: askArgs },
      {
        label: tx("実行前に work を空にする"),
        checked: () => settings.clearWork,
        run: () => {
          settings.clearWork = !settings.clearWork;
          localStorage.setItem("clearWork", settings.clearWork ? "1" : "0");
        },
      },
    ],
  ],
  [
    tx("ヘルプ"),
    [
      { label: tx("AI に相談…"), run: () => openAsk() },
      {
        label: tx("AI の返事を当てる…"),
        run: () => {
          tabs.showScript();
          rewrite.open();
        },
      },
      "-",
      // 画面の言葉。今は選ぶだけで、画面の文は日本語のまま（英語の文は、これから用意する）
      { label: tx("API キーの管理…"), run: () => openKeys() },
      {
        label: tx("言語"),
        items: [
          { label: tx("日本語"), checked: () => settings.language === "ja", run: () => setLanguage("ja"), disabled: () => running },
          { label: "English", checked: () => settings.language === "en", run: () => setLanguage("en"), disabled: () => running },
        ],
      },
      "-",
      { label: tx("バージョンとライセンス情報…"), run: () => showLicenses() },
    ],
  ],
]);

// メニューの右の、実行・デバッグ・停止のボタン（F5・F10・Shift+F5 と同じ動き。デバッガで止まっている間は、続行・1文進む になる）
const runButton = (cls: string, icon: string, run: () => void) => {
  const b = el("button", "", `run-button ${cls}`);
  b.type = "button";
  b.innerHTML = `<svg viewBox="0 0 16 16" width="14" height="14" aria-hidden="true">${icon}</svg><span></span>`;
  b.addEventListener("mousedown", (e) => e.preventDefault()); // エディタのカーソルを残す
  b.addEventListener("click", run);
  return b;
};
const runButtons = {
  run: runButton("go", '<path d="M4 2.5v11l9-5.5z" fill="currentColor"/>', () => f5()),
  debug: runButton("debug", '<circle cx="4" cy="8" r="2.6" fill="#d22"/><path d="M8.5 4v8l6-4z" fill="currentColor"/>', () => f10()),
  stop: runButton("stop", '<rect x="3.5" y="3.5" width="9" height="9" rx="1" fill="currentColor"/>', () => stop()),
};
function updateRunButtons() {
  const show = (b: HTMLButtonElement, label: string, key: string, enabled: boolean) => {
    b.querySelector("span")!.textContent = label;
    b.title = `${label}（${key}）`;
    b.disabled = !enabled;
  };
  const idle = !running || !!paused;
  show(runButtons.run, paused ? tx("続行") : tx("実行"), "F5", idle);
  show(runButtons.debug, paused ? tx("1文進む") : tx("デバッグ"), "F10", idle);
  show(runButtons.stop, tx("停止"), "Shift+F5", running);
}
// 実行・デバッグ・停止のボタンは、エディタの左の端にそろえる（左の欄の幅を変えたら、付いて動く）。
// メニューが左の欄より長いときは、メニューのすぐ右に並ぶ。「表示」のメニューは、左の欄に収まるように無くした（タブと、更新のボタンで足りる）
const runGap = el("span", "", "run-gap");
$("#menubar").append(runGap, runButtons.run, runButtons.debug, runButtons.stop);
const placeRunButtons = () => {
  runGap.style.marginLeft = "";
  const shift = $("#work").getBoundingClientRect().left - runButtons.run.getBoundingClientRect().left;
  if (shift > 0) runGap.style.marginLeft = `${parseFloat(getComputedStyle(runGap).marginLeft) + shift}px`;
};
new ResizeObserver(placeRunButtons).observe($("#tree-pane"));
placeRunButtons();
updateRunButtons();

// エディタ本体の右クリック: 切り取り・コピー・貼り付け。行番号の左は、止める点の条件（debug.ts）
editor.onContextMenu(async (e) => {
  if (e.target.type === monaco.editor.MouseTargetType.GUTTER_GLYPH_MARGIN) return;
  // 選んだ範囲の外なら、押した所へカーソルを移す
  const at = e.target.position;
  if (at && !editor.getSelection()?.containsPosition(at)) editor.setPosition(at);
  const command = (label: string, id: string): [string, () => void] => [
    label,
    () => {
      editor.focus();
      editor.trigger("menu", id, null);
    },
  ];
  const copy = command(tx("コピー"), "editor.action.clipboardCopyAction");
  // デバッグの間は書き換えられないので、コピーだけ
  const readOnly = editor.getOption(monaco.editor.EditorOption.readOnly);
  // STREAM から RUN; までの行なら、そのステップの書き出しも
  const line = at?.lineNumber;
  const inStep = !readOnly && line !== undefined && (await invoke<boolean>("in_step", { source: editor.getValue(), line }).catch(() => false));
  const exporting: [string, () => void][] = inStep ? [[tx("エクスポート設定…"), () => void exportStep(line)]] : [];
  showMenu(
    e.event.browserEvent.clientX,
    e.event.browserEvent.clientY,
    readOnly ? [copy] : [command(tx("切り取り"), "editor.action.clipboardCutAction"), copy, command(tx("貼り付け"), "editor.action.clipboardPasteAction"), ...exporting],
  );
});

// 自分で作ったメニューの無い所では、ブラウザの右クリックのメニュー（戻る・更新・印刷など）を出さない。
// 文字を入れる欄だけは、切り取り・コピー・貼り付けのために残す
window.addEventListener("contextmenu", (e) => {
  const field = e.target instanceof Element && e.target.closest("input:not([type=checkbox], [type=radio], [type=button]), textarea");
  if (!field) e.preventDefault();
});

window.addEventListener("keydown", (e) => {
  if (e.key === "F5") {
    e.preventDefault();
    if (e.shiftKey) stop();
    else f5();
  } else if (e.key === "F10") {
    e.preventDefault();
    f10();
  } else if (e.key === "F11" && paused) {
    e.preventDefault();
    resume("row");
  }
});
