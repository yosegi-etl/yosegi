// 「データライブラリ」の空いた所を右クリック →「インポート設定の追加」のウインドウ。
// 種類ごとに、場所とオプションを選ぶと、ライブラリの文（EXCEL 名前 'ファイル' …;）を作る。
// 作った文は、呼んだ側がエディタに差し込む（設定はスクリプトに残る。定義のファイルは作らない）
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";

function el<K extends keyof HTMLElementTagNameMap>(tag: K, props: Partial<HTMLElementTagNameMap[K]> = {}, ...children: (Node | string)[]): HTMLElementTagNameMap[K] {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
}

/** 欄1つ（左に名前、右に入力、下に小さな説明） */
function field(label: string, input: HTMLElement, hint = ""): HTMLElement {
  const row = el("div", { className: "field" }, el("span", { className: "name", textContent: label }), input);
  if (hint) row.append(el("span", { className: "hint", textContent: hint }));
  return row;
}

/** 文に書く文字列（' で囲む。中に ' があれば " で囲む） */
const quoted = (text: string) => (text.includes("'") ? `"${text}"` : `'${text}'`);

/** 文が正しいかを、エンジンに確かめてもらう（誤りがあれば、その文）。ライブラリの文だけでは「ステップが無い」と言われるので、何もしないステップを後ろに付けて確かめる */
async function problemOf(statement: string): Promise<string> {
  const source = `${statement}\nSTREAM sys.for keep=i rows=1; OUTPUT _NULL_; RUN;`;
  const found = await invoke<{ line: number; message: string; warning: boolean }[]>("check_script", { source }).catch(() => []);
  return found.find((d) => !d.warning && d.line === 1)?.message ?? "";
}

/** CSV・Excel の先頭の行（ただの表）: [何行目か, 項目の並び] */
type SampleRow = [number, string[]];

/** 今あるライブラリの文を直すとき（ライブラリのプロパティ）に、ウインドウに入れておく中身。名前は変えられない */
export interface Editing {
  name: string;
  /** 文に書いたままの場所 */
  path: string;
  /** 文に書いてあるオプション（名前は小文字, 値） */
  options: [string, string][];
  /** 文の種類（odbc・odbc-append・odbc-write など。DB のライブラリは、文の名前をそのまま残す） */
  kind?: string;
}

/** EXCEL のライブラリの設定のウインドウ。「追加」を押したら、ライブラリの文を返す（やめたら null）。
 * folder は相対パスの基準（ROOT）。used は、もう使われているライブラリの名前（work・bind・sys も入れて渡す）。
 * edit があれば、その文の中身を入れて開く（名前は変えられない。押すボタンは「更新」） */
export function askExcelLibrary(folder: string, used: string[], edit?: Editing): Promise<string | null> {
  const name = el("input", { type: "text", placeholder: tx("例: 帳票") });
  const file = el("input", { type: "text", placeholder: tx("例: データ/売上.xlsx") });
  const pick = el("button", { type: "button", textContent: tx("選択…") });
  // ワイルドカード（filter=）: データセットにするシート・テーブルの、名前の形。足すとき: [名前の頭] *（「*」は固定）。
  // プロパティから開いたとき: 文に書いてあるとおり（例: 売上*）。空なら、全部
  const filterName = el("input", { type: "text", className: "filter-name", value: "*", placeholder: "*" });
  const start = el("input", { type: "number", min: "1", value: "1" });
  const parser = el("select", {}, el("option", { value: "text", textContent: tx("どの列も文字列") }), el("option", { value: "auto", textContent: tx("型を推測する（parser=auto）") }));
  const nulls = el("input", { type: "text", placeholder: tx("例: -") });
  // 右のペイン: ファイルの中のシート・テーブルを、一覧から選ぶ（選んだものの先頭の行を見せる）。横に、その数
  const sampleSheet = el("select", {});
  const sampleCount = el("span", { className: "count" });
  const sample = el("div", { className: "sample" });
  const preview = el("pre", { className: "preview" });
  const problem = el("span", { className: "problem" });
  const ok = el("button", { type: "button", textContent: edit ? tx("設定を更新") : tx("追加") });
  const cancel = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  // 名前の欄の下の 1 行: ふだんは使い方。名前が使われているときは、その知らせに替わる
  const nameHint = tx("スクリプトでは「名前.シートの名前」で使います");
  const nameField = field(tx("ライブラリ名"), name, nameHint);
  const nameNote = nameField.querySelector<HTMLElement>(".hint")!;
  const dialog = el(
    "dialog",
    { className: "lookup vds libdef wide" },
    el("h2", {}, tx("EXCELファイルのインポート設定")),
    el(
      "div",
      { className: "panes" },
      el(
        "div",
        { className: "left" },
        field(tx("インポートファイル"), el("div", { className: "file" }, file, pick), tx(".xlsx か .xlsm。中のシートとテーブルが、データセットになります")),
        field(tx("ワイルドカード"), el("div", { className: "choices filter" }, filterName), tx("例: 売上*（filter=。* だけなら、全部のシート・テーブル）")),
        field(tx("読み始める行"), start, tx("シートの、Excel の行番号（start=）")),
        field(tx("型の設定"), parser, tx("テーブルは、いつも、セルの型に合わせます")),
        field(tx("NULL文字指定"), nulls, tx("空のセルのほかに、NULL として読む文字（null=）")),
        nameField,
      ),
      el("div", { className: "right" }, el("div", { className: "sample-head" }, el("span", { className: "legend" }, el("i", { className: "head" }), tx("ヘッダー行"), el("i", { className: "skip" }), tx("スキップ行")), sampleCount, sampleSheet), sample),
    ),
    el("div", { className: "made" }, tx("エディタに差し込む文"), preview),
    el("div", { className: "foot" }, problem, ok),
    cancel,
  );

  /** filter= に書く、名前の形（無ければ空） */
  const pattern = () => {
    const v = filterName.value.trim();
    return v === "*" ? "" : v;
  };
  /** 今の欄から作る、ライブラリの文 */
  const statement = () => {
    const options = [
      parser.value === "auto" ? "parser=auto" : "",
      start.value.trim() && start.value.trim() !== "1" ? `start=${start.value.trim()}` : "",
      nulls.value ? `null=${quoted(nulls.value)}` : "",
      pattern() ? `filter=${quoted(pattern())}` : "",
    ].filter(Boolean);
    return ["EXCEL", name.value.trim() || tx("名前"), quoted(file.value.trim().replace(/\\/g, "/") || tx("ファイル.xlsx")), ...options].join(" ") + ";";
  };
  const fillName = nameFiller(file, name, true);
  file.addEventListener("input", fillName);
  if (edit) {
    const option = (k: string) => edit.options.find(([name]) => name === k)?.[1];
    [name.value, name.disabled, file.value] = [edit.name, true, edit.path];
    parser.value = option("parser")?.toLowerCase() === "auto" ? "auto" : "text";
    start.value = option("start") ?? "1";
    nulls.value = option("null") ?? "";
    filterName.value = option("filter") ?? "*";
  }

  /** Excel の列の文字（0 = A、26 = AA） */
  const letters = (i: number): string => (i >= 26 ? letters(Math.floor(i / 26) - 1) : "") + String.fromCharCode(65 + (i % 26));
  /** 表の中身（選んだシートかテーブルの先頭の行）と、それを読んだときの条件。条件が同じ間は、読み直さない */
  let shown: { table: boolean; first: number; rows: SampleRow[] } = { table: false, first: 0, rows: [] };
  let shownKey: string | null = null;
  /** 表を描く。シート: 一番上の「#」の行が列の名前（COL_A…）、読み始める行より上は「スキップ行」の色。
   * テーブル: 最初の行（見出し）が列の名前（読み始める行は、効かない） */
  const draw = () => {
    const from = shown.table ? 1 : Math.max(1, Number(start.value.trim()) || 1);
    const body = el("tbody");
    if (!shown.table && shown.rows.length) {
      const width = Math.max(0, ...shown.rows.map(([, cells]) => cells.length));
      body.append(el("tr", { className: "default head" }, el("th", { textContent: "#" }), ...Array.from({ length: width }, (_, i) => el("td", { textContent: `COL_${letters(shown.first + i)}` }))));
    }
    shown.rows.forEach(([line, cells], i) => {
      const kind = shown.table ? (i === 0 ? "head" : "") : line < from ? "skip" : "";
      body.append(el("tr", { className: kind }, el("th", { textContent: String(line) }), ...cells.map((v) => el("td", { textContent: v }))));
    });
    sample.replaceChildren(el("table", {}, body));
    if (!shown.rows.length) sample.append(el("div", { className: "hint", textContent: tx("行がありません") }));
  };
  const say = (text: string, bad = false) => sample.replaceChildren(el("div", { className: bad ? "hint bad" : "hint", textContent: text }));

  let seq = 0; // 古い答えが後から届いても使わないための番号
  let listed: string | null = null; // シート・テーブルの一覧を出してある、ファイルと名前の形
  let unreadable = ""; // そのファイルを開けなかった理由（開ければ空）
  let sheets: [string, boolean][] = []; // (データセットの名前, テーブルか)
  async function update() {
    const mine = ++seq;
    preview.textContent = statement();
    const path = file.value.trim();
    const listKey = JSON.stringify([path, pattern()]);
    // ファイル（と名前の形）が決まったら、中のシート・テーブルを並べる（最初の 1 つを、表に出す）
    if (listKey !== listed) {
      listed = listKey;
      unreadable = "";
      sheets = [];
      if (path) {
        const found = await invoke<[string, boolean][]>("excel_entries", { folder, path, filter: pattern() || null }).catch((e) => String(e));
        if (listed !== listKey) return;
        if (typeof found === "string") unreadable = found;
        else sheets = found;
      }
      const before = sampleSheet.value;
      sampleSheet.replaceChildren(...sheets.map(([n, table]) => el("option", { value: n, textContent: `${n} ${table ? tx("[テーブル]") : tx("[シート]")}` })));
      if (sheets.some(([n]) => n === before)) sampleSheet.value = before;
      // 一覧を読んでいる間に、ほかの欄が変わっていたら、今の欄でやり直す
      if (mine !== seq) return update();
    }
    sampleSheet.hidden = sheets.length === 0;
    sampleCount.textContent = path && !unreadable ? `${tx("シート・テーブル数:")} ${sheets.length}` : "";
    const ready = name.value.trim() !== "" && path !== "";
    const taken = !edit && used.some((u) => u.toLowerCase() === name.value.trim().toLowerCase());
    nameNote.textContent = taken ? tx("既にこのライブラリ名は使用されています。") : nameHint;
    nameNote.classList.toggle("bad", taken);
    const found = unreadable ? unreadable : !taken && ready ? await problemOf(statement()) : "";
    if (mine !== seq) return;
    problem.textContent = found;
    ok.disabled = !ready || taken || found !== "";
    if (!path) return say(tx("Excel のファイルを選ぶと、中身の見た目が、ここに出ます"));
    if (unreadable) return say("");
    if (!sampleSheet.value) return say(tx("名前の形に合うシート・テーブルが、ありません"));
    // 読み直すのは、ファイルか、選んだシート・テーブルが変わったときだけ。読み始める行は、行の色を変えるだけ
    const key = JSON.stringify([path, sampleSheet.value]);
    if (key !== shownKey) {
      try {
        const [table, first, rows] = await invoke<[boolean, number, SampleRow[]]>("excel_sample", { folder, path, name: sampleSheet.value });
        if (mine !== seq) return;
        [shown, shownKey] = [{ table, first, rows }, key];
      } catch (e) {
        if (mine === seq) say(String(e), true);
        return;
      }
    }
    draw();
  }
  dialog.addEventListener("input", update);
  dialog.addEventListener("change", update);
  pick.addEventListener("click", async () => {
    const picked = await invoke<string | null>("pick_excel", { folder }).catch(() => null);
    if (picked === null) return;
    file.value = picked;
    fillName();
    update();
  });

  return new Promise((resolve) => {
    let made: string | null = null;
    ok.addEventListener("click", () => {
      made = statement();
      dialog.close();
    });
    cancel.addEventListener("click", () => dialog.close());
    dialog.addEventListener("close", () => {
      dialog.remove();
      resolve(made);
    });
    document.body.append(dialog);
    dialog.showModal();
    update();
    file.focus();
  });
}

/** 名前の欄: 場所（ファイルかフォルダ）が決まったら、その名前（拡張子なし。空白・記号は _）を入れる。
 * 手で書き換えた名前は、変えない（空か、前に自動で入れた名前のときだけ入れ直す） */
function nameFiller(place: HTMLInputElement, name: HTMLInputElement, dropExtension: boolean): () => void {
  let filled = "";
  return () => {
    const last = place.value.trim().replace(/\\/g, "/").replace(/\/+$/, "").split("/").pop() ?? "";
    const made = (dropExtension ? last.replace(/\.[^.]*$/, "") : last).replace(/[^\p{L}\p{N}_]/gu, "_");
    if (made && (name.value === "" || name.value === filled)) {
      name.value = made;
      filled = made;
    }
  };
}


/** CSV のライブラリの設定のウインドウ。「追加」を押したら、ライブラリの文を返す（やめたら null）。
 * folder は相対パスの基準（ROOT）。used は、もう使われているライブラリの名前 */
export function askCsvLibrary(folder: string, used: string[], edit?: Editing): Promise<string | null> {
  const name = el("input", { type: "text", placeholder: tx("例: 取込") });
  const place = el("input", { type: "text", placeholder: tx("例: データ/csv") });
  const pick = el("button", { type: "button", textContent: tx("選択…") });
  const delimiter = el("select", {}, el("option", { value: ",", textContent: tx("カンマ") }), el("option", { value: "tab", textContent: tx("タブ") }), el("option", { value: ";", textContent: tx("セミコロン") }), el("option", { value: "other", textContent: tx("そのほか…") }));
  const otherDelimiter = el("input", { type: "text", maxLength: 1, className: "one", placeholder: "|" });
  otherDelimiter.hidden = true;
  const header = el("input", { type: "checkbox", checked: true });
  const start = el("input", { type: "number", min: "1", value: "1" });
  const quote = el("select", {}, el("option", { value: '"', textContent: tx('二重引用符 "') }), el("option", { value: "'", textContent: tx("一重引用符 '") }));
  const parser = el("select", {}, el("option", { value: "text", textContent: tx("どの列も文字列") }), el("option", { value: "auto", textContent: tx("型を推測する（parser=auto）") }), el("option", { value: "self", textContent: tx("1 行を丸ごと 1 つの文字列（parser=self）") }));
  const nulls = el("input", { type: "text", placeholder: tx("例: -") });
  // ワイルドカード（filter=）。足すとき: [ファイル名の頭] *. [拡張子]（「*.」は固定）。
  // プロパティから開いたとき: [ファイル名の形] . [拡張子]（文に書いてあるとおり。例: sky* と csv）。空なら *.csv
  const filterName = el("input", { type: "text", className: "filter-name", value: "*", placeholder: "*" });
  const filterExt = el("input", { type: "text", placeholder: "csv", className: "filter-ext" });
  /** データセットにするファイルの拡張子（空なら csv。頭の「.」は外す） */
  const extension = () => filterExt.value.trim().replace(/^\./, "") || "csv";
  // 右のペイン: フォルダの中の CSV を、一覧から選ぶ（選んだ CSV を、今のオプションで読んで見せる）。横に、CSV の数
  const sampleFile = el("select", {});
  const sampleCount = el("span", { className: "count" });
  sampleFile.addEventListener("change", () => (current = sampleFile.value));
  let current = ""; // 見せている CSV の名前（拡張子なし）
  const sample = el("div", { className: "sample" });
  const preview = el("pre", { className: "preview" });
  const problem = el("span", { className: "problem" });
  const ok = el("button", { type: "button", textContent: edit ? tx("設定を更新") : tx("追加") });
  const cancel = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  const nameHint = tx("スクリプトでは「名前.CSV の名前」で使います");
  const nameField = field(tx("ライブラリ名"), name, nameHint);
  const nameNote = nameField.querySelector<HTMLElement>(".hint")!;
  const dialog = el(
    "dialog",
    { className: "lookup vds libdef wide" },
    el("h2", {}, tx("CSVファイルのインポート設定")),
    el(
      "div",
      { className: "panes" },
      el(
        "div",
        { className: "left" },
        field(tx("インポートフォルダ"), el("div", { className: "file" }, place, pick), tx("「選択…」で CSV を選ぶと、そのフォルダが入ります")),
        field(tx("ワイルドカード"), el("div", { className: "choices filter" }, filterName, ".", filterExt), tx("例: 売上_* と txt（filter=。* と csv なら、全部の CSV）")),
        field(tx("区切り文字"), el("div", { className: "choices" }, delimiter, otherDelimiter)),
        field(tx("読み始める行"), el("div", { className: "choices" }, start, el("label", {}, header, tx(" ヘッダーあり")))),
        field(tx("引用符"), quote),
        field(tx("型の設定"), parser),
        field(tx("NULL文字指定"), nulls, tx("空の欄のほかに、NULL として読む文字（null=）")),
        nameField,
      ),
      el("div", { className: "right" }, el("div", { className: "sample-head" }, el("span", { className: "legend" }, el("i", { className: "head" }), tx("ヘッダー行"), el("i", { className: "skip" }), tx("スキップ行")), sampleCount, sampleFile), sample),
    ),
    el("div", { className: "made" }, tx("エディタに差し込む文"), preview),
    el("div", { className: "foot" }, problem, ok),
    cancel,
  );

  /** 今の欄のオプション（名前, 値）。省略時と同じものは入れない */
  const options = (): [string, string][] => {
    const out: [string, string][] = [];
    if (parser.value !== "text") out.push(["parser", parser.value]);
    const d = delimiter.value === "other" ? otherDelimiter.value : delimiter.value;
    if (d !== "," && d !== "" && parser.value !== "self") out.push(["delimiter", d]);
    if (!header.checked && parser.value !== "self") out.push(["header", "no"]);
    if (start.value.trim() && start.value.trim() !== "1") out.push(["start", start.value.trim()]);
    if (quote.value !== '"' && parser.value !== "self") out.push(["quote", quote.value]);
    if (nulls.value) out.push(["null", nulls.value]);
    const made = `${filterName.value.trim() || "*"}.${extension()}`;
    if (made.toLowerCase() !== "*.csv") out.push(["filter", made]);
    return out;
  };
  /** 今の欄から作る、ライブラリの文 */
  const statement = () => {
    const words = options().map(([k, v]) => `${k}=${/^[A-Za-z0-9]+$/.test(v) ? v : quoted(v)}`);
    return ["CSV", name.value.trim() || tx("名前"), quoted(place.value.trim().replace(/\\/g, "/") || tx("フォルダ")), ...words].join(" ") + ";";
  };
  const fillName = nameFiller(place, name, false);
  place.addEventListener("input", fillName);
  if (edit) {
    const option = (k: string) => edit.options.find(([name]) => name === k)?.[1];
    [name.value, name.disabled, place.value] = [edit.name, true, edit.path];
    const p = option("parser")?.toLowerCase();
    parser.value = p === "auto" || p === "self" ? p : "text";
    const d = option("delimiter") ?? ",";
    delimiter.value = d.toLowerCase() === "tab" ? "tab" : d === "," || d === ";" ? d : "other";
    if (delimiter.value === "other") otherDelimiter.value = d;
    header.checked = option("header")?.toLowerCase() !== "no";
    start.value = option("start") ?? "1";
    quote.value = option("quote") === "'" ? "'" : '"';
    nulls.value = option("null") ?? "";
    // filter='名前の形.拡張子' を、書いてあるとおりに、2 つの欄に分ける
    const f = /^(.*)\.([^.]*)$/.exec(option("filter") ?? "");
    if (f) [filterName.value, filterExt.value] = [f[1], f[2]];
  }

  /** 表の中身（CSV の先頭の行）と、それを読んだときの条件（ファイル・区切り・引用符）。条件が同じ間は、読み直さない */
  let shown: SampleRow[] = [];
  let shownKey: string | null = null;
  /** 表を描く: 先頭の行を、ただの表で。読み始める行より上は「飛ばす行」、見出しの行は「列の名前」の色にする（読み直さない） */
  const draw = () => {
    const from = Math.max(1, Number(start.value.trim()) || 1);
    const titled = header.checked && parser.value !== "self";
    const head = titled ? shown.find(([line]) => line >= from)?.[0] : undefined;
    const body = el("tbody");
    // 1 行目（#）: ヘッダーなしのときの、既定の列の名前（列1・列2…。1 行を丸ごと読むときは line）。ヘッダーなしなら、ここが列の名前
    const width = Math.max(0, ...shown.filter(([line]) => line >= from).map(([, cells]) => cells.length));
    const defaults = parser.value === "self" ? ["line"] : Array.from({ length: width }, (_, i) => `列${i + 1}`);
    if (shown.length) body.append(el("tr", { className: titled ? "default" : "default head" }, el("th", { textContent: "#" }), ...defaults.map((v) => el("td", { textContent: v }))));
    for (const [line, cells] of shown) {
      const kind = line < from ? "skip" : line === head ? "head" : "";
      body.append(el("tr", { className: kind }, el("th", { textContent: String(line) }), ...cells.map((v) => el("td", { textContent: v }))));
    }
    sample.replaceChildren(el("table", {}, body));
    if (!shown.length) sample.append(el("div", { className: "hint", textContent: tx("行がありません") }));
  };
  const say = (text: string, bad = false) => sample.replaceChildren(el("div", { className: bad ? "hint bad" : "hint", textContent: text }));

  let seq = 0; // 古い答えが後から届いても使わないための番号
  let listed: string | null = null; // CSV の一覧を出してあるフォルダ
  let unreadable = ""; // そのフォルダを開けなかった理由（開ければ空）
  let files: string[] = []; // フォルダの中の CSV の名前（拡張子なし）
  let wanted = ""; // 「選択…」で選んだ CSV の名前（一覧を読んだら、それを選ぶ）
  async function update() {
    const mine = ++seq;
    otherDelimiter.hidden = delimiter.value !== "other";
    preview.textContent = statement();
    const path = place.value.trim();
    const only = options().filter(([k]) => k === "filter");
    const listKey = JSON.stringify([path, only]);
    // フォルダ（と絞り込み）が決まったら、中の CSV の名前を並べる（最初の 1 つを、見た目の表に出す）
    if (listKey !== listed) {
      listed = listKey;
      unreadable = "";
      files = [];
      if (path) {
        const found = await invoke<string[]>("csv_files", { folder, path, options: only }).catch((e) => String(e));
        if (listed !== listKey) return;
        if (typeof found === "string") unreadable = found;
        else files = found;
      }
      // 「選択…」で選んだ CSV があれば、それ。無ければ、最初の CSV
      current = files.find((f) => f.toLowerCase() === wanted.toLowerCase()) ?? files[0] ?? "";
      wanted = "";
      sampleFile.replaceChildren(...files.map((f) => el("option", { value: f, textContent: `${f}.${extension()}` })));
      sampleFile.value = current;
      // 一覧を読んでいる間に、ほかの欄が変わっていたら、今の欄でやり直す（古いほうは、表を描かずに終わるので）
      if (mine !== seq) return update();
    }
    sampleFile.hidden = files.length === 0;
    sampleCount.textContent = path && !unreadable ? `${tx("フォルダ内のCSV数:")} ${files.length}` : "";
    const ready = name.value.trim() !== "" && path !== "";
    const taken = !edit && used.some((u) => u.toLowerCase() === name.value.trim().toLowerCase());
    nameNote.textContent = taken ? tx("既にこのライブラリ名は使用されています。") : nameHint;
    nameNote.classList.toggle("bad", taken);
    const found = unreadable ? unreadable : !taken && ready ? await problemOf(statement()) : "";
    if (mine !== seq) return;
    problem.textContent = found;
    ok.disabled = !ready || taken || found !== "";
    // 見た目の表: 選んだ CSV を、今のオプションで読む
    if (!path) return say(tx("CSV を選ぶと、読んだ見た目が、ここに出ます"));
    if (unreadable) return say("");
    if (!current) return say(tx("このフォルダには、CSV（.csv）がありません"));
    // 読み直すのは、ファイル・区切り・引用符が変わったときだけ。読み始める行・見出しは、行の色を変えるだけ
    const split = options().filter(([k, v]) => k === "delimiter" || k === "quote" || k === "filter" || (k === "parser" && v === "self"));
    const key = JSON.stringify([path, current, split]);
    if (key !== shownKey) {
      try {
        const rows = await invoke<SampleRow[]>("csv_sample", { folder, path, file: current, options: split });
        if (mine !== seq) return;
        [shown, shownKey] = [rows, key];
      } catch (e) {
        if (mine === seq) say(String(e), true);
        return;
      }
    }
    draw();
  }
  dialog.addEventListener("input", update);
  dialog.addEventListener("change", update);
  pick.addEventListener("click", async () => {
    // CSV のファイルを 1 つ選ぶ: そのフォルダがライブラリの場所になり、一覧では選んだ CSV が選ばれる
    const picked = await invoke<[string, string, string] | null>("pick_csv", { folder }).catch(() => null);
    if (picked === null) return;
    [place.value, wanted] = picked;
    // .csv でないファイルを選んだら、絞り込みの拡張子の欄を、その拡張子にする（.csv なら、絞り込みが別の拡張子のときだけ消す）
    const ext = picked[2];
    if (ext && ext.toLowerCase() !== extension().toLowerCase()) filterExt.value = ext.toLowerCase() === "csv" ? "" : ext;
    listed = null; // 同じフォルダを選び直したときも、選んだ CSV に移る
    fillName();
    update();
  });

  return new Promise((resolve) => {
    let made: string | null = null;
    ok.addEventListener("click", () => {
      made = statement();
      dialog.close();
    });
    cancel.addEventListener("click", () => dialog.close());
    dialog.addEventListener("close", () => {
      dialog.remove();
      resolve(made);
    });
    document.body.append(dialog);
    dialog.showModal();
    update();
    place.focus();
  });
}

/** DB のライブラリ（ODBC）の設定のウインドウ。「追加」を押したら、ライブラリの文を返す（閉じたら null）。
 * つなぎ方は、DSN（この PC の ODBC データ ソース）・環境変数（env=）・接続の文字列 のどれか。
 * 右の表は、「接続」を押したときにだけ、DB につないで出す（欄を変えるたびには、つながない） */
export function askOdbcLibrary(folder: string, used: string[], edit?: Editing): Promise<string | null> {
  const name = el("input", { type: "text", placeholder: tx("例: 売上DB") });
  const method = el("select", {}, el("option", { value: "dsn", textContent: tx("データ ソース（DSN）") }), el("option", { value: "env", textContent: tx("環境変数（env=）") }), el("option", { value: "text", textContent: tx("接続の文字列") }));
  const dsn = el("select", {});
  const env = el("input", { type: "text", placeholder: tx("例: 売上DB_接続") });
  const text = el("input", { type: "text", placeholder: "Driver={…};Server=…;Database=…" });
  const schema = el("input", { type: "text", placeholder: tx("例: SALES") });
  const connect = el("button", { type: "button", textContent: tx("接続") });
  const sampleTable = el("select", {});
  const sampleCount = el("span", { className: "count" });
  const sample = el("div", { className: "sample" });
  const preview = el("pre", { className: "preview" });
  const problem = el("span", { className: "problem" });
  const ok = el("button", { type: "button", textContent: edit ? tx("設定を更新") : tx("追加") });
  const cancel = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  const nameHint = tx("スクリプトでは「名前.表の名前」で使います");
  const nameField = field(tx("ライブラリ名"), name, nameHint);
  const nameNote = nameField.querySelector<HTMLElement>(".hint")!;
  const dsnField = field(tx("データ ソース"), dsn, tx("Windows の「ODBC データ ソース」に作った接続先です"));
  const envField = field(tx("環境変数の名前"), env, tx("接続の文字列を入れた、環境変数の名前です"));
  const textField = field(tx("接続の文字列"), text, tx("パスワードは、ここに書かないでください（DSN か環境変数に置きます）"));
  const dialog = el(
    "dialog",
    { className: "lookup vds libdef wide" },
    el("h2", {}, tx("DB（ODBC）のインポート設定")),
    el(
      "div",
      { className: "panes" },
      el("div", { className: "left" }, field(tx("接続の方法"), method), dsnField, envField, textField, field(tx("スキーマ"), schema, tx("表の名前の前に付けるスキーマ（schema=）。無ければ空のまま")), nameField),
      el("div", { className: "right" }, el("div", { className: "sample-head" }, connect, sampleCount, sampleTable), sample),
    ),
    el("div", { className: "made" }, tx("エディタに差し込む文"), preview),
    el("div", { className: "foot" }, problem, ok),
    cancel,
  );

  // 文の名前: 足すときは ODBC（読むだけ）。プロパティから開いたときは、今の文の名前（ODBC・ODBC_A・ODBC_W）のまま
  const keyword = edit?.kind === "odbc-append" ? "ODBC_A" : edit?.kind === "odbc-write" ? "ODBC_W" : "ODBC";
  /** 今の欄の、つなぎ先（文に書く形）。決まっていなければ空 */
  const place = () => (method.value === "dsn" ? (dsn.value ? quoted(`DSN=${dsn.value}`) : "") : method.value === "env" ? (env.value.trim() ? `env=${quoted(env.value.trim())}` : "") : text.value.trim() ? quoted(text.value.trim()) : "");
  /** 今の欄から作る、ライブラリの文 */
  const statement = () => {
    const s = schema.value.trim();
    return [keyword, name.value.trim() || tx("名前"), place() || tx("'接続先'"), ...(s ? [`schema=${/^[A-Za-z0-9_]+$/.test(s) ? s : quoted(s)}`] : [])].join(" ") + ";";
  };
  // つなぎ先が決まったら、ライブラリ名に、その名前（DSN の名前・環境変数の名前。記号は _）を入れる（手で書き換えた名前は、変えない）
  let filled = "";
  const fillName = () => {
    const made = (method.value === "dsn" ? dsn.value : method.value === "env" ? env.value.trim() : "").replace(/[^\p{L}\p{N}_]/gu, "_");
    if (made && (name.value === "" || name.value === filled)) [name.value, filled] = [made, made];
  };

  /** 読んだ表（Rust 側の Table のうち、使うもの） */
  interface Rows {
    columns: string[];
    numeric: boolean[];
    rows: (string | null)[][];
  }
  const draw = (t: Rows) => {
    const body = el("tbody");
    body.append(el("tr", { className: "default head" }, el("th", { textContent: "#" }), ...t.columns.map((c) => el("td", { textContent: c }))));
    t.rows.forEach((row, i) => body.append(el("tr", {}, el("th", { textContent: String(i + 1) }), ...row.map((v, c) => el("td", { textContent: v ?? "", className: v === null ? "null" : t.numeric[c] ? "num" : "" })))));
    sample.replaceChildren(el("table", {}, body));
    if (!t.rows.length) sample.append(el("div", { className: "hint", textContent: tx("行がありません") }));
  };
  const say = (text: string, bad = false) => sample.replaceChildren(el("div", { className: bad ? "hint bad" : "hint", textContent: text }));

  let seq = 0; // 古い答えが後から届いても使わないための番号
  let connected: string | null = null; // つないで表を並べたときの、つなぎ先とスキーマ（欄が変わったら、つなぎ直すまで表は出さない）
  /** 確かめに使う文と、ライブラリの名前（名前の欄が空でも、つなげるように） */
  const probe = () => {
    const lib = name.value.trim() || "db";
    const s = schema.value.trim();
    return { lib, statement: `ODBC ${lib} ${place()}${s ? ` schema=${/^[A-Za-z0-9_]+$/.test(s) ? s : quoted(s)}` : ""};` };
  };
  const target = () => JSON.stringify([place(), schema.value.trim()]);
  async function update() {
    const mine = ++seq;
    dsnField.hidden = method.value !== "dsn";
    envField.hidden = method.value !== "env";
    textField.hidden = method.value !== "text";
    preview.textContent = statement();
    const ready = name.value.trim() !== "" && place() !== "";
    const taken = !edit && used.some((u) => u.toLowerCase() === name.value.trim().toLowerCase());
    nameNote.textContent = taken ? tx("既にこのライブラリ名は使用されています。") : nameHint;
    nameNote.classList.toggle("bad", taken);
    connect.disabled = place() === "";
    // つなぎ先を変えたら、前の表は消す
    if (connected !== target()) {
      connected = null;
      sampleTable.replaceChildren();
      sampleCount.textContent = "";
      say(tx("「接続」を押すと、DB につないで、表の一覧と、先頭の行が、ここに出ます"));
    }
    sampleTable.hidden = sampleTable.options.length === 0;
    const found = !taken && ready ? await problemOf(statement()) : "";
    if (mine !== seq) return;
    problem.textContent = found;
    ok.disabled = !ready || taken || found !== "";
  }
  /** 選んだ表の、先頭の行を出す */
  async function showTable() {
    const mine = ++seq;
    const { lib, statement } = probe();
    if (!sampleTable.value) return say(tx("表がありません"));
    say(tx("読んでいます…"));
    try {
      const t = await invoke<Rows>("library_sample", { statement, folder, dataset: `${lib}.${sampleTable.value}` });
      if (mine === seq) draw(t);
    } catch (e) {
      if (mine === seq) say(String(e), true);
    }
  }
  connect.addEventListener("click", async () => {
    const mine = ++seq;
    const at = target();
    const { lib, statement } = probe();
    say(tx("つないでいます…"));
    const found = await invoke<string[]>("library_tables", { statement, folder, library: lib }).catch((e) => String(e));
    if (mine !== seq || at !== target()) return;
    if (typeof found === "string") return say(found, true);
    connected = at;
    sampleTable.replaceChildren(...found.map((t) => el("option", { value: t, textContent: t })));
    sampleTable.hidden = found.length === 0;
    sampleCount.textContent = `${tx("表の数:")} ${found.length}`;
    showTable();
  });
  sampleTable.addEventListener("change", (e) => {
    e.stopPropagation();
    showTable();
  });
  for (const input of [method, dsn, env]) input.addEventListener("input", fillName);
  dialog.addEventListener("input", update);
  dialog.addEventListener("change", update);

  return new Promise((resolve) => {
    let made: string | null = null;
    ok.addEventListener("click", () => {
      made = statement();
      dialog.close();
    });
    cancel.addEventListener("click", () => dialog.close());
    dialog.addEventListener("close", () => {
      dialog.remove();
      resolve(made);
    });
    document.body.append(dialog);
    dialog.showModal();
    // この PC のデータ ソース（DSN）を並べてから、欄を入れる
    invoke<[string, string][]>("odbc_sources")
      .catch((): [string, string][] => [])
      .then((sources) => {
        dsn.replaceChildren(...sources.map(([n, driver]) => el("option", { value: n, textContent: `${n}（${driver}）` })));
        if (edit) {
          [name.value, name.disabled] = [edit.name, true];
          schema.value = edit.options.find(([k]) => k === "schema")?.[1] ?? "";
          const only = /^DSN=([^;]+);?$/i.exec(edit.path.trim());
          if (/^env=/i.test(edit.path)) [method.value, env.value] = ["env", edit.path.slice(4)];
          else if (only) {
            method.value = "dsn";
            // この PC に無いデータ ソースも、文に書いてあるとおりに出す
            if (!sources.some(([n]) => n === only[1])) dsn.append(el("option", { value: only[1], textContent: only[1] }));
            dsn.value = only[1];
          } else [method.value, text.value] = ["text", edit.path];
        } else if (!sources.length) method.value = "env";
        fillName();
        update();
      });
    update();
  });
}

/** Parquet のフォルダのライブラリ（LIB ／ LIB_A ／ LIB_W）の設定のウインドウ。「追加」を押したら、ライブラリの文を返す（閉じたら null）。
 * 右の表は、フォルダの中の Parquet の一覧と、選んだものの先頭の行 */
export function askParquetLibrary(folder: string, used: string[], edit?: Editing): Promise<string | null> {
  return askFolderLibrary(false, folder, used, edit);
}

/** HIVE のライブラリ（HIVE ／ HIVE_A ／ HIVE_W。HIVE 形式の Parquet のフォルダが、データセット）の設定のウインドウ。構成は Parquet と同じ */
export function askHiveLibrary(folder: string, used: string[], edit?: Editing): Promise<string | null> {
  return askFolderLibrary(true, folder, used, edit);
}

function askFolderLibrary(hive: boolean, folder: string, used: string[], edit?: Editing): Promise<string | null> {
  const word = hive ? "HIVE" : "LIB";
  const name = el("input", { type: "text", placeholder: tx("例: 売上") });
  const place = el("input", { type: "text", placeholder: tx("例: データ/売上") });
  const pick = el("button", { type: "button", textContent: tx("選択…") });
  const access = el("select", {}, el("option", { value: word, textContent: tx("読み取り専用（{0}）", word) }), el("option", { value: `${word}_A`, textContent: tx("行を足すことだけ（{0}）", `${word}_A`) }), el("option", { value: `${word}_W`, textContent: tx("書き込みできる（{0}）", `${word}_W`) }));
  const sampleFile = el("select", {});
  const sampleCount = el("span", { className: "count" });
  const sample = el("div", { className: "sample" });
  const preview = el("pre", { className: "preview" });
  const problem = el("span", { className: "problem" });
  const ok = el("button", { type: "button", textContent: edit ? tx("設定を更新") : tx("追加") });
  const cancel = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  const nameHint = tx("スクリプトでは「名前.データセットの名前」で使います");
  const nameField = field(tx("ライブラリ名"), name, nameHint);
  const nameNote = nameField.querySelector<HTMLElement>(".hint")!;
  const dialog = el(
    "dialog",
    { className: "lookup vds libdef wide" },
    el("h2", {}, hive ? tx("HIVEフォルダのインポート設定") : tx("Parquetフォルダのインポート設定")),
    el(
      "div",
      { className: "panes" },
      el(
        "div",
        { className: "left" },
        field(tx("インポートフォルダ"), el("div", { className: "file" }, place, pick), hive ? tx("この中のフォルダ（中が「列=値」のフォルダ）が、データセットになります") : tx("「選択…」で Parquet を選ぶと、そのフォルダが入ります")),
        field(tx("書き込み"), access, tx("OUTPUT などで書くライブラリは、書き込みできる（{0}）にします", `${word}_W`)),
        nameField,
      ),
      el("div", { className: "right" }, el("div", { className: "sample-head" }, el("span", { className: "legend" }, el("i", { className: "head" }), tx("ヘッダー行"), ...(hive ? [el("i", { className: "key" }), tx("パーティションキー")] : [])), sampleCount, sampleFile), sample),
    ),
    el("div", { className: "made" }, tx("エディタに差し込む文"), preview),
    el("div", { className: "foot" }, problem, ok),
    cancel,
  );
  const fillName = nameFiller(place, name, false);
  const statement = () => `${access.value} ${name.value.trim() || tx("名前")} ${quoted(place.value.trim() || tx("フォルダ"))};`;

  interface Rows {
    columns: string[];
    numeric: boolean[];
    rows: (string | null)[][];
  }
  // keys は、フォルダを分ける列（HIVE のパーティションキー）。その列は、色を変える
  const draw = (t: Rows, keys: string[] = []) => {
    const body = el("tbody");
    const key = t.columns.map((c) => keys.some((k) => k.toLowerCase() === c.toLowerCase()));
    body.append(el("tr", { className: "default head" }, el("th", { textContent: "#" }), ...t.columns.map((c, n) => el("td", { textContent: c, className: key[n] ? "key" : "" }))));
    t.rows.forEach((row, i) => body.append(el("tr", {}, el("th", { textContent: String(i + 1) }), ...row.map((v, c) => el("td", { textContent: v ?? "", className: [v === null ? "null" : t.numeric[c] ? "num" : "", key[c] ? "key" : ""].join(" ").trim() })))));
    sample.replaceChildren(el("table", {}, body));
    if (!t.rows.length) sample.append(el("div", { className: "hint", textContent: tx("行がありません") }));
  };
  const say = (text: string, bad = false) => sample.replaceChildren(el("div", { className: bad ? "hint bad" : "hint", textContent: text }));

  let seq = 0; // 古い答えが後から届いても使わないための番号
  let listed: string | null = null; // 一覧を出したフォルダ（変わったら、並べ直す）
  // 確かめに使う文（読むだけ。名前の欄が空でも、読めるように）
  const probe = () => `${word} yosegi_probe ${quoted(place.value.trim())};`;
  /** 選んだデータセットの、先頭の行を出す */
  let reading = 0; // 表の読み込みの番号（ほかの欄を変えても、読み込みは捨てない）
  async function showFile() {
    const mine = ++reading;
    if (!sampleFile.value) return;
    say(tx("読んでいます…"));
    try {
      const dataset = `yosegi_probe.${sampleFile.value}`;
      const t = await invoke<Rows>("library_sample", { statement: probe(), folder, dataset });
      const keys = hive ? await invoke<string[]>("hive_keys", { statement: probe(), folder, dataset }).catch((): string[] => []) : [];
      if (mine === reading) draw(t, keys);
    } catch (e) {
      if (mine === reading) say(String(e), true);
    }
  }
  async function update() {
    const mine = ++seq;
    preview.textContent = statement();
    const at = place.value.trim();
    const ready = name.value.trim() !== "" && at !== "";
    const taken = !edit && used.some((u) => u.toLowerCase() === name.value.trim().toLowerCase());
    nameNote.textContent = taken ? tx("既にこのライブラリ名は使用されています。") : nameHint;
    nameNote.classList.toggle("bad", taken);
    const found = !taken && ready ? await problemOf(statement()) : "";
    if (mine !== seq) return;
    problem.textContent = found;
    ok.disabled = !ready || taken || found !== "";
    if (listed === at) return;
    // フォルダが変わったら、一覧を並べ直す
    listed = at;
    reading++;
    sampleFile.replaceChildren();
    sampleFile.hidden = true;
    sampleCount.textContent = "";
    if (!at) return say(hive ? tx("フォルダを選ぶと、中のデータセットと、先頭の行が、ここに出ます") : tx("フォルダを選ぶと、中の Parquet と、先頭の行が、ここに出ます"));
    if (at.includes("://")) return say(tx("S3 の場所は、ここでは中身を出しません"));
    const names = await invoke<string[]>("library_tables", { statement: probe(), folder, library: "yosegi_probe" }).catch((e) => String(e));
    if (mine !== seq) return update();
    if (typeof names === "string") return say(names.includes("yosegi_probe") ? tx("このフォルダは、見つかりません") : names, true);
    sampleCount.textContent = `${hive ? tx("フォルダ内のデータセット数:") : tx("フォルダ内のParquet数:")} ${names.length}`;
    if (!names.length) return say(hive ? tx("このフォルダには、まだデータセットがありません") : tx("このフォルダには、まだ Parquet がありません"));
    sampleFile.replaceChildren(...names.map((n) => el("option", { value: n, textContent: n })));
    sampleFile.hidden = false;
    showFile();
  }
  sampleFile.addEventListener("change", (e) => {
    e.stopPropagation();
    showFile();
  });
  sampleFile.addEventListener("input", (e) => e.stopPropagation());
  place.addEventListener("input", fillName);
  pick.addEventListener("click", async () => {
    const picked = await invoke<string | null>(hive ? "pick_library_folder" : "pick_parquet", { folder }).catch(() => null);
    if (picked === null) return;
    place.value = picked;
    fillName();
    update();
  });
  dialog.addEventListener("input", update);
  dialog.addEventListener("change", update);

  return new Promise((resolve) => {
    let made: string | null = null;
    ok.addEventListener("click", () => {
      made = statement();
      dialog.close();
    });
    cancel.addEventListener("click", () => dialog.close());
    dialog.addEventListener("close", () => {
      dialog.remove();
      resolve(made);
    });
    document.body.append(dialog);
    dialog.showModal();
    if (edit) {
      [name.value, name.disabled, place.value] = [edit.name, true, edit.path];
      access.value = edit.kind?.endsWith("write") ? `${word}_W` : edit.kind?.endsWith("append") ? `${word}_A` : word;
    }
    update();
  });
}
