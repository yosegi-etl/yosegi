// 編集欄の上のタブ: 「エディタ」（スクリプト）・「フロー図」と、開いたデータセット（grid.ts）
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { count, createGrid, el, kindMark, shownName, type ResultTable } from "./grid";
import { copyName, showMenu } from "./vds";
import { showProperties } from "./properties";
import { sysIconOf } from "./tree";

interface DataTab {
  dataset: string;
  /** 版を選んで開いたタブなら、その版（リファレンス 17章） */
  version?: number;
  button: HTMLElement;
  pane: HTMLElement;
  /** 仮想データセットの引数（key= と rows=）を入れる欄 */
  params: HTMLElement;
  grid: ReturnType<typeof createGrid>;
  /** 表の上の 1 行に出す、データセットの名前 */
  head: HTMLElement;
  /** 全部の行の数（条件なしで読めたときに分かる。まだなら null） */
  rows: number | null;
}

/** bar にタブ、stack に中身を並べる。script は編集欄、flow はフローの図の欄。context は今のスクリプトと、相対パスの基準のフォルダ */
export function createTabs(bar: HTMLElement, stack: HTMLElement, script: HTMLElement, flow: HTMLElement, context: () => { source: string; folder: string }) {
  const tabs: DataTab[] = [];
  let active: DataTab | "flow" | null = null; // null ならスクリプト、"flow" ならフローの図
  const scriptButton = el("button", tx("エディタ"), "tab active");
  // 保存していない変更がある印: 名前の前に * を付けて「*エディタ」にする（印を出すのは、ここだけ）
  const unsavedMark = el("span", "*", "tab-unsaved");
  unsavedMark.hidden = true;
  scriptButton.prepend(tabIcon(SCRIPT_ICON), unsavedMark);
  scriptButton.addEventListener("click", () => activate(null));
  const flowButton = el("button", tx("フロー図"), "tab");
  flowButton.prepend(tabIcon(FLOW_ICON, 18));
  flowButton.title = tx("ステップと、読むデータ・書くデータのつながりの図。実行中は、今どこを処理しているかを出します");
  flowButton.addEventListener("click", () => activate("flow"));
  // いつもある 2 つのタブと、開いたデータセットのタブの間に、縦の線（分け目）を置く。データセットを開いていない間は出さない（CSS）
  const separator = el("span", "", "tab-separator");
  bar.append(scriptButton, flowButton, separator);

  function activate(tab: DataTab | "flow" | null) {
    active = tab;
    scriptButton.classList.toggle("active", !tab);
    flowButton.classList.toggle("active", tab === "flow");
    script.hidden = tab !== null;
    flow.hidden = tab !== "flow";
    for (const t of tabs) {
      t.button.classList.toggle("active", t === tab);
      t.pane.hidden = t !== tab;
    }
    if (tab && tab !== "flow") {
      tab.button.scrollIntoView({ block: "nearest", inline: "nearest" });
      tab.grid.opened();
    }
  }

  function close(tab: DataTab) {
    const i = tabs.indexOf(tab);
    if (i < 0) return;
    tabs.splice(i, 1);
    tab.grid.close();
    tab.button.remove();
    tab.pane.remove();
    if (active === tab) activate(tabs[i] ?? tabs[i - 1] ?? null);
  }

  const api = {
    /** データセット（lib.member）を開く。もう開いていれば、そのタブに移って読み直す。version があれば、その版の時点の姿（別のタブ） */
    open(dataset: string, version?: number) {
      const open = (d: string, v?: number) => api.open(d, v);
      let tab = tabs.find((t) => t.dataset.toLowerCase() === dataset.toLowerCase() && t.version === version);
      if (!tab) {
        const button = el("div", "", "tab data-tab");
        // システム仮想データセットは、sys.for のように、書くときの名前のまま出す。前に、区分（日付・時刻、データ、…）の印を付ける
        const isSys = dataset.toLowerCase().startsWith("sys.");
        const name = isSys ? dataset : shownName(dataset);
        const text = version === undefined ? name : tx(`{0}（版 {1}）`, name, version);
        const label = el("button", text, "tab-name");
        label.title = dataset;
        if (isSys) sysIconOf(dataset).then((svg) => label.prepend(tabIcon(svg)));
        const x = el("button", "×", "tab-close");
        x.title = tx("閉じる");
        button.append(label, x);
        const pane = el("div", "", "data-pane");
        // 上に、仮想データセットの引数の欄（ふつうのデータセットでは出さない）。下に表
        const params = el("div", "", "virtual-params");
        params.hidden = true;
        const inner = el("div", "", "result-grid");
        pane.append(params, inner);
        // 表の上の 1 行は「出力」のタブと同じ形: データセットの名前 | フィルタ［条件の欄］［解除］| 出している行数 / 全部の行数
        const head = el("b", text, "result-name");
        head.title = dataset;
        const tail = el("span", "", "result-rows");
        const brief = (n: number) => (made.rows === null ? tx(`{0} 行`, count(n)) : tx(`{0} 行 / {1} 行`, count(n), count(made.rows)));
        const made: DataTab = { dataset, version, button, pane, params, head, rows: null, grid: createGrid(inner, () => active === made, { head, tail, brief }) };
        tab = made;
        label.addEventListener("click", () => activate(made));
        x.addEventListener("click", () => close(made));
        button.addEventListener("auxclick", (e) => e.button === 1 && close(made)); // 中ボタン
        button.addEventListener("contextmenu", (e) => {
          e.preventDefault();
          showMenu(e.clientX, e.clientY, [
            copyName(dataset, true),
            [tx("プロパティ…"), () => showProperties(dataset, context(), open)],
            [tx("閉じる"), () => close(made)],
          ]);
        });
        tabs.push(made);
        bar.append(button);
        stack.append(pane);
      }
      activate(tab);
      // 場所は、開いたときの LIB で決める（後でスクリプトを書き換えても、同じものを見る）
      const from = context();
      // 読めたら、タブの名前の前に種類の印を出す（Parquet は寄せ木の絵）
      const label = tab.button.querySelector(".tab-name")!;
      const text = label.textContent ?? "";
      const mark = () => [...label.querySelectorAll(".tab-icon")]; // sys の区分の印は、残す
      const opened = tab;
      const plain = () =>
        opened.grid.show(async (condition) => {
          const table = await invoke<ResultTable>("view_dataset", { ...from, dataset, version: version ?? null, condition });
          label.replaceChildren(...mark(), ...kindMark(table.kind), text);
          opened.head.replaceChildren(...kindMark(table.kind), text);
          if (!condition && table.complete) opened.rows = table.total_rows;
          return table;
        }, opened.grid.condition());
      // もう引数の欄を出してあれば、同じ値で読み直す
      if (!opened.params.hidden) {
        opened.grid.reload();
        return;
      }
      // 仮想データセット（sys.* と .vds）は、引数（key=）と行数（rows=）を入れてから、裏で動かして中身を出す
      invoke<VirtualInfo | null>("virtual_info", { ...from, dataset })
        .catch(() => null)
        .then((info) => (info && version === undefined ? virtualForm(opened, info, from) : plain()));
    },
    /** スクリプトに戻る */
    showScript: () => activate(null),
    /** 「エディタ」のタブに、保存していない変更がある印を出す・消す */
    markUnsaved(unsaved: boolean) {
      unsavedMark.hidden = !unsaved;
      scriptButton.title = unsaved ? tx("保存していない変更があります（Ctrl+S で保存）") : "";
    },
    /** フローの図を出す */
    showFlow: () => activate("flow"),
    /** 実行が終わった: 開いているデータセットを読み直す */
    reload: () => tabs.forEach((t) => t.grid.reload()),
    /** バインド変数（bind.名前）のタブだけ、中身を読み直す */
    reloadBinds: () => tabs.forEach((t) => t.dataset.toLowerCase().startsWith("bind.") && t.grid.reload()),
  };
  return api;
}

/** 仮想データセットの、中身を見るときに入れる引数（Rust 側の VirtualInfo） */
interface VirtualInfo {
  /** key= の引数（名前, 型の名前, 省略できないか） */
  args: [string, string, boolean][];
  /** 行の数が決まっているか（rows= が要らないか） */
  finite: boolean;
  /** keep= で返す行が変わるもの（sys.for・sys.dfor）は、keep の欄に初めに入れておく名前。ほかは null（欄を出さない） */
  keep: string | null;
  /** keep の欄に書ける名前が決まっているもの（日付・時刻の細かさの列）は、その並び（一覧から選ぶ欄にする）。ほかは空 */
  choices: string[];
}

/** 引数の欄に最初に入れておく値（型の名前ごと）。日付と日時は、カレンダーで選ぶ欄の値の形（今日）。文字列は、囲みの ' を付けずに入れてもらう */
function initialValue(type: string): string {
  const d = new Date();
  const today = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
  return type === "日付" ? today : type === "日時" ? `${today}T00:00:00` : type === "整数" || type === "実数" ? "1" : "";
}

/** 引数の欄の値を、スクリプトの式にする。文字列の引数は、' で囲む（もう囲んであれば、そのまま） */
function keyExpression(type: string, value: string): string {
  const v = value.trim();
  // 日付と日時は、カレンダーで選ぶ欄の値（2026-12-24 ／ 2026-12-24T09:30:00）を、スクリプトの定数にする
  if (type === "日付") return v ? `'${v}'d` : "";
  if (type === "日時") return v ? `'${v.replace("T", " ")}${v.length === 16 ? ":00" : ""}'dt` : "";
  if (type !== "文字列" || !v || /^(['"]).*\1$/.test(v)) return v;
  return v.includes("'") ? `"${v}"` : `'${v}'`;
}

/** 仮想データセットのタブ: 引数（key=）と行数（rows=）の欄を出して、欄の値を変えると、裏で動かした結果を表に出す */
async function virtualForm(tab: DataTab, info: VirtualInfo, from: { source: string; folder: string; args?: string }) {
  // パスを受け取るもの（sys.dir・sys.file）は、初めに今のルートフォルダ（ROOT の文があれば、そのフォルダ）を入れておく。
  // sys.file は、続けてファイルの名前を書けるように、区切りを付けておく
  const name = tab.dataset.toLowerCase();
  const isFile = name === "sys.file";
  let path = "";
  if (isFile || name === "sys.dir") {
    const root = (await invoke<string | null>("script_root", { source: from.source, folder: from.folder }).catch(() => null)) ?? from.folder.trim();
    path = isFile && root && !/[\\/]$/.test(root) ? root + (root.includes("\\") ? "\\" : "/") : root;
  }
  const inputs = info.args.map(([name, type, required]) => {
    const input = el("input");
    // 日付と日時は、カレンダーで選ぶ欄にする（日時は秒まで）
    if (type === "日付") input.type = "date";
    if (type === "日時") {
      input.type = "datetime-local";
      input.step = "1";
    }
    input.value = type === "文字列" && path ? path : initialValue(type);
    input.spellcheck = false;
    input.placeholder = type === "文字列" ? tx("文字をそのまま（' は要りません）") : required ? tx("式（例: 1 や '2026-01-31'd）") : tx("空ならデフォルト値");
    input.title = tx(`key= の引数「{0}」に渡す値（{1}{2}）`, name, type, required ? "" : tx("。空ならデフォルト値"));
    // キーの名前（スクリプトで key=(受付日 -> 基準日) と書くときの、左の変数の名前）。表では、この名前の列の横に、仮想データセットの列が並ぶ
    const key = el("input");
    key.className = "key-name";
    // 初めは空にして、好きな名前を書ける所だと分かるように [任意変数] と薄く出す（空のままなら、引数の名前を使う）
    key.spellcheck = false;
    key.placeholder = tx("[任意変数]");
    key.title = tx(`キーの名前（表の列の名前になります）。スクリプトでは key=(キーの名前 -> {0}) と書きます。空なら「{1}」`, name, name);
    // スクリプトの key=(値 -> 名前) と同じ並び: 値、->、名前
    const label = el("label", "", "pair");
    label.append(input, el("span", "->", "arrow"), key);
    return { type, key, input, label };
  });
  const rows = el("input");
  rows.type = "number";
  rows.min = "0";
  rows.value = info.finite ? "" : "100";
  rows.placeholder = info.finite ? tx("全部") : "";
  rows.title = info.finite ? tx("rows=（空なら全部の行）") : tx("rows=（作る行の数。この仮想データセットは、行数を決めるまで行を作り続けます）");
  const rowsLabel = el("label", "rows");
  rowsLabel.className = "rows";
  rowsLabel.append(rows);
  // where も、key・rows と同じ並びの1つ（スクリプトの key= where= rows= と同じ順）。変えると、全部に合う行を出す
  const where = el("input");
  where.spellcheck = false;
  where.placeholder = tx("例: weekday(日付) = 2");
  where.title = tx("where=（スクリプトと同じ動き: 条件に合う行を、rows の数だけ受け取ります）。空なら絞りません");
  const whereLabel = el("label", "where");
  whereLabel.className = "cond";
  whereLabel.append(where);
  // keep: 列の名前を自由に決められるもの（sys.for）だけ。入れた名前が、そのまま列になる（空なら i）
  // 書ける名前が決まっているもの（日付・時刻の細かさの列）は、一覧から選ぶ
  const keep = info.choices.length ? el("select") : el("input");
  if (keep instanceof HTMLSelectElement) {
    for (const c of info.choices) keep.append(new Option(c, c));
  } else {
    keep.className = "key-name";
    keep.spellcheck = false;
    keep.placeholder = info.keep ?? "";
  }
  keep.value = info.keep ?? "";
  keep.title = tab.dataset.toLowerCase() === "sys.for" ? tx("keep=（列の名前。好きな名前を書けます。空白で区切って、いくつでも。空なら i）") : tx("keep=（細かさの列を 1 つ選びます）。値は、その区切りの始め（月 なら、月の 1 日）");
  const keepLabel = el("label", "keep");
  keepLabel.append(keep);
  // 上の段は、このデータセットが自分で受け取るもの（key・keep の名前。利用者の指定で、key が先）。下の段は、どの仮想データセットにも共通のもの（where・rows）
  const own = el("div", "", "virtual-line");
  if (info.args.length) own.append(el("span", "key", "head"), ...inputs.map((i) => i.label));
  if (info.keep !== null) own.append(keepLabel);
  const common = el("div", "", "virtual-line");
  common.append(whereLabel, rowsLabel);
  const form = el("form", "", "virtual-key");
  if (own.childElementCount) form.append(own);
  form.append(common);
  tab.params.append(form);
  tab.grid.hideWhere();
  tab.params.hidden = false;
  const read = () =>
    tab.grid.show(
      (condition) =>
        invoke<ResultTable>("view_virtual", {
          ...from,
          dataset: tab.dataset,
          keys: inputs.map((i) => [i.key.value.trim(), keyExpression(i.type, i.input.value)]),
          rows: rows.value.trim() === "" ? null : Math.max(0, Math.floor(Number(rows.value))),
          condition,
          keep: info.keep !== null ? keep.value.trim() : null,
        }),
      where.value.trim(),
    );
  // 欄の値を変えたら、出し直す（一覧・カレンダーは選んだとき、文字の欄は Enter か、ほかの欄に移ったとき。「表示」のボタンは無い）。
  // Enter は、値を変えていなくても出し直す（今の中身を読み直す）。「変えた」と重なるので、1 回にまとめる
  let asked = false;
  const request = () => {
    if (asked) return;
    asked = true;
    setTimeout(() => {
      asked = false;
      read();
    });
  };
  form.addEventListener("submit", (e) => {
    e.preventDefault();
    request();
  });
  form.addEventListener("change", request);
  form.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.isComposing) request();
  });
  // 入れるものが無い（引数が無く、行の数も決まっている）か、省略できない引数が全部うまっていれば、すぐに出す
  // sys.file は、ファイルの名前を書いてもらってから出す（初めに入っているのは、フォルダまで）
  if (isFile && path) {
    inputs[0]?.input.focus();
    inputs[0]?.input.setSelectionRange(path.length, path.length);
  } else if (inputs.every((i) => i.input.value.trim() !== "" || !info.args[inputs.indexOf(i)][2])) read();
  else inputs.find((i) => !i.input.value.trim())?.input.focus();
}

/** 「エディタ」のタブの印: 藤色の枠の中に、字下げしたコードの行（文の頭は濃い藤色、中の文は薄い藤色と青緑） */
const SCRIPT_ICON =
  '<rect x="1.5" y="2" width="13" height="12" rx="2" fill="#f3f0fa" stroke="#4d4275"/>' +
  '<path d="M4 5.4h3.2" stroke="#4d4275" stroke-width="1.5" stroke-linecap="round"/>' +
  '<path d="M5.8 8h5.4" stroke="#b3a3dc" stroke-width="1.5" stroke-linecap="round"/>' +
  '<path d="M5.8 10.6h3.4" stroke="#5f8fa0" stroke-width="1.5" stroke-linecap="round"/>';

/** 「フロー図」のタブの印: データの箱（緑）と、ステップの箱（藤色）が、斜めに重なっている。フロー図の箱と同じ色 */
const FLOW_ICON =
  '<rect x="1.5" y="2" width="9.5" height="7.5" rx="1.2" fill="#f3f7ee" stroke="#6c9a4c"/>' +
  '<rect x="5" y="6.5" width="9.5" height="7.5" rx="1.8" fill="#f6f3fc" stroke="#8a70c0"/>';

function tabIcon(svg: string, size = 15): HTMLElement {
  const e = document.createElement("span");
  e.className = "tab-icon";
  e.style.width = e.style.height = `${size}px`;
  e.style.verticalAlign = `${-3 - (size - 15) / 2}px`;
  e.innerHTML = `<svg viewBox="0 0 16 16" width="${size}" height="${size}" aria-hidden="true">${svg}</svg>`;
  return e;
}
