// 編集欄の上の「フロー図」のタブ: スクリプトのステップと、読むデータセット・書くデータセットのつながりを、上から下への図にする。
// 図の元は Rust 側（etl_engine::language::flow）が、スクリプトを読むだけで作る。
// 実行中は、ステップの状態・今している作業（参照データの表を作っている／入力の行を処理している）・書いた行数を重ねる。
// 今の作業位置は、枠を太くする: 表を作っている間はそのデータセット、行を処理している間はステップ
import { tx } from "./i18n";
import { isCsvFile, PARQUET_ICON, shownName } from "./grid";
import { ENV_ICON, FOLDER_ICON, isBuiltin, sysKindNow } from "./tree";

/** Rust 側の flow_script が返すステップ（ui/src-tauri/src/lib.rs の FlowStep） */
export interface FlowStep {
  number: number;
  line: number;
  /** (名前, stream / lookup / foreach, 行) */
  reads: [string, string, number][];
  /** (名前, 行, 集計か) */
  writes: [string, number, boolean][];
  live: boolean;
  broken: boolean;
  /** 行を足すステップ（APPEND データセット;）なら、足す先 */
  append: string | null;
}

/** 実行中のステップの知らせ（ui/src-tauri/src/lib.rs の Progress） */
export interface Progress {
  step: number;
  state: "start" | "work" | "done";
  written: [string, number][];
  /** 実行中の、今している作業（ui/src-tauri/src/lib.rs の WorkReply） */
  work: Work | null;
  /** このステップでの、データセット型のバインド変数の箱: (図の箱の名前, 実際のデータセット名) */
  aliases: [string, string][];
}

interface Work {
  /** 今、参照データの表を作っているデータセット（入力の行を処理しているなら null） */
  table: string | null;
  how: string | null;
  table_rows: number;
  table_bytes: number;
  /** その表が使ってよいメモリ（バイト）と、収まらずディスクに置くことになったか */
  table_budget: number;
  table_spilled: boolean;
  /** 作り終えた表: (データセット名, 行数, 大きさの見積もり, 使ってよいメモリ, ディスクに置いたか) */
  tables: [string, number, number, number, boolean][];
  rows: boolean;
  input_rows: number;
  /** 入力の全体の行数（分からなければ null） */
  input_total: number | null;
  /** 書き出している途中の OUTPUT: (出力先, 書いた行数) */
  outputs: [string, number][];
  /** 集計している途中の GROUPBY: (出力先, メモリにあるグループの数, 大きさの見積もり, 使ってよいメモリ, ディスクに書き出したか) */
  groups: [string, number, number, number, boolean][];
  /** RECALL の表: (メモリにあるキーの数, 大きさの見積もり, 使ってよいメモリ, ディスクに書き出したか)。無ければ null */
  recall: [number, number, number, boolean] | null;
}

/** バイト数を、読みやすい大きさにする */
function size(bytes: number): string {
  if (bytes >= 1024 ** 3) return `${(bytes / 1024 ** 3).toFixed(1)} GB`;
  if (bytes >= 1024 ** 2) return `${(bytes / 1024 ** 2).toFixed(bytes >= 10 * 1024 ** 2 ? 0 : 1)} MB`;
  if (bytes >= 1024) return `${Math.round(bytes / 1024)} KB`;
  return `${bytes} B`;
}

type State = "waiting" | "running" | "done" | "error" | "stopped";
const STATE_LABEL: Record<State, string> = { waiting: tx("待ち"), running: tx("実行中"), done: tx("完了"), error: tx("エラー"), stopped: tx("停止") };

const SVG = "http://www.w3.org/2000/svg";
function svg<K extends keyof SVGElementTagNameMap>(tag: K, attrs: Record<string, string | number> = {}, text = ""): SVGElementTagNameMap[K] {
  const e = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, String(v));
  if (text) e.textContent = text;
  return e;
}

// 箱の大きさと、すき間（縦3本: 左に永続データセット（ライブラリのデータ）、まん中にステップ、右に作業データセット（work））
// 箱の幅と列の間は、欄の幅に合わせて広げる（draw で決める。これは、いちばん狭いときの値）
let W = 250;
const H = 72; // 名前 ＋ 2行（それぞれ横棒つき）が入る高さ
let GAP_X = 90; // 列の間（線を通す）
const GAP_Y = 10; // 同じ列の箱の間
const STEP_GAP = 18; // ステップとステップの間に足すすき間
const PAD = 16;
const HEAD = 29; // 列の見出しの高さ（見出しは、横長の丸で囲む）
const GROUP_TOP = 22; // ライブラリの枠の、名前を書く分（枠の上の辺は、箱の 18 上）
const GROUP_SIDE = 8; // ライブラリの枠が、箱から左右にはみ出す幅

/** 長い名前は、箱に収まるように途中を省く（全角は2文字分） */
function fit(text: string, max = 22): string {
  let width = 0;
  let out = "";
  for (const c of text) {
    width += c.charCodeAt(0) < 128 ? 1 : 2;
    if (width > max) return out + "…";
    out += c;
  }
  return out;
}

/** 参照データの表のメモリ（統計のタブと同じ見せ方: 使ってよい量に対する横棒。青 = 余裕、黄 = 近い、赤 = 超えてディスクに置いた） */
interface Memory {
  rows: number;
  bytes: number;
  budget: number;
  spilled: boolean;
}
/** 使ってよい量のこの割合から「近い」と知らせる（src/report.rs の WARN と同じ） */
const WARN = 0.7;
const level = (m: Memory) => (m.spilled ? "over" : m.budget > 0 && m.bytes / m.budget >= WARN ? "near" : "safe");
const MEANING = {
  safe: tx("メモリの予算に、まだ余裕があります"),
  near: tx("メモリの予算に近づいています。データが増えると、ディスクに置くので遅くなります"),
  over: tx("メモリの予算を超えたので、ディスクに置いて引きます（結果は同じですが、遅くなります）"),
};
/** 「約 210 MB / 1.6 GB（13%）」。ディスクに置いたときは、その旨 */
function memoryText(m: Memory): string {
  if (m.spilled) return tx(`予算 {0} を超え、ディスクへ`, size(m.budget));
  if (!m.budget) return tx(`約 {0}`, size(m.bytes));
  const ratio = m.bytes / m.budget;
  return tx(`約 {0} / {1}（{2}）`, size(m.bytes), size(m.budget), ratio > 0 && ratio < 0.01 ? tx("1% 未満") : Math.round(ratio * 100) + "%");
}

export function createFlow(
  container: HTMLElement,
  actions: {
    /** ステップを押した: その行へ移る */
    jump: (line: number) => void;
    /** データセットをダブルクリックした: 中身を開く */
    open: (dataset: string) => void;
    /** データセットを右クリックした: 開く・プロパティのメニューを出す */
    dataMenu: (dataset: string, x: number, y: number) => void;
    /** ステップを右クリックした: 実行のメニューを出す（x・y は画面の位置） */
    menu: (step: number, x: number, y: number) => void;
    /** ステップにマウスを乗せた: そのステップのコード（色を付けた HTML）。line は始めの行、next は次のステップの始めの行（最後のステップなら null） */
    code: (line: number, next: number | null) => Promise<string>;
    /** データセットにマウスを乗せた: 行数・大きさ・列の一覧（HTML）。まだ無い・読めないなら、空 */
    info: (dataset: string) => Promise<string>;
  },
) {
  let steps: FlowStep[] = [];
  let states = new Map<number, State>(); // ステップの番号 → 状態（実行したものだけ）
  let rows = new Map<string, number>(); // データセットの名前（小文字）→ 書いた行数
  let work: { step: number; work: Work } | null = null; // 今動いているステップの、今している作業
  let drawnWidth = 0; // 図を描いたときの欄の幅
  // 欄は、上に図（スクロールする）、下にオプションの帯（図の出し方の切り替えを横に並べる。増えたら、右に足す）
  const view = document.createElement("div");
  view.className = "flow-view";
  const options = document.createElement("div");
  options.className = "flow-options";
  container.replaceChildren(view, options);
  // ステップにマウスを乗せると、そのステップのコードを、マウスのそばに出す（図は実行中に何度も描き直すので、箱ごとではなく欄でまとめて見張る）
  const popup = document.createElement("div");
  popup.className = "flow-code";
  popup.hidden = true;
  const popupHead = document.createElement("div");
  popupHead.className = "head";
  const popupCode = document.createElement("pre");
  popup.append(popupHead, popupCode);
  document.body.append(popup);
  let shown = ""; // 今、中身を出している箱（ステップは始めの行、データセットは名前。出していなければ空）
  const hidePopup = () => {
    popup.hidden = true;
    shown = "";
  };
  const placePopup = (e: MouseEvent) => {
    const left = Math.min(e.clientX + 16, window.innerWidth - popup.offsetWidth - 8);
    const below = e.clientY + 20;
    const top = below + popup.offsetHeight > window.innerHeight - 8 ? e.clientY - popup.offsetHeight - 12 : below;
    popup.style.left = `${Math.max(8, left)}px`;
    popup.style.top = `${Math.max(8, top)}px`;
  };
  view.addEventListener("mousemove", (e) => {
    const g = (e.target as Element).closest<SVGGElement>("g.node");
    if (!g || g.dataset.tip === undefined) return hidePopup();
    // ステップはコード、データセットは行数と列の一覧
    const key = g.dataset.line ? `step ${g.dataset.line}` : `data ${g.dataset.name ?? ""} ${g.dataset.tip}`;
    popupHead.textContent = g.dataset.tip;
    if (key !== shown) {
      shown = key;
      popupCode.textContent = "";
      popupCode.hidden = true;
      const body = g.dataset.line
        ? actions.code(Number(g.dataset.line), g.dataset.next ? Number(g.dataset.next) : null)
        : g.dataset.name
          ? actions.info(g.dataset.name)
          : Promise.resolve("");
      body
        .catch(() => "")
        .then((html) => {
          if (shown !== key) return;
          popupCode.className = g.dataset.line ? "code" : "info";
          popupCode.innerHTML = html;
          popupCode.hidden = !html;
          placePopup(e);
        });
    }
    popup.hidden = false;
    placePopup(e);
  });
  view.addEventListener("mouseleave", hidePopup);
  view.addEventListener("mousedown", hidePopup);
  view.addEventListener("scroll", hidePopup);
  // 欄の幅が変わったら（ウインドウの大きさ・仕切りの移動・タブを出したとき）、描き直す
  new ResizeObserver(() => {
    if (view.clientWidth && view.clientWidth !== drawnWidth) draw();
  }).observe(view);
  // 左の列の枠を、ライブラリごとに 1 つにまとめるか（まとめなければ、箱はステップの高さに置き、同じライブラリが続く間だけを 1 つの枠にする）
  const mergeOption = document.createElement("label");
  const mergeCheck = document.createElement("input");
  mergeCheck.type = "checkbox";
  mergeCheck.addEventListener("change", () => {
    merged = mergeCheck.checked;
    localStorage.setItem("flowMerged", merged ? "1" : "0");
    draw();
  });
  mergeOption.append(mergeCheck, tx("同じライブラリを 1 つの枠にまとめる"));
  options.append(mergeOption);
  let tables = new Map<string, Memory>(); // 参照データの名前（小文字）→ 作り終えた表
  let points = new Map<string, string[]>(); // バインド変数（@名前。小文字）→ 今の値（ライブラリ名の付かないデータセットの名前。並べた順）
  let updates = new Map<string, { version: number; updated: number; deleted: number; inserted: number }>(); // データセットの名前（小文字）→ 更新分（UPDATE・DELETE）
  let matches = new Map<string, number>(); // 前方一致の指定（小文字）→ 今、名前の合うデータセットの数
  let merged = localStorage.getItem("flowMerged") !== "0"; // 左の列の枠を、ライブラリごとに 1 つにまとめるか（初めは、まとめる。利用者の決め）
  mergeCheck.checked = merged;
  let kinds = new Map<string, string>(); // データセットの名前（小文字）→ 種類（Parquet・CSV・DB。今あるものだけ）

  function draw() {
    // 欄の幅いっぱいに広げる: 箱は幅の 1/4 くらい（250〜400）、残りを列の間に分ける。狭ければ横にスクロールする
    const avail = view.clientWidth - PAD * 2 - 2; // 隠れている間は 0（いちばん狭い形で作り、出たときに描き直す）
    W = Math.max(250, Math.min(400, Math.floor(avail * 0.25)));
    GAP_X = Math.max(90, Math.floor((avail - 3 * W) / 2));
    const chars = (n: number) => Math.floor((n * W) / 250); // 箱に入る文字の数
    drawnWidth = view.clientWidth;
    view.replaceChildren();
    if (!steps.length) {
      const note = document.createElement("div");
      note.className = "note";
      note.textContent = tx("ステップがありません（STREAM … RUN; を書くと、読むデータと書くデータのつながりを図にします）");
      view.append(note);
      return;
    }

    // 縦3本に並べる: 左にライブラリのデータセット、まん中にステップ、右に work のデータセット。
    // データセットは、初めて出てきたステップの高さから下へ置く。次のステップは、前のステップのデータセットより下から始める
    interface Node {
      kind: "data" | "step";
      key: string;
      label: string;
      sub: string;
      /** 0 = 左（ライブラリ）、1 = まん中（ステップ）、2 = 右（work） */
      column: number;
      y: number;
      step?: FlowStep;
      virtual?: boolean;
      /** データセット型のバインド変数の箱（ライブラリ名.@名前） */
      bind?: boolean;
    }
    const data = new Map<string, Node>();
    const nodes: Node[] = [];
    const edges: { from: Node; to: Node; how: string; step: number }[] = [];
    // 列ごとの、次に箱を置ける高さ。ステップと work の列は、枠の名前の分だけ下から始める（左の列の最初の箱と、高さをそろえる）
    const free = [PAD, PAD + GROUP_TOP, PAD + GROUP_TOP];
    // 左の列は、ライブラリごとに枠で囲む（az のデータセットは az の枠の中）。並びは変えず、同じライブラリが続いている間を 1 つの枠にする
    // （間にほかのライブラリが入れば、同じライブラリの枠が 2 つになる）。バインド変数の箱は、どのライブラリか分からないので枠の外
    const groups: { library: string; column: number; top: number; bottom: number }[] = [];
    let lastLibrary = ""; // 左の列に最後に置いた箱のライブラリ（小文字。枠の外の箱なら空）
    const place = (column: number, from: number, library = "") => {
      // まとめるときは、左の列の高さを後で決める（ステップと work の列は、左の列を待たずに詰める）
      if (column === 0 && merged) return 0;
      let at = Math.max(free[column], from);
      if (column === 0) {
        const group = library && library.toLowerCase() === lastLibrary ? groups[groups.length - 1] : null;
        if (group) group.bottom = at + H;
        else if (library) {
          at = Math.max(free[column] + GROUP_TOP, from);
          groups.push({ library, column, top: at, bottom: at + H });
        }
        lastLibrary = library.toLowerCase();
      }
      free[column] = at + H + GAP_Y;
      return at;
    };
    const oneNode = (name: string, column: number, from: number, bind: boolean): Node => {
      const key = name.toLowerCase();
      let node = data.get(key);
      if (!node) {
        // sys（システム仮想データセット）は、ライブラリの枠でまとめない（箱に、区分の印と sys.for のような名前を出す）
        const framed = !isBuiltin(key) && !isCsvFile(name);
        node = { kind: "data", key, label: name, sub: "", column, y: place(column, from, framed ? name.slice(0, Math.max(0, name.indexOf("."))) : ""), virtual: isBuiltin(key), bind };
        data.set(key, node);
        nodes.push(node);
      }
      return node;
    };
    // データセット型のバインド変数（ライブラリ名.@名前）の箱は、書いたライブラリの枠に置く（work.@名前 は、work の列）
    const dataNodes = (name: string, from: number): Node[] =>
      [oneNode(name, name.toLowerCase().startsWith("work.") ? 2 : 0, from, name.includes(".@"))];
    for (const step of steps) {
      const top = Math.max(...free);
      // ステップは、自分のデータセットの並びのまん中あたりに置きたいので、先にデータセットを置く
      const reads = step.reads.flatMap(([name, how]) => dataNodes(name, top).map((node) => ({ node, how })));
      const writes = step.writes.flatMap(([name, , groupBy]) => dataNodes(name, top).map((node) => ({ node, groupBy })));
      // 行を足すステップ（APPEND データセット;）は、読むデータセットが無い。足す先を見出しに出す
      const first = step.append ?? step.reads.find(([, how]) => how === "stream")?.[0] ?? "";
      const node: Node = { kind: "step", key: `step ${step.number}`, label: tx(`ステップ {0}`, step.number), sub: step.broken ? tx("書きかけ") : `${step.append ? "APPEND" : "STREAM"} ${first}${step.live ? "（LIVE）" : ""}`, column: 1, y: place(1, top), step };
      nodes.push(node);
      for (const r of reads) if (!edges.some((e) => e.from === r.node && e.to === node && e.how === r.how)) edges.push({ from: r.node, to: node, how: r.how, step: step.number });
      for (const w of writes) if (!edges.some((e) => e.from === node && e.to === w.node)) edges.push({ from: node, to: w.node, how: w.groupBy ? "group" : "output", step: step.number });
      // 次のステップとの間を、少し空ける
      const bottom = Math.max(...free) + STEP_GAP;
      free.fill(bottom);
    }
    if (merged) {
      // 左の列を、ライブラリごとにまとめて上から並べる（ライブラリは、初めて出てきた順。バインド変数の箱（ライブラリ名.@名前）も、そのライブラリの枠に入れる）
      const left = nodes.filter((n) => n.kind === "data" && n.column === 0);
      const library = (n: Node) => (n.virtual || isCsvFile(n.label) ? "" : n.label.slice(0, Math.max(0, n.label.indexOf("."))));
      const names = [...new Set(left.map((n) => library(n).toLowerCase()))].sort((a, b) => Number(a === "") - Number(b === ""));
      let at = PAD;
      for (const name of names) {
        const members = left.filter((n) => library(n).toLowerCase() === name);
        if (name) at += GROUP_TOP;
        const top = at;
        for (const n of members) {
          n.y = at;
          at += H + GAP_Y;
        }
        if (name) groups.push({ library: library(members[0]), column: 0, top, bottom: at - GAP_Y });
        at += name ? 6 : 0;
      }
    }
    // 右の列（work）も、work の枠で囲む（バインド変数の [work] の箱も、work のデータセットなので中に入れる）
    const works = nodes.filter((n) => n.column === 2);
    if (works.length) groups.push({ library: "work", column: 2, top: Math.min(...works.map((n) => n.y)), bottom: Math.max(...works.map((n) => n.y)) + H });
    const x = (n: Node) => PAD + n.column * (W + GAP_X);
    const y = (n: Node) => n.y;
    const width = PAD * 2 + 3 * W + 2 * GAP_X;
    const height = Math.max(...nodes.map((n) => n.y + H)) + PAD + HEAD;

    const root = svg("svg", { width, height, viewBox: `0 0 ${width} ${height}`, class: "flow" });
    const defs = svg("defs");
    const marker = svg("marker", { id: "flow-arrow", viewBox: "0 0 8 8", refX: 7, refY: 4, markerWidth: 7, markerHeight: 7, orient: "auto" });
    marker.append(svg("path", { d: "M0 0 L8 4 L0 8 z", fill: "#888" }));
    defs.append(marker);
    root.append(defs);
    // 列の見出し（フローチャートの端子のように、横長の丸で囲む）
    // データの列は緑（フォルダの印）、ステップの列は藤色（システムの印）。印と名前を、まとめて真ん中に置く
    const titles: [string, string, string][] = [
      [tx("永続データセット"), FOLDER_ICON, "data"],
      [tx("ステップ"), ENV_ICON, "step"],
      [tx("作業データセット"), FOLDER_ICON, "data"],
    ];
    for (const [column, [title, picture, kind]] of titles.entries()) {
      const center = PAD + column * (W + GAP_X) + W / 2;
      const ICON = 14;
      const textWidth = [...title].reduce((w, c) => w + (c.charCodeAt(0) < 0x80 ? 6.6 : 12), 0); // 半角の字は、全角の半分ほどの幅
      const left = center - (ICON + 6 + textWidth) / 2;
      root.append(svg("rect", { x: center - 85, y: 10, width: 170, height: 24, rx: 12, class: `column-title-frame ${kind}` }));
      const mark = svg("g", { transform: `translate(${left} ${22 - ICON / 2}) scale(${ICON / 16})` });
      mark.innerHTML = picture;
      root.append(mark);
      root.append(svg("text", { x: left + ICON + 6, y: 26, class: `column-title ${kind}` }, title));
    }
    const body = svg("g", { transform: `translate(0 ${HEAD})` });
    root.append(body);

    // ライブラリの枠（線と箱の下に描く。work の列も）。左上にライブラリの名前
    for (const group of groups) {
      const left = PAD + group.column * (W + GAP_X) - GROUP_SIDE;
      body.append(svg("rect", { x: left, y: group.top - 18, width: W + GROUP_SIDE * 2, height: group.bottom - group.top + 18 + 6, rx: 6, class: "library" }));
      body.append(svg("text", { x: left + 8, y: group.top - 5, class: "library-name" }, fit(group.library, chars(40))));
    }

    for (const e of edges) {
      // 線は箱の横から出す。データセットは、ステップに向いた側（左の列は右の辺、右の列は左の辺）
      const side = (n: Node, other: Node) => (n.column < other.column ? x(n) + W : x(n));
      const x1 = side(e.from, e.to);
      const y1 = y(e.from) + H / 2;
      const x2 = side(e.to, e.from);
      const y2 = y(e.to) + H / 2;
      const mid = (x1 + x2) / 2;
      const d = `M${x1} ${y1} C${mid} ${y1} ${mid} ${y2} ${x2} ${y2}`;
      const path = svg("path", { d, class: `edge ${e.how}`, "marker-end": "url(#flow-arrow)" });
      const title = { stream: tx("入力として読む（STREAM）"), lookup: tx("LOOKUP で引く"), foreach: tx("FOREACH で読む"), output: tx("書き出す（OUTPUT）"), group: tx("集計して書き出す（GROUPBY …）") }[e.how] ?? "";
      path.append(svg("title", {}, `${e.from.label} → ${e.to.label}: ${title}`));
      body.append(path);
    }

    for (const n of nodes) {
      const g = svg("g", { transform: `translate(${x(n)} ${y(n)})` });
      // 名前の下に出す行（2行まで）。横棒を付けるなら、割合（0〜1）と色
      type Line = { text: string; bar?: { ratio: number; cls: string } };
      let lines: Line[] = n.sub ? [{ text: n.sub }] : [];
      const memoryLine = (m: Memory, head = ""): Line => ({
        text: head + memoryText(m),
        bar: { ratio: m.spilled ? 1 : m.budget > 0 ? Math.min(1, m.bytes / m.budget) : 0, cls: level(m) },
      });
      let tip: string;
      if (n.kind === "step") {
        const state = states.get(n.step!.number);
        const mine = work?.step === n.step!.number ? work.work : null;
        // 入力の行を処理している間は、ステップが今の作業位置（枠を太くする）
        const here = state === "running" && mine !== null && mine.rows;
        g.setAttribute("class", `node step ${n.step!.broken ? "broken" : ""} ${state ?? ""} ${here ? "here" : ""}`);
        const recall: Memory | null = state === "running" && mine?.recall ? { rows: mine.recall[0], bytes: mine.recall[1], budget: mine.recall[2], spilled: mine.recall[3] } : null;
        if (state === "running" && mine) {
          if (!mine.rows) lines = [{ text: mine.table ? tx("参照データの表を作成中") : tx("準備中") }];
          else if (!mine.input_total) lines = [{ text: tx(`処理中 {0} 行`, mine.input_rows.toLocaleString()) }];
          else {
            // 全体の行数が分かるときは、どこまで進んだかを割合と横棒で出す
            const done = Math.min(1, mine.input_rows / mine.input_total);
            lines = [{ text: tx(`処理中 {0} / {1} 行（{2}%）`, mine.input_rows.toLocaleString(), mine.input_total.toLocaleString(), Math.floor(done * 100)), bar: { ratio: done, cls: "progress" } }];
          }
          // RECALL の表のメモリ（2行目）
          if (recall) lines.push(memoryLine(recall, "RECALL "));
        } else if (state) lines = [{ text: tx(`{0} ・ {1}`, STATE_LABEL[state], n.sub) }];
        tip = tx(`ステップ {0}（{1} 行目）{2}\n{3}\n{4}クリックで、その行へ移ります。右クリックで、ここから実行できます`, n.step!.number, n.step!.line, state ? "：" + STATE_LABEL[state] : "", n.sub, recall ? tx(`RECALL の表: メモリにあるキーは {0} 個、メモリは{1}（見積もり）\n{2}\n`, recall.rows.toLocaleString(), memoryText(recall), MEANING[level(recall)]) : "");
        g.addEventListener("click", () => actions.jump(n.step!.line));
        // マウスを乗せたときに出すコードの範囲（次のステップの手前まで）と、上に出す説明
        g.dataset.line = String(n.step!.line);
        g.dataset.next = String(steps.find((s) => s.line > n.step!.line)?.line ?? "");
        g.dataset.tip = tip;
        g.addEventListener("contextmenu", (e) => {
          e.preventDefault();
          actions.menu(n.step!.number, e.clientX, e.clientY);
        });
      } else {
        const written = rows.get(n.key);
        // 参照データの表を作っている間は、そのデータセットが今の作業位置（枠を太くする）
        const w = work?.work.table?.toLowerCase() === n.key ? work.work : null;
        const building: Memory | null = w && { rows: w.table_rows, bytes: w.table_bytes, budget: w.table_budget, spilled: w.table_spilled };
        const built = tables.get(n.key);
        // 今のステップが、行を処理しながら書いている・集計している出力先
        const now = work?.work.rows ? work.work : null;
        const writing = now?.outputs.find(([name]) => name.toLowerCase() === n.key)?.[1];
        const group = now?.groups.find(([name]) => name.toLowerCase() === n.key);
        const grouping: Memory | null = group ? { rows: group[1], bytes: group[2], budget: group[3], spilled: group[4] } : null;
        const memory = building ?? grouping ?? built ?? null;
        // バインド変数の箱（ライブラリ名.@名前）が、今指しているデータセット（ライブラリ名.値）
        const values = n.bind ? points.get(n.key.slice(n.key.indexOf(".") + 1)) : undefined;
        const real = values?.length ? `${n.label.slice(0, n.label.indexOf("."))}.${values[0]}` : undefined;
        g.setAttribute("class", `node data ${n.virtual ? "virtual" : ""} ${n.bind ? (real ? "bind" : "bind maybe") : ""} ${written !== undefined ? "written" : ""} ${building ? "here" : ""}`);
        // 1行目に行数、2行目にメモリ（横棒つき）
        if (building) lines = [{ text: tx(`作成中 {0} 行`, building.rows.toLocaleString()) }, memoryLine(building)];
        else if (grouping) lines = [{ text: tx(`集計中 {0} グループ`, grouping.rows.toLocaleString()) }, memoryLine(grouping)];
        else if (writing !== undefined) lines = [{ text: tx(`書き込み中 {0} 行`, writing.toLocaleString()) }];
        else if (built) lines = [{ text: tx(`表 {0} 行`, built.rows.toLocaleString()) }, memoryLine(built)];
        else if (written !== undefined) lines = [{ text: tx(`{0} 行`, written.toLocaleString()) }];
        // 更新分（UPDATE・DELETE）のあるデータセット: 読むときにメモリに持つ行の数（行が空いていれば出す。無ければ、マウスを乗せると出る）
        const update = n.bind ? undefined : updates.get(n.key);
        const updateText = update ? [update.updated ? tx(`更新分 {0} 行`, update.updated.toLocaleString()) : "", update.deleted ? tx(`削除 {0} 行`, update.deleted.toLocaleString()) : ""].filter(Boolean).join(tx("・")) : "";
        // 足した行（INSERT）は、ふつうの行としてファイルに入っている（重ねない）
        const insertText = update?.inserted ? tx(`追加 {0} 行`, update.inserted.toLocaleString()) : "";
        const versionText = [updateText, insertText].filter(Boolean).join(tx("・"));
        if (versionText && lines.length < 2 && !building && !grouping) lines.push({ text: tx(`版 {0}・{1}`, update!.version, versionText) });
        // 前方一致（ライブラリ.名前の頭:）の箱は、今、名前の合うデータセットの数を出す
        const matched = matches.get(n.key);
        if (matched !== undefined && lines.length < 2) lines = [{ text: tx(`今あるデータセット {0} 個`, matched.toLocaleString()) }, ...lines];
        // バインド変数の箱は、指しているデータセットの名前を先に出す（行数とメモリで2行になるときは、マウスを乗せると出る）
        // 値が 2 個以上なら、1 番目の名前と、残りの数
        if (real && lines.length < 2) lines = [{ text: values!.length > 1 ? tx(`= {0} ほか {1} 個`, real, values!.length - 1) : `= ${real}` }, ...lines];
        tip =
          n.label +
          (written !== undefined ? tx(`\n今回の実行で {0} 行を書きました`, written.toLocaleString()) : "") +
          (grouping
            ? tx(`\nGROUPBY の集計の途中: メモリにあるグループは {0} 個（並列に処理している間は、合わせる前の数）、メモリは{1}（見積もり）\n{2}\n行数は、ステップが終わると出ます`, grouping.rows.toLocaleString(), memoryText(grouping), MEANING[level(grouping)])
            : memory
              ? tx(`\n参照データの表（LOOKUP・FOREACH）: {0} 行、メモリは{1}（見積もり）\n{2}`, memory.rows.toLocaleString(), memoryText(memory), MEANING[level(memory)])
              : "") +
          (writing !== undefined ? tx(`\n今のステップが {0} 行を書きました（書いている途中）`, writing.toLocaleString()) : "") +
          (updateText ? tx(`\n版 {0}（UPDATE・DELETE で更新したデータセット）: {1}。読むときに、この行の数だけメモリに持って、元の行に重ねます`, update!.version, updateText) : "") +
          (insertText ? tx(`\n版 {0}: INSERT で足した行が {1} 行あります（前の版には、ありません）`, update!.version, update!.inserted.toLocaleString()) : "") +
          (n.bind
            ? real
              ? tx(`\nバインド変数の今の値: {0}\nダブルクリックで、中身を開きます`, real)
              : tx("\nデータセット型のバインド変数です。実行すると、今の値（データセットの名前）が分かります")
            : isCsvFile(n.label) ? tx("\nCSV のファイルに直接書きます。中身は、実行した後の「出力」のタブで見られます") : tx("\nダブルクリックで、中身を開きます。右クリックで、プロパティを見られます"));
        // バインド変数の箱は、指しているデータセット（実行して分かった後だけ）
        const target = n.bind ? real : isCsvFile(n.label) ? undefined : n.label;
        // マウスを乗せたときに出す説明と、行数・列を調べるデータセット
        g.dataset.tip = tip;
        g.dataset.name = target ?? "";
        g.addEventListener("dblclick", () => target && actions.open(target));
        g.addEventListener("contextmenu", (e) => {
          e.preventDefault();
          if (target) actions.dataMenu(target, e.clientX, e.clientY);
        });
      }
      g.append(svg("rect", { width: W, height: H, rx: n.kind === "step" ? 4 : 18 }));
      // 名前と行を、箱のまん中に寄せて上から並べる（行は 15、横棒の付く行は 22 の高さ）
      const tall = 16 + lines.reduce((sum, l) => sum + (l.bar ? 22 : 15), 0);
      let at = (H - tall) / 2;
      // システム仮想データセットの名前は、sys.for のように出す
      if (n.kind === "data" && n.virtual && !n.bind) g.append(svg("text", { x: W / 2, y: at + 13, class: "name" }, fit(n.key, chars(34))));
      else g.append(svg("text", { x: W / 2, y: at + 13, class: "name" }, fit(shownName(n.label), chars(34))));
      at += 16;
      for (const line of lines) {
        g.append(svg("text", { x: W / 2, y: at + 12, class: "sub" }, fit(line.text, chars(46))));
        if (line.bar) {
          // 横棒（メモリは統計のタブと同じ色。進み具合は緑）
          const full = W - 44;
          g.append(svg("rect", { x: 22, y: at + 16, width: full, height: 4, rx: 2, class: "meter-back" }));
          g.append(svg("rect", { x: 22, y: at + 16, width: Math.max(line.bar.ratio > 0 ? 2 : 0, full * line.bar.ratio), height: 4, rx: 2, class: `meter-fill ${line.bar.cls}` }));
        }
        at += line.bar ? 22 : 15;
      }
      // データセットの箱の左上に、種類の印（Parquet は寄せ木の絵と「Parquet」、ほかは [CSV] のような文字。今あるデータセットだけ）。
      // 箱の高さは増やさない: 行が多いときは、名前と重なってもよい（利用者の決め）
      const kind = n.kind === "data" && !n.bind ? (isCsvFile(n.label) ? "CSV" : kinds.get(n.key)) : undefined;
      if (kind === "Parquet") {
        g.append(svg("image", { href: PARQUET_ICON, x: 8, y: 6, width: 14, height: 14 }));
        g.append(svg("text", { x: 25, y: 17, class: "kind" }, "Parquet"));
      } else if (kind) g.append(svg("text", { x: 10, y: 17, class: "kind" }, `[${kind}]`));
      else if (n.kind === "data" && n.virtual && !n.bind) {
        // システム仮想データセットは、Parquet の箱と同じ場所に、区分の印（ツリーと同じ絵）と区分の名前
        const { icon, group } = sysKindNow(n.key);
        const mark = svg("svg", { x: 8, y: 6, width: 14, height: 14, viewBox: "0 0 16 16" });
        mark.innerHTML = icon;
        g.append(mark, svg("text", { x: 25, y: 17, class: "kind" }, tx(group)));
      }
      // 説明（tip）は、マウスを乗せたときの吹き出しの上の帯に出す（上の popup）
      body.append(g);
    }
    view.append(root);
  }

  return {
    /** スクリプトが変わった: 図を作り直す（実行の印は、ステップの数が同じなら残す） */
    update(next: FlowStep[]) {
      if (JSON.stringify(next) === JSON.stringify(steps)) return;
      steps = next;
      draw();
    },
    /** 図にあるデータセットの名前（バインド変数の箱は除く） */
    datasets(): string[] {
      const names = new Map<string, string>();
      for (const s of steps) for (const [name] of [...s.reads, ...s.writes]) if (!name.includes(".@")) names.set(name.toLowerCase(), name);
      return [...names.values()];
    },
    /** 更新分のあるデータセット: (名前, 最新の版, 更新分の行の数, 消した行の数) */
    setUpdates(list: [string, number, number, number, number][]) {
      updates = new Map(list.map(([name, version, updated, deleted, inserted]) => [name.toLowerCase(), { version, updated, deleted, inserted }]));
      draw();
    },
    /** 前方一致（ライブラリ.名前の頭:）の箱: (書いたとおりの指定, 今、名前の合うデータセットの数) */
    setMatches(list: [string, number][]) {
      matches = new Map(list.map(([name, count]) => [name.toLowerCase(), count]));
    },
    /** 今あるデータセットの種類: (名前, Parquet・CSV・DB) */
    setKinds(list: [string, string][]) {
      kinds = new Map(list.map(([name, kind]) => [name.toLowerCase(), kind]));
    },
    /** 実行を始める: 動かすステップを「待ち」にする（first〜last 番目。1 から） */
    start(first: number, last: number) {
      states = new Map();
      rows = new Map();
      tables = new Map();
      points = new Map();
      work = null;
      for (const s of steps) if (s.number >= first && s.number <= last) states.set(s.number, "waiting");
      draw();
    },
    /** ステップが始まった・終わった */
    progress(p: Progress) {
      if (p.aliases.length) {
        // 知らせは、今の値の全部（(@名前, 値) の並び）。前の分は捨てて、入れ直す
        const now = new Map<string, string[]>();
        for (const [bind, value] of p.aliases) now.set(bind.toLowerCase(), [...(now.get(bind.toLowerCase()) ?? []), value]);
        for (const [bind, list] of now) points.set(bind, list);
      }
      if (p.state === "work") {
        if (!p.work || states.get(p.step) !== "running") return;
        work = { step: p.step, work: p.work };
        for (const [name, n, bytes, budget, spilled] of p.work.tables) tables.set(name.toLowerCase(), { rows: n, bytes, budget, spilled });
      } else {
        states.set(p.step, p.state === "start" ? "running" : "done");
        work = null;
        for (const [name, n] of p.written) rows.set(name.toLowerCase(), n);
      }
      draw();
    },
    /** 実行が終わった: 動いていたステップをエラー（か停止）に、まだのステップを元に戻す */
    finish(error: boolean, stopped: boolean) {
      work = null;
      for (const [step, state] of states) {
        if (state === "running") states.set(step, stopped ? "stopped" : error ? "error" : "done");
        else if (state === "waiting") states.delete(step);
      }
      draw();
    },
  };
}
