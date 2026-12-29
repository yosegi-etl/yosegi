// データセットの中身を見る表（Tabulator）と WHERE の欄。「出力」の欄と、データセットのタブで使う。
// 中身はエンジン（src/view.rs）がファイルから先頭だけ読む。WHERE は全体から探す。並べ替えは画面にある行の中だけ
import { tx } from "./i18n";
import { TabulatorFull as Tabulator, type CellComponent, type ColumnDefinition, type Options } from "tabulator-tables";
import "tabulator-tables/dist/css/tabulator_simple.min.css";
import yosegiSmall from "./assets/yosegi-small.svg";

type Row = (string | null)[];

/** データセットの中身（Rust 側の Table） */
export interface ResultTable {
  columns: string[];
  numeric: boolean[];
  /** 列ごとに、ベクトルの列なら true（値は「短い表示 + タブ + 色の帯の元」） */
  vector: boolean[];
  rows: Row[];
  /** rows の行の、データセットの中での番号（0 から） */
  index: number[];
  /** 条件に合った行の数（条件が無ければ total_rows と同じ） */
  matched: number;
  total_rows: number;
  /** 最後まで読んだか（false なら先頭だけを読んでいて、全部の行の数は分からない） */
  complete: boolean;
  /** 開いたものの種類（Parquet・CSV・DB） */
  kind: string;
  /** rows は、もう条件で絞った後の行（仮想データセット: 条件を where= として渡して作った） */
  filtered: boolean;
}

/** Parquet のデータセットの印（寄せ木のヘリンボーンをひし形に切った絵。藤色の 1 枚は、更新した行のつもり）。
 * 絵の元は assets/yosegi-small.svg（小さく出すとき用。板 3×3 枚）。同じ絵を何個も出すので、img にして出す */
export const PARQUET_ICON = yosegiSmall;

/** OUTPUT CSV 'ファイル' の出力先か（データセットではないので、データセットのタブでは開けない） */
export const isCsvFile = (name: string) => name.startsWith("CSV '");

/** 画面に出すデータセットの名前。「データセット名 [ライブラリ名]」の形にする（手元.売上 → 売上 [手元]）。
 * work のデータセットは、名前だけ（work.結果 → 結果）。スクリプトに書く形（ライブラリ.名前）とは違うので、画面に出すときだけ使う */
export function shownName(name: string): string {
  // CSV のファイルに直接書いたもの（OUTPUT CSV 'データ/売上.csv'）は、ファイルの名前だけ
  if (isCsvFile(name)) return name.slice(5, -1).replace(/''/g, "'").split(/[\\/]/).pop()!;
  const dot = name.indexOf(".");
  if (dot <= 0) return name;
  const [library, member] = [name.slice(0, dot), name.slice(dot + 1)];
  return library.toLowerCase() === "work" ? member : `${member} [${library}]`;
}

/** 画面に出す文（「18行目 LOOKUP work.顧客 …」など）。文は書いた形のままにして、頭の「work.」だけを省く */
export const shownStatement = (text: string) => text.replace(/(^|[\s(])work\./gi, "$1");

/** Parquet の印の絵（img）。cls は、大きさを決めるクラス */
export function parquetIcon(cls = "kind-icon"): HTMLImageElement {
  const img = el("img", "", cls);
  img.src = PARQUET_ICON;
  img.alt = "[Parquet]";
  return img;
}

/** 種類の印。Parquet は絵、ほかは [CSV] のような文字。種類が分からなければ何も出さない */
export function kindMark(kind: string): Node[] {
  if (kind === "Parquet") {
    const img = parquetIcon();
    img.title = tx("Parquet のデータセット");
    return [img];
  }
  return kind ? [el("span", `[${kind}]`, "kind-text")] : [];
}

export const count = (n: number) => n.toLocaleString();

export function el<K extends keyof HTMLElementTagNameMap>(tag: K, text = "", cls = ""): HTMLElementTagNameMap[K] {
  const e = document.createElement(tag);
  e.textContent = text;
  if (cls) e.className = cls;
  return e;
}

/** ベクトルの値（エンジンの display::vector_cell の形）の、短い表示の部分（例: [0.0123, -0.0456, 0.0789, …]（256）） */
export const vectorText = (value: string) => value.split("\t")[0];

/** ベクトルの値を、色の帯にする。数値1つが縦の線1本で、マイナスは青、0 は白、プラスは赤（濃いほど絶対値が大きい）。
 *  似たベクトルは模様が似る。数値は、マウスを乗せると先頭の3個と長さが出る */
export function vectorCell(value: string): HTMLElement {
  const [text, hex = ""] = value.split("\t");
  const n = hex.length >> 1;
  const box = el("span", "", "vector");
  box.title = text;
  if (n > 0) {
    const canvas = document.createElement("canvas");
    canvas.width = n;
    canvas.height = 1;
    const ctx = canvas.getContext("2d");
    if (ctx) {
      const image = ctx.createImageData(n, 1);
      for (let i = 0; i < n; i++) {
        const byte = parseInt(hex.substr(i * 2, 2), 16);
        const t = Math.max(-1, Math.min(1, (byte > 127 ? byte - 256 : byte) / 127));
        // 白 (255,255,255) から、青 (33,102,172)・赤 (178,24,43) へ
        const [r, g, b] = t < 0 ? [33, 102, 172] : [178, 24, 43];
        const a = Math.abs(t);
        image.data[i * 4] = 255 + (r - 255) * a;
        image.data[i * 4 + 1] = 255 + (g - 255) * a;
        image.data[i * 4 + 2] = 255 + (b - 255) * a;
        image.data[i * 4 + 3] = 255;
      }
      ctx.putImageData(image, 0, 0);
    }
    box.append(canvas);
  }
  box.append(el("span", `（${n}）`, "vector-len"));
  return box;
}

/** 並べ替えの比べ方。NULL はいちばん小さい（SAS と同じ）。大きな整数は、桁が落ちないように BigInt で比べる */
export function compare(a: string | null, b: string | null, numeric: boolean): number {
  if (a === null || b === null) return a === b ? 0 : a === null ? -1 : 1;
  if (numeric) {
    const int = /^-?\d+$/;
    if (int.test(a) && int.test(b)) {
      const [x, y] = [BigInt(a), BigInt(b)];
      return x < y ? -1 : x > y ? 1 : 0;
    }
    const num = (s: string) => (/inf/i.test(s) ? (s.startsWith("-") ? -Infinity : Infinity) : Number(s));
    const [x, y] = [num(a), num(b)];
    if (Number.isNaN(x) || Number.isNaN(y)) return Number.isNaN(x) ? (Number.isNaN(y) ? 0 : 1) : -1;
    return x < y ? -1 : x > y ? 1 : 0;
  }
  return a < b ? -1 : a > b ? 1 : 0;
}

/** 中身を読む関数（condition が無ければ null） */
export type Read = (condition: string | null) => Promise<ResultTable>;

/** view に表を作る。visible は、今その欄が見えているか（見えない間に表を作ると、列の幅が決まらない）。
 * status を渡すと、行の数などの説明をそこに書き、表の下の帯は出さない（「出力」のタブは、上の帯に出す） */
/** 「出力」のタブとデータセットのタブの、表の上の 1 行: head（データセットの名前）| フィルタ | tail（brief が作る短い行数。くわしい説明は、マウスを置くと出る） */
export interface GridBar {
  head: HTMLElement;
  tail: HTMLElement;
  brief: (shown: number) => string;
}
export function createGrid(view: HTMLElement, visible: () => boolean, bar?: GridBar) {
  let read: Read | null = null;
  let applied = ""; // 効いている WHERE の条件（無ければ空）
  let grid: Tabulator | null = null;
  let seq = 0; // 古い答えが後から届いても使わない
  let drawn = ""; // 今の表の説明
  let waiting = false; // 見えるようになったら読む
  let outside = false; // WHERE の欄を出さない（仮想データセットのタブ: 条件は、key・rows と同じ欄で入れる）

  const form = el("form", "", "where");
  const input = el("input");
  input.placeholder = tx("例: 売上 > 1000 and 顧客名 is not null");
  input.spellcheck = false;
  input.title = tx("全部の行から、合う行を探す条件。書き方は where= と同じ（Enter で探す）");
  const clear = el("button", tx("解除"));
  clear.type = "button";
  const label = el("label", bar ? tx("フィルタ") + " " : "WHERE ");
  label.append(input);
  let shownRows = 0; // 今、表に出している行の数
  // 行の数などの説明は、表の下の帯（ステータスバー）に出す。長くて切れたときは、マウスを置くと全部が出る
  const note = bar?.tail ?? el("div", "", "status");
  // 上の 1 行を出さないとき（仮想データセットのタブ）は、説明を表の下の帯に出す
  const below = bar ? el("div", "", "status") : null;
  const say = (text: string) => {
    note.textContent = note.title = text;
    if (below) below.textContent = below.title = text;
  };
  /** 表の説明を出す（上の 1 行のときは、短い行数だけを出し、説明はマウスを置くと出る） */
  const tell = () => {
    say(drawn);
    if (bar && drawn) note.textContent = bar.brief(shownRows);
  };
  form.append(...(bar ? [bar.head] : []), label, clear, ...(bar ? [bar.tail] : []));
  const problem = el("div", "", "error");
  const holder = el("div", "", "grid");

  function drop() {
    grid?.destroy();
    grid = null;
  }

  function draw(t: ResultTable, condition: string) {
    drop();
    const shown = t.rows.length;
    const cut = t.matched > shown;
    const first = cut ? tx(`のうち先頭 {0} 行`, count(shown)) : "";
    if (!t.complete) drawn = tx(`先頭 {0} 行（CSV は先頭だけを読みます。全部の行の数は数えていません。WHERE を入れると全体から探します。並べ替えは、出ている行の中だけです）`, count(shown));
    else if (t.filtered) drawn = tx(`条件に合った {0} 行{1}`, count(t.total_rows), first) + (cut ? tx("（並べ替えは、出ている行の中だけです）") : "");
    else drawn = (condition ? tx(`{0} 行の中で、条件に合ったのは {1} 行{2}`, count(t.total_rows), count(t.matched), first) : tx(`{0} 行{1}`, count(t.total_rows), first)) + (cut ? tx("（並べ替えは、出ている行の中だけです）") : "");
    shownRows = shown;
    tell();
    // 列の名前には . や < なども使えるので、列は番号で持ち、見出しは文字のまま出す
    const data = t.rows.map((row, i) => {
      const r: Record<string, string | number | null> = { n: t.index[i] + 1 };
      row.forEach((v, j) => (r["c" + j] = v));
      return r;
    });
    const plainTitle = (cell: { getValue(): unknown }) => document.createTextNode(String(cell.getValue())) as unknown as HTMLElement;
    const columns: ColumnDefinition[] = t.columns.map((name, j) => ({
      title: name,
      field: "c" + j,
      titleFormatter: plainTitle,
      hozAlign: t.numeric[j] ? "right" : "left",
      sorter: (a: string | null, b: string | null) => compare(a, b, t.numeric[j]),
      formatter: (cell: CellComponent) => {
        const v = cell.getValue() as string | null;
        return v === null ? el("span", "(NULL)", "null") : t.vector[j] ? vectorCell(v) : el("span", v);
      },
      // ベクトルをコピーするときは、短い表示だけにする（色の帯の元は付けない）
      ...(t.vector[j] ? { accessorClipboard: (v: string | null) => (v === null ? v : vectorText(v)) } : {}),
    }));
    const host = el("div");
    holder.replaceChildren(host);
    grid = new Tabulator(host, {
      data,
      columns,
      height: "100%",
      layout: "fitData",
      nestedFieldSeparator: false,
      rowHeader: { title: "#", field: "n", hozAlign: "right", headerSort: false, resizable: false, frozen: true, cssClass: "rownum" } as Options["rowHeader"], // 型の定義に title がまだ無い
      columnDefaults: { maxInitialWidth: 320, headerSortTristate: true, resizable: "header" } as Options["columnDefaults"], // 同じく maxInitialWidth
      headerSortClickElement: "icon",
      placeholder: shown ? undefined : condition ? tx("条件に合う行がありません") : tx("行がありません"),
      // 範囲を選んで Ctrl+C。NULL は空にして、そのまま Excel に貼れる形にする
      selectableRange: true,
      selectableRangeColumns: true,
      selectableRangeRows: true,
      selectableRangeClearCells: false,
      clipboard: "copy",
      clipboardCopyStyled: false,
      clipboardCopyRowRange: "range",
      clipboardCopyConfig: { rowHeaders: false, columnHeaders: false },
    });
  }

  /** 今の中身を読んで出す。条件が誤りなら、前の表と条件を残す */
  async function load(condition: string) {
    if (!read) return;
    const mine = ++seq;
    problem.textContent = "";
    // すぐに終わるときは、ちらつかせない
    const slow = setTimeout(() => say(condition ? tx("探しています…") : tx("読んでいます…")), 200);
    try {
      const table = await read(condition || null);
      if (mine !== seq) return;
      applied = condition;
      clear.disabled = !condition;
      clearTimeout(slow);
      draw(table, condition);
    } catch (e) {
      if (mine !== seq) return;
      problem.textContent = String(e);
      tell();
    } finally {
      clearTimeout(slow);
    }
  }

  // 条件を変えたら、探し直す（「絞る」のボタンは無い）（Enter か、ほかの所に移ったとき）。Enter は「変えた」と「絞る」の両方になるので、1 回にまとめる
  let asked = false;
  const request = () => {
    if (asked) return;
    asked = true;
    setTimeout(() => {
      asked = false;
      load(input.value.trim());
    });
  };
  form.addEventListener("submit", (e) => {
    e.preventDefault();
    request();
  });
  input.addEventListener("change", request);
  clear.addEventListener("click", () => {
    input.value = "";
    load("");
  });

  return {
    /** 別のデータセットを出す */
    show(from: Read, condition = "") {
      seq++;
      read = from;
      drop();
      holder.replaceChildren();
      problem.textContent = drawn = "";
      say("");
      input.value = applied = condition;
      clear.disabled = !condition;
      if (!view.contains(holder)) view.replaceChildren(...(outside ? [] : [form]), problem, holder, ...(bar ? (outside && below ? [below] : []) : [note]));
      waiting = !visible();
      if (!waiting) load(condition);
    },
    /** 今の中身を読み直す（見えていなければ、見えるようになったとき） */
    reload() {
      waiting = !visible();
      if (!waiting) load(applied);
    },
    /** 欄が見えるようになった */
    opened() {
      if (waiting) {
        waiting = false;
        load(applied);
      }
    },
    /** 表を捨てる */
    close() {
      seq++;
      read = null;
      waiting = false;
      drop();
    },
    condition: () => applied,
    /** WHERE の欄を出さない（仮想データセットのタブ: 条件は show に渡す） */
    hideWhere() {
      outside = true;
      form.remove();
    },
  };
}
