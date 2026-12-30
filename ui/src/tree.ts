// 左のペインのライブラリのツリー（ライブラリ → データセット → 列）
import { tx } from "./i18n";
import { showProperties } from "./properties";
import { parquetIcon } from "./grid";
import { invoke } from "@tauri-apps/api/core";
import { copyName, showMenu, type MenuItem } from "./vds";

/** Rust 側の list_libraries が返すライブラリ（ui/src-tauri/src/lib.rs の Library） */
interface Library {
  name: string;
  path: string;
  /** 中身を出せない理由 */
  note: string | null;
  /** LIB の文に書いたままの場所（ROOT の分を足す前。名前の横には、こちらを出す） */
  written: string;
  /** 書いてよいこと（ただの LIB は read = 読み取り専用） */
  /** csv は、CSV を読むライブラリ（CSV。読むだけ）。odbc… は、DB のライブラリ（ODBC は読むだけ・ODBC_A・ODBC_W） */
  access: "read" | "write" | "csv" | "csv-write" | "excel" | "hive" | "hive-write" | "odbc" | "odbc-write";
}

/** ツリーからドラッグしているデータセット（lib.member）を渡すときの種類の名前 */
export const DATASET_DRAG = "application/x-etl-dataset";

/** ツリーを作る。context は今のスクリプトと、相対パスの基準のフォルダ。open は、データセットをダブルクリックしたとき */
export function createTree(container: HTMLElement, context: () => { source: string; folder: string }, open: (dataset: string, version?: number) => void, addLibrary: (kind: "excel" | "csv" | "odbc" | "parquet" | "hive" | "api", name?: string) => void = () => {}, exportDataset: (dataset: string) => void = () => {}) {
  const opened = new Set<string>(); // 開いている項目（作り直しても開いたままにする）
  let shown = ""; // 今出しているライブラリの一覧（変わったときだけ作り直す）
  let seq = 0; // 古い答えが後から届いても使わないための番号
  let bindsChanged = false; // バインド変数を作り直した（まだツリーに出していない）

  async function refresh(force: boolean) {
    const mine = ++seq;
    const ctx = context();
    try {
      // BIND の宣言に、bind の中身を合わせる（書いたらすぐ、実行しなくても bind.名前 ができる）
      if (await invoke<boolean>("sync_binds", { source: ctx.source }).catch(() => false)) {
        bindsChanged = true;
        window.dispatchEvent(new Event("binds-changed"));
      }
      if (mine !== seq) return;
      force ||= bindsChanged;
      const libraries = await invoke<Library[]>("list_libraries", ctx);
      const key = JSON.stringify([ctx.folder, libraries]);
      if (mine !== seq || (!force && key === shown)) return;
      // 開いている項目の中身まで作ってから差し替える（ちらつかせず、スクロールの位置も保つ）
      const nodes = await Promise.all(libraries.map(libraryNode));
      if (mine !== seq) return;
      bindsChanged = false;
      // 2段に分ける（利用者の指定）: 上に「データ」（work、線、利用者のライブラリ）、
      // そのすぐ下に「組み込み」（sys）。どちらも中身の分だけの高さで、上に詰める
      const named = (name: string) => (lib: Library) => lib.name.toLowerCase() === name;
      const section = (cls: string, title: string, about: string, ...picks: ((lib: Library) => boolean)[]) => {
        const old = container.querySelector(`:scope > .${cls} > .tree-list`);
        const box = document.createElement("div");
        box.className = `tree-section ${cls}`;
        const head = document.createElement("div");
        head.className = "tree-section-head";
        head.textContent = title;
        head.title = about;
        const list = document.createElement("div");
        list.className = "tree-list";
        // まとまり（picks）の間に、線を引く（空のまとまりには引かない）
        for (const pick of picks) {
          const part = nodes.filter((_, i) => pick(libraries[i]));
          if (part.length && list.childElementCount) list.append(document.createElement("hr"));
          list.append(...part);
        }
        // 上の段の見出しは、ボタンと並ぶので、index.html にある
        box.append(...(title ? [head] : []), list);
        return { box, list, top: old?.scrollTop ?? 0 };
      };
      const sections = [
        section("tree-data", "", "", (lib) => named("work")(lib) || named("bind")(lib), (lib) => !named("work")(lib) && !named("bind")(lib) && !named("sys")(lib)),
        section("tree-system", tx("組み込み"), tx("初めからある仮想データセット（sys）"), named("sys")),
      ];
      // 「データ」の何もない所を右クリックすると、見出しの「＋」と同じメニューが出る
      sections[0].box.addEventListener("contextmenu", (e) => {
        if (e.target instanceof Element && e.target.closest("details, summary")) return;
        e.preventDefault();
        addMenu(e.clientX, e.clientY);
      });
      container.replaceChildren(...sections.map((s) => s.box));
      for (const s of sections) s.list.scrollTop = s.top;
      shown = key;
    } catch (e) {
      if (mine === seq) container.replaceChildren(note(tx("ライブラリを読めませんでした: ") + String(e)));
    }
  }

  /** ライブラリの文を足すメニュー（見出しの「＋」と、何もない所の右クリック） */
  function addMenu(x: number, y: number) {
    showMenu(x, y, [
      [tx("Parquet のフォルダ（LIB）…"), () => addLibrary("parquet")],
      [tx("CSV のフォルダ（CSV）…"), () => addLibrary("csv")],
      [tx("Excel のファイル（EXCEL）…"), () => addLibrary("excel")],
      [tx("HIVE 形式の Parquet（HIVE）…"), () => addLibrary("hive")],
      [tx("DB の表（ODBC）…"), () => addLibrary("odbc")],
      [tx("Web API…"), () => addLibrary("api")],
    ]);
  }

  async function libraryNode(lib: Library): Promise<HTMLElement> {
    // sys は、「sys」の項目を作らず、区分（日付・時刻・データ・システム）を、段のいちばん上に並べる
    if (lib.name.toLowerCase() === "sys") {
      const box = document.createElement("div");
      box.className = "sys-groups";
      box.append(...(await libraryContents(lib).catch((e) => [note(tx("読めませんでした: ") + String(e))])));
      return box;
    }
    const node = await libraryBranch(lib);
    // ライブラリの印: フォルダ（work も、ほかのライブラリと同じ緑）。読み取り専用（ただの LIB）のフォルダには、鍵を付ける
    const readOnly = lib.access === "read" || lib.access === "csv" || lib.access === "excel" || lib.access === "hive" || lib.access === "odbc";
    const isOdbc = lib.access.startsWith("odbc");
    const work = lib.name.toLowerCase() === "work";
    node.querySelector("summary")!.prepend(icon(readOnly ? LOCKED_FOLDER_ICON : FOLDER_ICON));
    // 名前の横は、ROOT の分を省いた場所（LIB に書いたまま）。フルパスと、書けるかどうかは、マウスを置くと出る
    if (lib.path) {
      const can = { read: tx("読み取り専用（書くには、LIB_W と書きます）"), write: tx("書き込みできます（LIB_W）"), csv: tx("CSV を読むライブラリ。フォルダの CSV を読みます（読むだけ。書くには、CSV_W と書きます）"), excel: tx("Excel のファイルを読むライブラリ（EXCEL）。中のシートとテーブルが、データセットです（読むだけ）"), "csv-write": tx("CSV のライブラリ（CSV_W）。フォルダの CSV を読み書きできます"), hive: tx("HIVE 形式の Parquet を読むライブラリ（HIVE）。下のフォルダが、データセットです（読むだけ。書くには、HIVE_W と書きます）"), "hive-write": tx("HIVE 形式の Parquet のライブラリ（HIVE_W）。下のフォルダを読み書きできます"), odbc: tx("DB のライブラリ（ODBC）。DB の表を読みます（読むだけ。書くには、ODBC_W と書きます）"), "odbc-write": tx("DB のライブラリ（ODBC_W）。DB の表を読み書きできます") }[lib.access];
      node.querySelector("summary")!.title = `${lib.path}\n${can}`;
    }
    // フォルダのライブラリは、右クリックで、エクスプローラーで開ける
    if (lib.path && !lib.path.includes("://") && !isOdbc) {
      const summary = node.querySelector("summary")!;
      const path = lib.path;
      const items: MenuItem[] = [
        [
          tx("エクスプローラーで開く"),
          () => {
            invoke("open_folder", { folder: context().folder, path }).catch((e) => window.alert(String(e)));
          },
        ],
        copyName(lib.name),
      ];
      // CSV と Excel のライブラリは、プロパティで、インポート設定のウインドウが開く（ライブラリの文を直す）
      if (lib.access === "csv" || lib.access === "excel") items.push([tx("プロパティ…"), () => addLibrary(lib.access as "csv" | "excel", lib.name)]);
      // Parquet のフォルダのライブラリ（LIB・LIB_W）も、プロパティ（work などの、文の無いライブラリには出さない）
      if (!lib.note && !work && ["read", "write"].includes(lib.access)) items.push([tx("プロパティ…"), () => addLibrary("parquet", lib.name)]);
      if (lib.access.startsWith("hive")) items.push([tx("プロパティ…"), () => addLibrary("hive", lib.name)]);
      // 「新しい定義（.ysgio）を作る…」は、いったんメニューから外した（利用者の指定。ウインドウ askNewDef は vds.ts に残してある）
      summary.title += tx("\n右クリックで、エクスプローラーで開けます");
      summary.addEventListener("contextmenu", (e) => {
        e.preventDefault();
        showMenu(e.clientX, e.clientY, items);
      });
    }
    // DB のライブラリは、右クリックで、プロパティ（インポート設定のウインドウ。ライブラリの文を直す）
    if (isOdbc) {
      node.querySelector("summary")!.addEventListener("contextmenu", (e) => {
        e.preventDefault();
        showMenu(e.clientX, e.clientY, [copyName(lib.name), [tx("プロパティ…"), () => addLibrary("odbc", lib.name)]]);
      });
    }
    // bind は、バインド変数の置き場（work の下のフォルダ。バインド変数と同じ名前のデータセットが入る）
    if (lib.name.toLowerCase() === "bind") node.querySelector("summary")!.title = tx("バインド変数の置き場\nバインド変数 1 つが、同じ名前のデータセット 1 つです（値 1 つが 1 行）");
    // work も、ただのフォルダ: 右クリックで、エクスプローラーで開ける・中身を空にできる
    if (work) {
      const summary = node.querySelector("summary")!;
      summary.title = tx("作業データセットのフォルダ\n右クリックで、エクスプローラーで開く・ワークをクリア");
      summary.addEventListener("contextmenu", (e) => {
        e.preventDefault();
        showMenu(e.clientX, e.clientY, [
          [
            tx("エクスプローラーで開く"),
            () => {
              invoke("open_work").catch((e) => window.alert(String(e)));
            },
          ],
          copyName(lib.name),
          [
            tx("ワークをクリア"),
            () => {
              invoke("clear_work")
                .then(() => refresh(true))
                .catch((e) => window.alert(String(e)));
            },
          ],
        ]);
      });
    }
    // 上のどれでもないもの（bind・S3 のライブラリ）は、名前のコピーだけ
    if (!work && !isOdbc && (!lib.path || lib.path.includes("://"))) {
      node.querySelector("summary")!.addEventListener("contextmenu", (e) => {
        e.preventDefault();
        showMenu(e.clientX, e.clientY, [copyName(lib.name)]);
      });
    }
    return node;
  }

  function libraryBranch(lib: Library): Promise<HTMLElement> {
    return branch(lib.name.toLowerCase(), lib.name, lib.written || lib.path || (lib.name === "work" ? tx("作業データセット") : lib.name === "bind" ? tx("バインド変数") : tx("システム仮想データセット")), () => libraryContents(lib));
  }

  /** ライブラリの中身の項目 */
  async function libraryContents(lib: Library): Promise<HTMLElement[]> {
    if (lib.note) return [note(lib.note)];
    const names = await invoke<string[]>("list_datasets", { ...context(), library: lib.name });
    const virtuals = await invoke<[string, string][]>("list_definitions", { ...context(), library: lib.name }).catch((): [string, string][] => []);
    // 仮想データセットの定義: 名前（小文字）→ 種類（vds・api・embedding。読めない定義は空）
    const virtualFile = new Map(virtuals.map(([name, kind]) => [name.toLowerCase(), kind]));
    const datasets = names;
    // 版のあるデータセット（UPDATE・DELETE で更新したもの。リファレンス 7章）には、印を付ける:
    // ほかの道具からは最初の姿（版 1）しか見えないので、このエンジンでだけ正しく読めることを知らせる
    const updated = lib.name.toLowerCase() === "sys" ? [] : await invoke<[string, number, number, number, number][]>("list_updates", { ...context(), datasets: names.map((n) => `${lib.name}.${n}`) }).catch((): [string, number, number, number, number][] => []);
    const versions = new Map(updated.map(([name, version]) => [name.toLowerCase(), version]));
    // 行を足しただけ（INSERT）のデータセットは、ほかの道具からも今の姿が見える
    const onlyInserted = new Set(updated.filter(([, , changed, deleted]) => changed + deleted === 0).map(([name]) => name.toLowerCase()));
    // HIVE のライブラリのデータセットには、フォルダを分けている列を、右に出す
    const parted = lib.access.startsWith("hive") ? await invoke<[string, string[]][]>("list_partitions", { ...context(), datasets: names.map((n) => `${lib.name}.${n}`) }).catch((): [string, string[]][] => []) : [];
    const partitions = new Map(parted.map(([name, columns]) => [name.toLowerCase(), columns]));
    // EXCEL のライブラリのデータセットには、シートかテーブルかを、右に出す
    const sheets = lib.access === "excel" ? await invoke<[string, boolean][]>("list_excel_kinds", { ...context(), datasets: names.map((n) => `${lib.name}.${n}`) }).catch((): [string, boolean][] => []) : [];
    const tables = new Map(sheets.map(([name, table]) => [name.toLowerCase(), table]));
    const dataset = (name: string): [string, Promise<HTMLElement>] => {
      const full = `${lib.name}.${name}`;
      const table = tables.get(full.toLowerCase());
      const version = versions.get(full.toLowerCase());
      // 定義（.vds・.ysgio）の仮想データセットは、スクリプトに書く名前で出し、印と、右の種類で見分ける
      const vds = lib.name.toLowerCase() !== "sys" ? virtualFile.get(name.toLowerCase()) : undefined;
      // sys の中は、スクリプトに書く形（sys.dfor）で出す（上の「sys」の項目を無くしたため）
      const by = partitions.get(full.toLowerCase());
      const node = datasetNode(full, lib.name.toLowerCase() === "sys" ? full : name, vds !== undefined ? (DEF_KINDS[vds]?.label ?? tx("定義")) : table !== undefined ? (table ? tx("テーブル") : tx("シート")) : by === undefined ? "" : by.length ? `partition=(${by.join(" ")})` : tx("分けていません"));
      // 行を足しただけ（INSERT）のデータセットは、ふつうの Parquet と同じ（印は付けない。まとめ直しも要らない）
      if (version === undefined || onlyInserted.has(full.toLowerCase())) return [name, node];
      return [
        name,
        node.then((n) => {
          const mark = detail(tx(`{0}版: YosegiOnly`, version));
          mark.classList.add("versioned");
          mark.title = tx(`UPDATE・DELETE で更新したデータセットです（今は版 {0}）。ほかの道具（Spark・DuckDB など）で読むと、最初の姿（版 1）が見えます。ほかの道具に渡す前に、プロパティの「版をまとめ直す…」でまとめ直してください`, version);
          n.querySelector("summary")!.append(mark);
          return n;
        }),
      ];
    };
    if (lib.name.toLowerCase() === "sys") {
      // sys（システム仮想データセット）は、区分（日時・環境変数・データ）ごとにまとめる。並びはエンジンが決めた順
      const sysGroups = await invoke<[string, string[]][]>("list_sys_groups").catch((): [string, string[]][] => []);
      const known = new Set(sysGroups.flatMap(([, members]) => members));
      const rest = datasets.filter((name) => !known.has(name.toLowerCase()));
      if (rest.length) sysGroups.push([tx("そのほか"), rest]);
      return Promise.all(
        sysGroups.map(async ([group, members]) => {
          const node = await branch(tx(`sys {0} の並び`, group), tx(group), tx(`{0} 個`, members.length), () => Promise.all(members.map((name) => dataset(name)[1])));
          node.querySelector("summary")!.prepend(icon(SYS_ICONS[group] ?? PAGE_ICON));
          return node;
        }),
      );
    }
    // 利用者のライブラリと work は、すぐ下にデータセットが並ぶ（「Parquetファイル」などの段は、2026-12-28 に利用者の依頼で無くした。種類は印で分かる）。
    // 定義（.ysgio・.vds）は、その後ろ
    const files = datasets.filter((name) => !virtualFile.has(name.toLowerCase()));
    // EXCEL のライブラリは、シートの並びの順のまま。ほかは名前の順
    const isExcel = lib.access === "excel";
    if (!isExcel) files.sort((a, b) => a.localeCompare(b, "ja"));
    const definitions = datasets.filter((name) => virtualFile.has(name.toLowerCase())).sort((a, b) => a.localeCompare(b, "ja"));
    if (!datasets.length) return [note(tx("データセットがありません"))];
    const withIcon = async (node: Promise<HTMLElement>) => {
      const n = await node;
      const mark = lib.access.startsWith("odbc") ? icon(TABLE_ICON) : isExcel ? icon(SHEET_ICON) : lib.access.startsWith("csv") ? icon(CSV_ICON) : parquetIcon("tree-icon");
      n.querySelector("summary")!.prepend(mark);
      return n;
    };
    return Promise.all([...files.map((name) => withIcon(dataset(name)[1])), ...definitions.map(async (name) => {
      const n = await dataset(name)[1];
      n.querySelector("summary")!.prepend(icon(DEF_KINDS[virtualFile.get(name.toLowerCase())!]?.icon ?? PAGE_ICON));
      return n;
    })]);
  }

  async function datasetNode(dataset: string, name: string, about = ""): Promise<HTMLElement> {
    const node = await branch(dataset.toLowerCase(), name, about, async () => {
      const columns = await invoke<[string, string][]>("list_columns", { ...context(), dataset });
      if (!columns.length) return [note(tx("列を読めませんでした"))];
      return columns.map(([column, type]) => {
        const row = document.createElement("div");
        row.className = "column";
        row.append(icon(typeIcon(type)), column, detail(type));
        row.addEventListener("contextmenu", (e) => {
          e.preventDefault();
          showMenu(e.clientX, e.clientY, [copyName(column)]);
        });
        return row;
      });
    });
    // 見出しをつかんで、エディタに落とせる（drop.ts）
    const summary = node.querySelector("summary")!;
    summary.draggable = true;
    // バインド変数（bind.名前）: 右クリックで、宣言の初期値に戻せる
    const bindName = /^bind\./i.test(dataset) ? dataset.slice("bind.".length) : "";
    const resetBind = (name: string) => {
      invoke("reset_bind", { source: context().source, name })
        .then(() => {
          window.dispatchEvent(new Event("binds-changed"));
          return refresh(true);
        })
        .catch((e) => window.alert(String(e)));
    };
    summary.addEventListener("dblclick", () => open(dataset));
    summary.addEventListener("contextmenu", (e) => {
      e.preventDefault();
      showMenu(e.clientX, e.clientY, [
        [tx("中身を開く"), () => open(dataset)],
        copyName(dataset, true),
        ...(isBuiltin(dataset) || bindName ? [] : [[tx("エクスポート…"), () => exportDataset(dataset)] as [string, () => void]]),
        [tx("プロパティ…"), () => showProperties(dataset, context(), open)],
        ...(bindName ? [[tx("初期化"), () => resetBind(bindName)] as [string, () => void]] : []),
      ]);
    });
    summary.title = tx("ダブルクリックで中身を開きます。右クリックで、プロパティ（行数・大きさ・列の統計）を見られます。エディタにドラッグすると、STREAM の構文（STREAM の内側なら LOOKUP / FOREACH）を挿入します。STREAM・LOOKUP・FOREACH の後ろの名前の上に落とすと、名前だけを入れ替えます");
    summary.addEventListener("dragstart", (e) => {
      e.dataTransfer!.setData(DATASET_DRAG, dataset);
      e.dataTransfer!.effectAllowed = "copy";
    });
    return node;
  }

  /** 開け閉めできる項目。中身は初めて開いたときに読む */
  async function branch(key: string, label: string, sub: string, load: () => Promise<HTMLElement[]>): Promise<HTMLElement> {
    const node = document.createElement("details");
    const summary = document.createElement("summary");
    summary.append(label);
    if (sub) summary.append(detail(sub));
    const body = document.createElement("div");
    node.append(summary, body);

    let loaded = false;
    const fill = async () => {
      if (loaded) return;
      loaded = true;
      try {
        body.replaceChildren(...(await load()));
      } catch (e) {
        loaded = false; // 開き直せば、もう一度読む
        body.replaceChildren(note(tx("読めませんでした: ") + String(e)));
      }
    };
    if (opened.has(key)) {
      await fill();
      node.open = true;
    }
    node.addEventListener("toggle", () => {
      if (node.open) {
        opened.add(key);
        fill();
      } else {
        opened.delete(key);
      }
    });
    return node;
  }

  return {
    /** スクリプトが変わったとき: LIB が変わっていれば作り直す */
    update: () => refresh(false),
    addMenu,
    /** フォルダを読み直して作り直す */
    reload: () => refresh(true),
  };
}

const PAGE = (line: string, fold: string) =>
  `<path d="M3 1.5h6.5L13 5v9.5H3z" fill="#fff" stroke="${line}" stroke-linejoin="round"/><path d="M9.5 1.5V5H13" fill="${fold}" stroke="${line}" stroke-linejoin="round"/>`;

/** CSV の印: 角を折った紙に、カンマで区切った行（緑） */
const CSV_ICON =
  PAGE("#4f8a5b", "#dcefe0") +
  '<path d="M4.6 8h1.6M7.2 8h1.6M9.8 8h1.6M4.6 10.2h1.6M7.2 10.2h1.6M9.8 10.2h1.6M4.6 12.4h1.6M7.2 12.4h1.6M9.8 12.4h1.6" stroke="#4f9a5f" stroke-width="1.2" stroke-linecap="round"/>';

/** Excel のシート・テーブルの印: 角を折った紙に、ます目（緑） */
const SHEET_ICON =
  PAGE("#2f7d4f", "#d5ecdc") +
  '<path d="M4.8 7.4h6.4v5.4H4.8zM4.8 9.2h6.4M4.8 11h6.4M7 7.4v5.4M9.1 7.4v5.4" fill="none" stroke="#2f8f57" stroke-width="0.9"/>';

/** DB の表の印: 見出しの行のある表（青） */
const TABLE_ICON =
  '<rect x="2" y="3" width="12" height="10" rx="1" fill="#e2ecf8" stroke="#4f7fb8"/><path d="M2 6.2h12M2 9.5h12M6.2 6.2V13M10.2 6.2V13" stroke="#4f7fb8" stroke-width="0.9"/><rect x="2.5" y="3.5" width="11" height="2.4" fill="#a9c4e6"/>';

/** フォルダの絵（枠の色と、中の色） */
const FOLDER = (stroke: string, fill: string) =>
  `<path d="M1.5 3.5h4.3l1.4 1.6h7.3v8.4h-13z" fill="${fill}" stroke="${stroke}" stroke-linejoin="round"/><path d="M1.5 6.6h13" stroke="${stroke}" stroke-width="0.8"/>`;

/** ライブラリの印: 緑のフォルダ（フロー図のデータの箱と同じ緑。work も同じ） */
export const FOLDER_ICON = FOLDER("#8fb574", "#eef6e6");


/** 読み取り専用のライブラリの印: フォルダの右下に、鍵（白いふちで、フォルダから浮かせる） */
const LOCKED_FOLDER_ICON =
  FOLDER_ICON +
  '<path d="M10.2 10.2V9a1.9 1.9 0 0 1 3.8 0v1.2" fill="none" stroke="#fff" stroke-width="2.6"/><rect x="8.4" y="9.6" width="7.4" height="6.2" rx="1.2" fill="#fff"/>' +
  '<path d="M10.2 10.4V9a1.9 1.9 0 0 1 3.8 0v1.4" fill="none" stroke="#5b6b8c" stroke-width="1.2"/><rect x="9.2" y="10.4" width="5.8" height="4.6" rx="0.8" fill="#5b6b8c"/>';

/** sys の印は、どれも藤色（枠 #8a70c0・薄い地 #e6e0f5） */
/** sys の「日付・時刻」の印: カレンダー */
const CALENDAR_ICON =
  '<rect x="2" y="3" width="12" height="11" rx="1.5" fill="#fff" stroke="#8a70c0"/><path d="M2.5 3.5h11v3h-11z" fill="#e6e0f5"/><path d="M2 6.5h12" stroke="#8a70c0"/>' +
  '<path d="M5 1.5v3M11 1.5v3" stroke="#8a70c0" stroke-linecap="round"/><path d="M4.5 9h1.5M7.25 9h1.5M10 9h1.5M4.5 11.5h1.5M7.25 11.5h1.5" stroke="#8a70c0" stroke-width="1.2"/>';

/** sys の「データ」の印: 角を折った紙に、行 */
const PAGE_ICON = PAGE("#8a70c0", "#e6e0f5") + '<path d="M5 8h6M5 10.2h6M5 12.4h4" stroke="#8a70c0" stroke-linecap="round"/>';

/** sys の「システム」（引数・環境変数）の印: 端末の画面（藤色の枠に、白抜き） */
export const ENV_ICON =
  '<rect x="1.5" y="2.5" width="13" height="11" rx="1.5" fill="#fff" stroke="#8a70c0"/>' +
  '<path d="M4 6.2l2.4 1.9L4 10" fill="none" stroke="#8a70c0" stroke-width="1.2" stroke-linecap="round" stroke-linejoin="round"/><path d="M8 10.6h3.6" stroke="#8a70c0" stroke-width="1.2" stroke-linecap="round"/>';

/** API の定義の印: 雲（Web から読む） */
const API_ICON =
  '<path d="M4.6 12.5a3 3 0 0 1-.4-5.97 4 4 0 0 1 7.7.5 2.75 2.75 0 0 1-.4 5.47z" fill="#e6e0f5" stroke="#8a70c0" stroke-linejoin="round"/><path d="M8 7.6v3.2M6.6 9.6L8 11l1.4-1.4" fill="none" stroke="#8a70c0" stroke-width="1.1" stroke-linecap="round" stroke-linejoin="round"/>';

/** 定義の種類（list_definitions の返す種類）ごとの、印と、名前の右に出す言葉 */
const DEF_KINDS: Record<string, { icon: string; label: string }> = {
  api: { icon: API_ICON, label: "API" },
  embedding: { icon: PAGE_ICON, label: tx("埋め込み") },
  vds: { icon: PAGE_ICON, label: ".vds" },
};

/** sys の区分（エンジンの virtual_ds::GROUPS の名前）ごとの印 */
const SYS_ICONS: Record<string, string> = { "日付・時刻": CALENDAR_ICON, データ: PAGE_ICON, システム: ENV_ICON };

/** 組み込みの仮想データセット（sys.for など）か */
export function isBuiltin(dataset: string): boolean {
  return /^sys\./i.test(dataset);
}
/** 区分の仲間（sys. を除いた名前）に、このデータセットがあるか */
const inGroup = (members: string[], dataset: string) => {
  const name = dataset.toLowerCase();
  return name.startsWith("sys.") && members.includes(name.slice(4));
};

/** 列の型の印（型の名前は、エンジンの Kind::label）。文字は「A」、数は「12」「1.2」、日付はカレンダー、日時は時計、真偽値はチェック、ベクトルは矢印 */
function typeIcon(type: string): string {
  const letters = (text: string, color: string, back: string) =>
    `<rect x="1" y="2.5" width="14" height="11" rx="2.5" fill="${back}" stroke="${color}" stroke-width="0.8"/>` +
    `<text x="8" y="10.8" text-anchor="middle" font-family="Arial, sans-serif" font-size="${text.length > 2 ? 6.6 : 8}" font-weight="bold" fill="${color}">${text}</text>`;
  if (type === "文字列") return letters("A", "#3c6f80", "#dbe9ec");
  if (type === "整数") return letters("12", "#4d4275", "#e6e0f5");
  if (type === "実数") return letters("1.2", "#4d4275", "#e6e0f5");
  if (type === "日付")
    return '<rect x="2" y="3" width="12" height="11" rx="1.5" fill="#fff" stroke="#b0605a"/><path d="M2.5 3.5h11v3h-11z" fill="#f3d6d2"/><path d="M2 6.5h12" stroke="#b0605a"/><path d="M5 1.5v3M11 1.5v3" stroke="#b0605a" stroke-linecap="round"/>';
  if (type === "日時") return '<circle cx="8" cy="8" r="6" fill="#fff" stroke="#b0605a"/><path d="M8 4.5V8l2.6 1.6" fill="none" stroke="#b0605a" stroke-width="1.2" stroke-linecap="round" stroke-linejoin="round"/>';
  if (type === "真偽値")
    return '<rect x="2.5" y="2.5" width="11" height="11" rx="2" fill="#dcefe0" stroke="#4f8a5b"/><path d="M5 8.2l2.2 2.2L11.2 5.8" fill="none" stroke="#4f8a5b" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/>';
  if (type.startsWith("ベクトル"))
    return '<path d="M2.5 13.5V2.5M2.5 13.5h11" stroke="#9fbfc4" stroke-linecap="round"/><path d="M3 13L12 4" stroke="#5f8fa0" stroke-width="1.4" stroke-linecap="round"/><path d="M8.2 3.6h4.2v4.2" fill="none" stroke="#5f8fa0" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/>';
  // そのほかの型（エンジンが名前を付けていないもの）は、灰色の「?」
  return letters("?", "#777", "#eee");
}

/** システムライブラリの区分（区分の名前, 仲間）。起動したときに 1 度読んでおく（フロー図が、待たずに印を引くため） */
let sysGroups: [string, string[]][] = [];
invoke<[string, string[]][]>("list_sys_groups")
  .then((groups) => (sysGroups = groups))
  .catch(() => {});
/** sys のデータセットの、区分の印の絵と、区分の名前（待たずに返す。フロー図の箱の左上に付ける。まだ読めていなければ「データ」の印と、空の名前） */
export function sysKindNow(dataset: string): { icon: string; group: string } {
  const group = sysGroups.find(([, members]) => inGroup(members, dataset))?.[0] ?? "";
  return { icon: SYS_ICONS[group] ?? PAGE_ICON, group };
}

/** sys のデータセット（sys.for など）の、区分の印の絵（svg の中身）。データセットのタブに付ける。区分が分からなければ「データ」の印 */
export async function sysIconOf(dataset: string): Promise<string> {
  const groups = await invoke<[string, string[]][]>("list_sys_groups").catch((): [string, string[]][] => []);
  const group = groups.find(([, members]) => inGroup(members, dataset))?.[0];
  return (group && SYS_ICONS[group]) || PAGE_ICON;
}

function icon(svg: string): HTMLElement {
  const e = document.createElement("span");
  e.className = "tree-icon";
  e.innerHTML = `<svg viewBox="0 0 16 16" width="14" height="14" aria-hidden="true">${svg}</svg>`;
  return e;
}

function detail(text: string): HTMLElement {
  const e = document.createElement("span");
  e.className = "detail";
  e.textContent = text;
  return e;
}

function note(text: string): HTMLElement {
  const e = document.createElement("div");
  e.className = "note";
  e.textContent = text;
  return e;
}
