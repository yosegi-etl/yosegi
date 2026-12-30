// 左の欄の「データ」の「＋」→「Web API…」から開く、Web API の定義（.ysgio の type = "api"）を作るウインドウ。
// URL を貼り、試しに 1 回呼んで、返ってきた中身から、行にする所と列を選ぶ。
// 呼ぶ・推測する・定義の文を作るのは Rust 側（etl_engine::api_try・vds_toml::api_def_text）
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { problemOf, quoted } from "./libdef";

function el<K extends keyof HTMLElementTagNameMap>(tag: K, props: Partial<HTMLElementTagNameMap[K]> = {}, ...children: (Node | string)[]): HTMLElementTagNameMap[K] {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
}

/** キーの (名前, 入れる見出し) */
type Key = [string, string];
interface Split {
  url: string;
  params: [string, string][];
  secrets: string[];
  key: Key | null;
}
/** 行にできる所と、列の候補 [名前, 型, 場所, 値の例] */
interface Place {
  path: string;
  rows: number;
  columns: [string, string, string, string][];
}
/** Rust 側に渡す、画面で入れたもの（ui/src-tauri/src/lib.rs の ApiForm） */
interface ApiForm {
  url: string;
  key: Key | null;
  args: [string, string][];
  params: [string, string][];
  rows: string;
  columns: [string, string, string][];
}

/** 型の名前（定義に書くもの）と、その説明 */
const TYPES: [string, string][] = [
  ["string", tx("文字列")],
  ["int", tx("整数")],
  ["float", tx("小数")],
  ["bool", tx("真偽")],
  ["datetime", tx("日時")],
  ["seconds", tx("長さ → 秒")],
  ["list", tx("並び → , でつなぐ")],
];

/** パラメータ 1 つ。arg が true なら、読むときに key= で渡す（as はその名前） */
interface Param {
  name: string;
  value: string;
  arg: boolean;
  as: string;
  /** 渡す名前を、手で変えたか（変えていなければ、列の名前と重ならないように、こちらで決める） */
  touched?: boolean;
  /** 渡す名前の欄 */
  box?: HTMLInputElement;
}

/** 定義を置けるライブラリ（フォルダのもの） */
interface Library {
  name: string;
  path: string;
  note: string | null;
  written: string;
  access: string;
}

/** ウインドウを開く。作ったら、スクリプトに足す LIB の文（もうあるライブラリに作ったら空）を返す（やめたら null）。
 * root は、新しいフォルダの相対パスの基準（ROOT か、ルートフォルダの欄） */
export async function askApiDef(at: { source: string; folder: string; root: string }): Promise<{ statement: string } | null> {
  const all = await invoke<Library[]>("list_libraries", { source: at.source, folder: at.folder }).catch((): Library[] => []);
  const used = ["work", "bind", "sys", ...all.map((l) => l.name.toLowerCase())];
  const libraries = all.filter((l) => ["read", "write"].includes(l.access) && l.path && !l.path.includes("://") && !l.note && !["work", "bind", "sys"].includes(l.name.toLowerCase()));
  const url = el("input", { type: "text", placeholder: "https://…", spellcheck: false });
  const urlNote = el("span", { className: "hint" });
  const key = el("select", {});
  const keyNote = el("span", { className: "hint" });
  const paramBox = el("div", { className: "params" });
  const addParam = el("button", { type: "button", textContent: tx("＋ 足す") });
  const call = el("button", { type: "button", textContent: tx("試しに呼ぶ") });
  const callNote = el("span", { className: "hint", textContent: tx("上の値で、1 回だけ呼びます") });
  const placeSelect = el("select", {});
  const count = el("span", { className: "count" });
  const sample = el("div", { className: "sample" });
  const preview = el("pre", { className: "preview" });
  const made = el("details", { className: "made", hidden: true }, el("summary", {}, tx("できる定義（.ysgio）を見る")), preview);
  const problem = el("span", { className: "problem" });
  const librarySelect = el("select", {}, ...libraries.map((l, i) => el("option", { value: String(i), textContent: `${l.name}（${l.written || l.path}）` })), el("option", { value: "", textContent: tx("新しいフォルダ…") }));
  const folder = el("input", { type: "text", placeholder: tx("例: api"), spellcheck: false });
  const pick = el("button", { type: "button", textContent: tx("選択…") });
  const libraryName = el("input", { type: "text", className: "short", spellcheck: false });
  const newFolder = el("span", { className: "new-folder" }, tx("フォルダ"), folder, pick, tx("ライブラリ名"), libraryName);
  const defName = el("input", { type: "text", className: "short", spellcheck: false });
  const usage = el("div", { className: "usage" });
  const saveBox = el("div", { className: "save", hidden: true }, el("div", { className: "save-row" }, el("b", {}, tx("保存する所")), librarySelect, newFolder, tx("定義の名前"), defName), usage);
  const ok = el("button", { type: "button", textContent: tx("作る"), disabled: true });
  const cancel = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  const placeHead = el("div", { className: "sample-head" }, tx("行にする所"), placeSelect, count, el("span", { className: "tip", textContent: tx("名前と型は、押すと直せます。使わない列は、読むときに自動で省きます") }));
  const dialog = el(
    "dialog",
    { className: "lookup vds libdef wide apidef" },
    el("h2", {}, tx("Web API の定義を作る")),
    el(
      "div",
      { className: "panes" },
      el(
        "div",
        { className: "left" },
        el("div", { className: "field" }, el("span", { className: "name", textContent: "URL" }), url, urlNote),
        el("div", { className: "field" }, el("span", { className: "name", textContent: tx("API キー") }), key, keyNote),
        el("h3", {}, tx("パラメータ"), addParam),
        paramBox,
        el("div", { className: "try" }, call, callNote),
      ),
      el("div", { className: "right" }, placeHead, sample),
    ),
    made,
    saveBox,
    el("div", { className: "foot" }, problem, ok),
    cancel,
  );

  const waiting = tx("← URL を貼って「試しに呼ぶ」を押すと、返ってきた中身から、行と列を選べます");
  const urlHint = tx("ブラウザなどで試した URL を、そのまま貼れます（? より後ろは、下のパラメータに分けます）");
  let params: Param[] = [];
  let places: Place[] = [];
  /** 手で直した列（行にする所と場所ごと）。呼び直しても残す */
  const edits = new Map<string, { name: string; type: string }>();
  const place = () => places[Number(placeSelect.value)] as Place | undefined;
  const chosen = (p: Place, [name, type, path]: Place["columns"][number]) => edits.get(`${p.path}\n${path}`) ?? { name, type };
  const say = (text: string, bad = false) => sample.replaceChildren(el("div", { className: bad ? "hint bad" : "hint", textContent: text }));
  const note = (e: HTMLElement, text: string, bad = false) => {
    e.textContent = text;
    e.className = bad ? "hint bad" : "hint";
  };

  const chosenKey = (): Key | null => (key.value ? (key.value.split("\n") as Key) : null);
  function showKey(k: Key | null) {
    const before = key.value;
    key.replaceChildren(el("option", { value: "", textContent: tx("使わない") }));
    if (k) key.append(el("option", { value: k.join("\n"), textContent: k[0] }));
    // 送れるキーがある相手なら、はじめから選んでおく
    key.value = k && (before === "" || before === k.join("\n")) ? k.join("\n") : "";
    key.disabled = !k;
    note(keyNote, k ? tx("「ヘルプ → API キーの管理…」に登録したキーを送ります") : tx("登録したキーは、決まった相手にだけ送れます"));
  }

  function drawParams() {
    paramBox.replaceChildren(
      ...params.map((p, i) => {
        const name = el("input", { type: "text", value: p.name, placeholder: tx("名前"), spellcheck: false });
        const value = el("input", { type: "text", value: p.value, placeholder: tx("値"), spellcheck: false });
        const fixed = el("input", { type: "radio", name: `api-param-${i}`, checked: !p.arg });
        const arg = el("input", { type: "radio", name: `api-param-${i}`, checked: p.arg });
        const as = el("input", { type: "text", value: p.as, spellcheck: false, title: tx("key=('値' -> 名前) と書くときの名前") });
        p.box = as;
        const asBox = el("span", { hidden: !p.arg }, tx("名前 "), as);
        const remove = el("button", { type: "button", textContent: "×", title: tx("このパラメータを消す") });
        name.addEventListener("input", () => {
          p.name = name.value;
          void update();
        });
        value.addEventListener("input", () => {
          p.value = value.value;
          void update();
        });
        as.addEventListener("input", () => {
          p.as = as.value;
          p.touched = true;
          void update();
        });
        for (const radio of [fixed, arg])
          radio.addEventListener("change", () => {
            p.arg = arg.checked;
            asBox.hidden = !p.arg;
            void update();
          });
        remove.addEventListener("click", () => {
          params.splice(i, 1);
          drawParams();
          void update();
        });
        return el("div", { className: "param" }, name, value, remove, el("div", { className: "how" }, el("label", {}, fixed, tx("いつも同じ")), el("label", {}, arg, tx("読むときに渡す")), asBox));
      }),
    );
    if (!params.length) paramBox.append(el("span", { className: "hint", textContent: tx("ありません") }));
  }
  /** 渡す名前: 手で変えていなければ、パラメータと同じ名前。列の名前と重なるなら、前に arg_ を付ける */
  function nameArgs(columns: string[]) {
    const taken = columns.map((c) => c.toLowerCase());
    for (const p of params) {
      if (p.touched) continue;
      const name = plain(p.name.trim());
      p.as = taken.includes(name.toLowerCase()) ? `arg_${name}` : name;
      if (p.box) p.box.value = p.as;
    }
  }
  const plain = (name: string) => name.replace(/[^\p{L}\p{N}_]/gu, "_");

  /** URL の欄が決まったら、? より後ろをパラメータに分ける。誤りがあれば false */
  let splitted = "";
  let called = ""; // 右の表が、どの相手の返事か
  async function split(): Promise<boolean> {
    const pasted = url.value.trim();
    if (!pasted) {
      splitted = "";
      showKey(null);
      note(urlNote, urlHint);
      return false;
    }
    if (pasted === splitted) return true;
    try {
      const s = await invoke<Split>("api_split_url", { url: pasted });
      if (url.value.trim() !== pasted) return false; // 待つ間に書き換わった
      url.value = splitted = s.url;
      if (called && called !== s.url) {
        // 別の相手に変えたら、前の相手の行と列は使わない
        called = "";
        defName.value = defFilled = "";
        places = [];
        edits.clear();
        placeSelect.replaceChildren();
        placeHead.hidden = true;
        say(waiting);
      }
      if (/[?]/.test(pasted)) params = s.params.map(([name, value]) => ({ name, value, arg: false, as: plain(name) }));
      note(urlNote, s.secrets.length ? tx("{0} は、キーのようなので外しました（定義のファイルに、キーを残さないため）", s.secrets.join("、")) : urlHint);
      showKey(s.key);
      drawParams();
      void update();
      return true;
    } catch (e) {
      splitted = "";
      showKey(null);
      note(urlNote, String(e), true);
      void update();
      return false;
    }
  }
  url.addEventListener("change", () => void split());
  url.addEventListener("paste", () => setTimeout(() => void split()));

  // URL を打ってすぐ押したとき、押している間に欄が分かれてボタンがずれると、押したことにならない。欄を離れさせず、押した後で分ける
  for (const b of [addParam, call]) b.addEventListener("mousedown", (e) => e.preventDefault());
  addParam.addEventListener("click", () => {
    params.push({ name: "", value: "", arg: false, as: "" });
    drawParams();
    paramBox.querySelector<HTMLInputElement>(".param:last-child input")?.focus();
  });
  key.addEventListener("change", () => void update());

  call.addEventListener("click", async () => {
    if (!(await split())) {
      url.focus();
      return;
    }
    call.disabled = true;
    called = url.value;
    say(tx("呼んでいます…"));
    placeHead.hidden = true;
    const before = place()?.path;
    try {
      places = await invoke<Place[]>("api_try", { url: url.value, params: params.filter((p) => p.name.trim()).map((p) => [p.name.trim(), p.value]), key: chosenKey() });
      placeSelect.replaceChildren(...places.map((p, i) => el("option", { value: String(i), textContent: `${p.path || tx("返事そのもの")}（${tx("{0} 行", String(p.rows))}）` })));
      placeSelect.value = String(Math.max(0, places.findIndex((p) => p.path === before)));
      drawColumns();
    } catch (e) {
      places = [];
      placeSelect.replaceChildren();
      say(String(e), true);
    }
    call.disabled = false;
    // 定義の名前の案: URL の最後の部分（手で変えた名前は、変えない）
    if (defName.value === defFilled) defName.value = defFilled = plain(new URL(url.value).pathname.split("/").filter(Boolean).pop() ?? "");
    void update();
  });
  placeSelect.addEventListener("change", () => {
    drawColumns();
    void update();
  });

  /** 右の表: 列の候補を、1 行に 1 つ */
  function drawColumns() {
    const p = place();
    placeHead.hidden = !p;
    if (!p) return;
    const rows = p.columns.map((c) => {
      const now = chosen(p, c);
      const name = el("input", { type: "text", value: now.name, spellcheck: false });
      const type = el("select", {}, ...TYPES.map(([v, text]) => el("option", { value: v, textContent: `${v}（${text}）` })));
      type.value = now.type;
      const keep = () => {
        edits.set(`${p.path}\n${c[2]}`, { name: name.value, type: type.value });
        void update();
      };
      name.addEventListener("input", keep);
      type.addEventListener("change", keep);
      return el("tr", {}, el("td", {}, name), el("td", {}, type), el("td", { textContent: c[2], title: c[2] }), el("td", { textContent: c[3], title: c[3] }));
    });
    count.textContent = tx("{0} 列", String(p.columns.length));
    sample.replaceChildren(
      el("table", {}, el("thead", {}, el("tr", {}, ...[tx("列の名前"), tx("型"), tx("返事の中の場所"), tx("値の例")].map((t) => el("th", { textContent: t })))), el("tbody", {}, ...rows)),
    );
    sample.scrollTop = 0;
  }

  let defFilled = ""; // 自動で入れた定義の名前
  let libraryFilled = "";
  /** 選んだライブラリ（新しいフォルダなら undefined） */
  const library = () => (librarySelect.value === "" ? undefined : libraries[Number(librarySelect.value)]);
  const statement = () => (library() ? "" : `LIB ${libraryName.value.trim()} ${quoted(folder.value.trim().replace(/\\/g, "/"))};`);

  /** 今の欄（行にする所を選んだ後だけ） */
  function form(p: Place): ApiForm {
    const columns = p.columns.map((c) => ({ ...chosen(p, c), path: c[2] }));
    nameArgs(columns.map((c) => c.name.trim()));
    const given = params.filter((q) => q.name.trim());
    return {
      url: url.value.trim(),
      key: chosenKey(),
      args: given.filter((q) => q.arg).map((q) => [q.as.trim(), q.name.trim()]),
      params: given.filter((q) => !q.arg).map((q) => [q.name.trim(), q.value]),
      rows: p.path,
      columns: columns.map((c) => [c.name.trim(), c.type, c.path]),
    };
  }

  /** 保存する所の誤り（無ければ空） */
  async function placeProblem(): Promise<string> {
    const lib = library();
    const name = defName.value.trim();
    if (!lib) {
      const own = libraryName.value.trim();
      if (!folder.value.trim() || !own) return tx("保存するフォルダと、ライブラリ名を書いてください");
      if (used.includes(own.toLowerCase())) return tx("既にこのライブラリ名は使用されています。");
      const wrong = await problemOf(statement());
      if (wrong) return wrong;
    }
    if (!name) return tx("定義の名前を書いてください");
    if (lib) {
      const names = await invoke<string[]>("list_datasets", { source: at.source, folder: at.folder, library: lib.name }).catch((): string[] => []);
      if (names.some((n) => n.toLowerCase() === name.toLowerCase())) return tx("「{0}」は、もうあります（別の名前にしてください）", `${lib.name}.${name}`);
    }
    return "";
  }

  /** 今の欄から、定義の文を作り直す（誤りがあれば、下に出す） */
  let seq = 0;
  async function update() {
    const mine = ++seq;
    const p = place();
    made.hidden = saveBox.hidden = !p;
    newFolder.hidden = library() !== undefined;
    ok.disabled = true;
    if (!p) {
      problem.textContent = "";
      return;
    }
    const now = form(p);
    const keys = params.filter((q) => q.arg && q.name.trim()).map((q) => `${quoted(q.value)} -> ${q.as.trim()}`);
    usage.textContent = tx("スクリプトでは {0} で読めます", `STREAM ${library()?.name ?? (libraryName.value.trim() || tx("ライブラリ名"))}.${defName.value.trim() || tx("名前")}${keys.length ? ` key=(${keys.join(" ")})` : ""};`);
    let wrong = "";
    try {
      const text = await invoke<string>("api_def_text", { form: now });
      if (mine !== seq) return;
      preview.textContent = text;
      wrong = await placeProblem();
    } catch (e) {
      if (mine !== seq) return;
      preview.textContent = "";
      wrong = String(e);
    }
    if (mine !== seq) return;
    problem.textContent = wrong;
    ok.disabled = wrong !== "";
  }
  librarySelect.addEventListener("change", () => void update());
  for (const input of [libraryName, defName]) input.addEventListener("input", () => void update());
  const fillLibrary = () => {
    if (libraryName.value === libraryFilled) libraryName.value = libraryFilled = plain(folder.value.trim().replace(/\\/g, "/").replace(/\/+$/, "").split("/").pop() ?? "");
    void update();
  };
  folder.addEventListener("input", fillLibrary);
  pick.addEventListener("click", async () => {
    const picked = await invoke<string | null>("pick_library_folder", { folder: at.root }).catch(() => null);
    if (picked === null) return;
    folder.value = picked;
    fillLibrary();
  });

  return new Promise((resolve) => {
    let done: { statement: string } | null = null;
    ok.addEventListener("click", async () => {
      const p = place();
      if (!p) return;
      ok.disabled = true;
      const lib = library();
      try {
        // もうあるライブラリの場所には、ROOT の分が足してある
        await invoke("create_api_def", { folder: lib ? at.folder : at.root, libraryPath: lib ? lib.path : folder.value.trim(), name: defName.value.trim(), form: form(p) });
        done = { statement: statement() };
        dialog.close();
      } catch (e) {
        problem.textContent = String(e);
        ok.disabled = false;
      }
    });
    cancel.addEventListener("click", () => dialog.close());
    dialog.addEventListener("close", () => {
      dialog.remove();
      resolve(done);
    });
    note(urlNote, urlHint);
    showKey(null);
    drawParams();
    placeHead.hidden = true;
    say(waiting);
    document.body.append(dialog);
    dialog.showModal();
    url.focus();
  });
}
