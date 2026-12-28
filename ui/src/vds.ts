// ライブラリを右クリック →「新しい定義（.ysgio）を作る」のウインドウ。
// 欄を埋めると、定義の文（TOML）を Rust 側（etl_engine::vds_toml::new_def_text）が作る。TOML の決まりを覚えなくても作れる
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";

/** Rust 側に渡す、画面で入れたもの（ui/src-tauri/src/lib.rs の NewDef） */
interface NewDef {
  kind: "embedding";
  comment: string;
  model: string;
  model_path: string;
}

function el<K extends keyof HTMLElementTagNameMap>(tag: K, props: Partial<HTMLElementTagNameMap[K]> = {}, ...children: (Node | string)[]): HTMLElementTagNameMap[K] {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
}

/** 欄1つ（左に名前、右に入力、下に小さな説明） */
function field(label: string, input: HTMLElement, hint = ""): HTMLElement {
  const row = el("label", { className: "field" }, el("span", { className: "name", textContent: label }), input);
  if (hint) row.append(el("span", { className: "hint", textContent: hint }));
  return row;
}

/** ウインドウを開く。作ったら、作ったファイルの場所を返す（やめたら null）。folder は相対パスの基準 */
export function askNewDef(library: { name: string; path: string }, folder: string): Promise<string | null> {
  const name = el("input", { type: "text", placeholder: tx("例: 埋め込み") });
  const comment = el("input", { type: "text", placeholder: tx("例: 商品名を比べるためのモデル") });
  // 種類は、最初は選んでいない（名前と種類を決めると、右に設定の欄が開く）
  const embedRadio = el("input", { type: "radio", name: "vds-kind" });

  /** 番号つきの手順1つ */
  const step = (number: number, title: string, hint: string, ...children: Node[]) =>
    el("section", { className: "step" }, el("h3", {}, el("span", { className: "number", textContent: String(number) }), title, el("span", { className: "hint", textContent: hint })), ...children);
  // ---- 文の埋め込み ----
  const model = el("input", { type: "text", value: "minishlab/potion-multilingual-128M", placeholder: tx("作者/モデル名") });
  const modelPath = el("input", { type: "text", placeholder: tx("手で置いたモデルのフォルダ（定義のフォルダから見た場所）") });
  const embedPart = el(
    "div",
    { className: "part" },
    step(
      1,
      tx("モデル"),
      tx("名前かフォルダの、どちらか一方を書きます"),
      field(tx("モデルの名前"), model, tx("初めて使うときに取得します（送るのはモデルの名前だけ）。日本語を含む多言語用は minishlab/potion-multilingual-128M（約 500 MB）")),
      field(tx("または フォルダ"), modelPath, tx("ネットにつながらない PC 用。こちらを書くときは、モデルの名前を空にします")),
    ),
  );

  const text = el("pre", { className: "preview" });
  const problem = el("span", { className: "problem" });
  const ok = el("button", { type: "button", textContent: tx("作る") });
  const cancel = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  const lastNumber = el("span", { className: "number" });
  const lastStep = el("section", { className: "step" }, el("h3", {}, lastNumber, tx("確かめて作る"), el("span", { className: "hint", textContent: tx("この内容でファイルを作ります") })), text);
  // 左: 名前と種類。右: 種類ごとの設定を、上から順に（名前と種類を決めるまでは閉じている）
  const left = el(
    "div",
    { className: "left" },
    el("h3", {}, tx("はじめに")),
    el("label", { className: "stack" }, tx("定義の名前"), name, el("span", { className: "hint", textContent: tx("ファイルは「名前.ysgio」になります。スクリプトでは「ライブラリ.名前」で使います。") })),
    el("label", { className: "stack" }, tx("説明（省けます）"), comment, el("span", { className: "hint", textContent: tx("定義の先頭にコメントとして入ります") })),
    el("div", { className: "stack" }, tx("種類"), el("label", { className: "kind" }, embedRadio, tx(" 文の埋め込み"), el("span", { className: "hint", textContent: tx("文字列をベクトルにするモデルを指す") }))),
  );
  const waiting = el("div", { className: "waiting", textContent: tx("← 定義の名前を書き、種類を選ぶと、ここに設定の欄が開きます") });
  const right = el("div", { className: "right" }, waiting, embedPart, lastStep);
  const dialog = el(
    "dialog",
    { className: "lookup vds" },
    el("h2", {}, tx(`新しい定義（.ysgio）を作る — ライブラリ {0}`, library.name)),
    el("div", { className: "panes" }, left, right),
    el("div", { className: "foot" }, problem, ok),
    cancel,
  );

  const form = (): NewDef => ({
    kind: "embedding",
    comment: comment.value,
    model: model.value,
    model_path: modelPath.value,
  });

  let seq = 0; // 古い答えが後から届いても使わないための番号
  let valid = false;
  async function preview() {
    const mine = ++seq;
    // 名前と種類が決まるまで、右の欄は閉じておく
    const ready = name.value.trim() !== "" && embedRadio.checked;
    dialog.classList.toggle("open", ready);
    waiting.hidden = ready;
    embedPart.hidden = !ready;
    lastStep.hidden = !ready;
    lastNumber.textContent = "2";
    if (!ready) {
      valid = false;
      ok.disabled = true;
      problem.textContent = "";
      return;
    }
    try {
      const made = await invoke<string>("new_def_text", { def: form() });
      if (mine !== seq) return;
      text.textContent = made;
      valid = true;
      problem.textContent = "";
    } catch (e) {
      if (mine !== seq) return;
      valid = false;
      problem.textContent = String(e);
    }
    ok.disabled = !valid;
  }
  dialog.addEventListener("input", preview);
  dialog.addEventListener("change", preview);

  return new Promise((resolve) => {
    let created: string | null = null;
    ok.addEventListener("click", async () => {
      ok.disabled = true;
      try {
        created = await invoke<string>("create_new_def", { folder, libraryPath: library.path, name: name.value, def: form() });
        dialog.close();
      } catch (e) {
        problem.textContent = String(e);
        ok.disabled = false;
      }
    });
    cancel.addEventListener("click", () => dialog.close());
    dialog.addEventListener("close", () => {
      dialog.remove();
      resolve(created);
    });
    document.body.append(dialog);
    dialog.showModal();
    preview();
    name.focus();
  });
}

/** メニューの項目: [名前, 選んだときの動き]。動きの代わりに項目の並びを書くと、右に開く下のメニューになる */
export type MenuItem = [string, (() => void) | MenuItem[]];

/** 右クリックの「名前をコピー」。データセット（ライブラリ名.名前）は、スクリプトにそのまま貼れる形（要れば引用符で囲む）にする */
export function copyName(name: string, dataset = false): MenuItem {
  const copy = async () => navigator.clipboard.writeText(dataset ? await invoke<string>("written_name", { dataset: name }) : name);
  return [tx("名前をコピー"), () => void copy().catch((e) => window.alert(tx("コピーできませんでした: ") + String(e)))];
}

/** 右クリックのメニューを出す（項目を選ぶか、ほかの場所を押すと消える） */
export function showMenu(x: number, y: number, items: MenuItem[]) {
  document.querySelector(".context-menu")?.remove();
  const fill = (menu: HTMLElement, items: MenuItem[]) => {
    for (const [label, run] of items) {
      const item = el("button", { type: "button", textContent: label });
      if (Array.isArray(run)) {
        // 下のメニューのある項目: マウスを置くか、押すと、右に開く（同じ段のほかの下のメニューは閉じる）
        item.classList.add("more");
        const open = () => {
          if (item.classList.contains("open")) return;
          for (const other of menu.querySelectorAll(":scope > .context-menu")) other.remove();
          for (const other of menu.querySelectorAll(":scope > button.open")) other.classList.remove("open");
          item.classList.add("open");
          const sub = el("div", { className: "context-menu" });
          fill(sub, run);
          const at = item.getBoundingClientRect();
          sub.style.left = `${at.right}px`;
          sub.style.top = `${at.top - 4}px`;
          menu.append(sub);
        };
        item.addEventListener("mouseenter", open);
        item.addEventListener("click", open);
      } else {
        item.addEventListener("mouseenter", () => {
          for (const other of menu.querySelectorAll(":scope > .context-menu")) other.remove();
          for (const other of menu.querySelectorAll(":scope > button.open")) other.classList.remove("open");
        });
        item.addEventListener("click", () => {
          root.remove();
          run();
        });
      }
      menu.append(item);
    }
  };
  const root = el("div", { className: "context-menu" });
  const menu = root;
  fill(root, items);
  menu.style.left = `${x}px`;
  menu.style.top = `${y}px`;
  document.body.append(menu);
  const close = (e: Event) => {
    if (e.target instanceof Node && menu.contains(e.target)) return;
    menu.remove();
    document.removeEventListener("mousedown", close, true);
    document.removeEventListener("keydown", close, true);
  };
  document.addEventListener("mousedown", close, true);
  document.addEventListener("keydown", close, true);
}
