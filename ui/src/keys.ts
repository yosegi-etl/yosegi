// 「API キーの管理」のウインドウ（ヘルプ → API キーの管理…）。API キーは、ここでまとめてしまう・消す（今は Claude の 1 つ）。しまうのは Rust 側（ui/src-tauri/src/keys.rs）で、
// 画面には、入れている間のほかはキーを残さない（localStorage にも書かない）
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";

function el<K extends keyof HTMLElementTagNameMap>(tag: K, props: Partial<HTMLElementTagNameMap[K]> = {}, ...children: (Node | string)[]): HTMLElementTagNameMap[K] {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
}

/** ウインドウを作り、開く関数を返す。changed は閉じたときに呼ぶ */
export function createKeyDialog(changed: () => void): () => void {
  const state = el("p");
  const input = el("input", { type: "password", placeholder: "sk-ant-…", autocomplete: "off", spellcheck: false });
  const message = el("span", { className: "problem" });
  const save = el("button", { textContent: tx("しまう") });
  const remove = el("button", { textContent: tx("消す") });
  const close = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  const dialog = el(
    "dialog",
    { className: "lookup key" },
    el("h2", {}, tx("API キーの管理")),
    el("h3", {}, "Claude", el("span", { className: "hint", textContent: tx("「AI に相談」で、Claude に直接送るときに使います") })),
    state,
    input,
    el("p", { className: "note" }, tx("キーは Claude Console（platform.claude.com）で作ります。この PC の資格情報の保管場所にしまい、ファイルには書きません。しまった後は、画面にも出しません。")),
    el("div", { className: "foot" }, message, remove, save),
    close,
  );
  document.body.append(dialog);

  const say = (text: string, error = false) => {
    message.textContent = text;
    message.className = error ? "problem error" : "problem";
  };
  async function refresh() {
    const has = await invoke<boolean>("has_key");
    state.textContent = has ? tx("キーはしまってあります。入れ直すと、新しいキーに置き換えます。") : tx("キーはまだありません。");
    remove.disabled = !has;
  }
  /** 命令を実行して、今の状態を出し直す */
  async function run(command: string, args: Record<string, unknown>, done: string) {
    try {
      await invoke(command, args);
      input.value = "";
      await refresh();
      say(done);
    } catch (e) {
      say(String(e), true);
    }
  }
  save.addEventListener("click", () => run("save_key", { key: input.value }, tx("しまいました")));
  remove.addEventListener("click", () => run("delete_key", {}, tx("消しました")));
  input.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.isComposing) save.click();
  });
  close.addEventListener("click", () => dialog.close());
  dialog.addEventListener("close", () => {
    input.value = "";
    changed();
  });

  return () => {
    say("");
    state.textContent = "";
    refresh().catch((e) => say(String(e), true));
    dialog.showModal();
    input.focus();
  };
}
