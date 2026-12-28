// 「API キーの管理」のウインドウ（ヘルプ → API キーの管理…）。API キーは、ここでまとめてしまう・消す（今は Claude の 1 つ）。しまうのは Rust 側（ui/src-tauri/src/keys.rs）で、
// 画面には、入れている間のほかはキーを残さない（localStorage にも書かない）
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";

function el<K extends keyof HTMLElementTagNameMap>(tag: K, props: Partial<HTMLElementTagNameMap[K]> = {}, ...children: (Node | string)[]): HTMLElementTagNameMap[K] {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
}

/** 並べるキー（上から順）。id は Rust 側（keys.rs の COMPANIES）と同じ名前。ready が false のものは、まだ使う機能が無いので、登録できない */
const KEYS: { id: string; name: string; use: string; placeholder: string; ready: boolean }[] = [
  { id: "claude", name: "Claude", use: tx("「AI に相談」で、Claude に直接送るときに使います（キーは Claude Console で作ります）"), placeholder: "sk-ant-…", ready: true },
  { id: "openai", name: "OpenAI", use: tx("文の埋め込み（Embeddings）に使う予定です"), placeholder: "sk-…", ready: false },
  { id: "youtube", name: "YouTube Data API", use: tx("youtube.comments・youtube.videos で、動画のコメントや情報を読むときに使います（キーは Google Cloud Console で作ります）"), placeholder: "AIza…", ready: true },
];

/** ウインドウを作り、開く関数を返す。changed は閉じたときに呼ぶ */
export function createKeyDialog(changed: () => void): () => void {
  const message = el("span", { className: "problem" });
  const close = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  const say = (text: string, error = false) => {
    message.textContent = text;
    message.className = error ? "problem error" : "problem";
  };

  // 1 つのキーが 1 行: 状態の印（登録中は緑の ●）・名前と使いみち・キーを入れる欄・登録・削除
  const rows = KEYS.map((k) => {
    const dot = el("span", { className: "dot" });
    const state = el("span", { className: "state" });
    const input = el("input", { type: "password", placeholder: k.placeholder, autocomplete: "off", spellcheck: false, disabled: !k.ready });
    const save = el("button", { type: "button", textContent: tx("登録"), disabled: !k.ready });
    const remove = el("button", { type: "button", textContent: tx("削除"), disabled: true });
    const row = el("div", { className: k.ready ? "key-row" : "key-row soon" }, dot, el("div", { className: "who" }, el("b", {}, k.name), state, el("div", { className: "hint", textContent: k.use })), input, save, remove);
    /** 状態を出し直す（has: 登録してあるか） */
    const show = (has: boolean) => {
      row.classList.toggle("on", has);
      dot.title = state.textContent = !k.ready ? tx("対応予定") : has ? tx("登録中") : tx("未登録");
      input.placeholder = has ? tx("入れ直すと、新しいキーに置き換えます") : k.placeholder;
      remove.disabled = !has;
    };
    show(false);
    /** 命令を実行して、状態を出し直す */
    const run = async (command: string, args: Record<string, unknown>, done: string) => {
      try {
        await invoke(command, { company: k.id, ...args });
        input.value = "";
        await refresh();
        say(`${k.name}: ${done}`);
      } catch (e) {
        say(`${k.name}: ${String(e)}`, true);
      }
    };
    save.addEventListener("click", () => run("save_key", { key: input.value }, tx("登録しました")));
    remove.addEventListener("click", () => run("delete_key", {}, tx("削除しました")));
    input.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && !e.isComposing) save.click();
    });
    return { id: k.id, row, input, show };
  });
  async function refresh() {
    const states = new Map(await invoke<[string, boolean][]>("key_states"));
    for (const r of rows) r.show(states.get(r.id) ?? false);
  }

  const dialog = el(
    "dialog",
    { className: "lookup key" },
    el("h2", {}, tx("API キーの管理")),
    el("div", { className: "key-list" }, ...rows.map((r) => r.row)),
    el("p", { className: "note" }, tx("キーは、この PC の資格情報の保管場所にしまい、ファイルには書きません。登録した後は、画面にも出しません。")),
    el("div", { className: "foot" }, message),
    close,
  );
  document.body.append(dialog);
  close.addEventListener("click", () => dialog.close());
  dialog.addEventListener("close", () => {
    for (const r of rows) r.input.value = "";
    changed();
  });

  return () => {
    say("");
    refresh().catch((e) => say(String(e), true));
    dialog.showModal();
    rows[0].input.focus();
  };
}
