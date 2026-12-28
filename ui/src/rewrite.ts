// 「AI の返事」のウインドウ。返事を貼ると書き換えを拾い、直す前と後を並べて見せ、選んだものだけを当てる。
// 返事の読み取りと、当たる所を探すのは Rust 側（etl_engine::rewrite。形はリファレンス 22.4）
import { tx } from "./i18n";
import { Channel, invoke } from "@tauri-apps/api/core";
import { monaco } from "./editor";

/** Rust 側の find_rewrites が返す書き換え（ui/src-tauri/src/lib.rs の RewriteReply） */
interface Rewrite {
  edit: { start: [number, number]; end: [number, number]; text: string; result: string; notes: string[] } | null;
  error: string | null;
}

function el<K extends keyof HTMLElementTagNameMap>(tag: K, props: Partial<HTMLElementTagNameMap[K]> = {}, ...children: (Node | string)[]): HTMLElementTagNameMap[K] {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
}

/** ウインドウを作る。open は貼り付けるために開く、ask は AI に送って返事を待つ（null なら見本の返事） */
export function createRewrite(editor: monaco.editor.IStandaloneCodeEditor): { open: () => void; ask: (markdown: string | null) => Promise<void> } {
  const reply = el("textarea", { className: "reply", placeholder: tx("AI の返事を、丸ごと貼ってください（書き換えだけを拾います）") });
  const choices = el("div", { className: "choices" });
  const diffEl = el("div", { className: "diff" });
  const message = el("span", { className: "problem" });
  const cost = el("div", { className: "note" });
  const stop = el("button", { textContent: tx("■ 返事を止める"), hidden: true });
  const apply = el("button", { textContent: tx("この書き換えを当てる") });
  const close = el("button", { type: "button", className: "close", textContent: "×", title: tx("閉じる") });
  const dialog = el("dialog", { className: "lookup ask rewrite" }, el("h2", {}, tx("AI の返事")), reply, choices, diffEl, cost, el("div", { className: "foot" }, message, stop, apply), close);
  document.body.append(dialog);

  // 左が今のスクリプト、右が当てた後
  const before = monaco.editor.createModel("", "etl");
  const after = monaco.editor.createModel("", "etl");
  const diff = monaco.editor.createDiffEditor(diffEl, {
    automaticLayout: true,
    readOnly: true,
    renderSideBySide: true,
    wordWrap: "on", // 長い行の、変わった所が隠れないように
    diffWordWrap: "on",
    useInlineViewWhenSpaceIsLimited: false,
    fontFamily: '"BIZ UDGothic", "MS Gothic", monospace',
    fontSize: 13,
    minimap: { enabled: false },
    scrollBeyondLastLine: false,
    unicodeHighlight: { ambiguousCharacters: false, invisibleCharacters: false, nonBasicASCII: false },
  });
  diff.setModel({ original: before, modified: after });

  let found: Rewrite[] = [];
  let selected = -1;
  let source = ""; // found を調べたときのスクリプト
  let seq = 0;

  function select(i: number) {
    selected = i;
    [...choices.children].forEach((b, n) => b.classList.toggle("active", n === i));
    const r = found[i];
    before.setValue(source);
    after.setValue(r?.edit ? r.edit.result : source);
    if (r?.edit) diff.getModifiedEditor().revealLineInCenter(r.edit.start[0]);
    message.className = r?.error ? "problem error" : "problem";
    message.textContent = r ? (r.error ?? r.edit!.notes.join(" ／ ")) : reply.value.trim() ? tx("書き換えは見つかりませんでした") : "";
    apply.disabled = !r?.edit;
  }

  /** 返事を読み直す。keep なら、選んでいた書き換えのまま */
  async function update(keep = false) {
    const mine = ++seq;
    const now = editor.getValue();
    let list: Rewrite[];
    try {
      list = await invoke<Rewrite[]>("find_rewrites", { source: now, reply: reply.value });
    } catch (e) {
      if (mine !== seq) return;
      message.className = "problem error";
      message.textContent = tx("返事を読めませんでした: ") + String(e);
      return;
    }
    if (mine !== seq) return;
    found = list;
    source = now;
    choices.replaceChildren(
      ...found.map((r, i) => {
        const b = el("button", { textContent: `${i + 1}. ${r.edit ? tx(`{0}行目`, r.edit.start[0]) : tx("当てられません")}`, className: r.edit ? "" : "cannot" });
        b.addEventListener("click", () => select(i));
        return b;
      }),
    );
    const first = found.findIndex((r) => r.edit);
    select(keep ? selected : first >= 0 ? first : found.length ? 0 : -1);
  }

  reply.addEventListener("input", () => {
    apply.disabled = true;
    update();
  });
  apply.addEventListener("click", async () => {
    const edit = found[selected]?.edit;
    if (!edit) return;
    message.className = "problem error";
    if (editor.getOption(monaco.editor.EditorOption.readOnly)) {
      message.textContent = tx("デバッグの間は当てられません（停止は Shift+F5）");
      return;
    }
    if (editor.getValue() !== source) return update(true); // 見せたものと違うスクリプトには当てない
    editor.pushUndoStop(); // Ctrl+Z の1回で戻るように区切る
    editor.executeEdits("ai-rewrite", [{ range: new monaco.Range(edit.start[0], edit.start[1], edit.end[0], edit.end[1]), text: edit.text }]);
    editor.pushUndoStop();
    editor.revealLineInCenterIfOutsideViewport(edit.start[0]);
    await update(true);
    message.className = "problem";
    message.textContent = tx("当てました（元に戻すのは、閉じてから Ctrl+Z）");
  });
  close.addEventListener("click", () => dialog.close());
  stop.addEventListener("click", () => invoke("stop_ai"));
  dialog.addEventListener("close", () => {
    if (!stop.hidden) invoke("stop_ai"); // 閉じたら、続きは受け取らない
    editor.focus();
  });

  let asking = 0; // 今の相談の番号（前の相談の返事が後から届いても使わない）
  async function ask(markdown: string | null) {
    const mine = ++asking;
    seq++; // 前の返事を読んでいる途中なら捨てる
    found = [];
    source = editor.getValue();
    choices.replaceChildren();
    reply.value = "";
    select(-1);
    reply.readOnly = true;
    stop.hidden = false;
    cost.textContent = "";
    message.textContent = markdown === null ? tx("見本の返事を待っています…") : tx("Claude の返事を待っています…（考えている間は、しばらく何も出ません）");
    dialog.showModal();
    const channel = new Channel<string>();
    let receiving = true;
    channel.onmessage = (text) => {
      if (!receiving || mine !== asking) return;
      // 下まで見ているときだけ、続きに合わせて送る
      const follow = reply.scrollTop + reply.clientHeight >= reply.scrollHeight - 8;
      reply.value += text;
      if (follow) reply.scrollTop = reply.scrollHeight;
    };
    let failed = "";
    let done = false;
    try {
      const all = await invoke<{ text: string; done: boolean; problem: string | null; cost: string | null }>("ask_ai", { source, markdown, reply: channel });
      if (mine !== asking) return;
      done = all.done;
      reply.value = all.text;
      failed = all.problem ?? "";
      cost.textContent = all.cost ?? (markdown !== null && !done ? tx("返事が始まる前に止めましたが、送った分の費用がかかることがあります") : "");
    } catch (e) {
      if (mine !== asking) return;
      failed = String(e);
    }
    receiving = false;
    reply.readOnly = false;
    stop.hidden = true;
    await update();
    if (failed || !done) {
      message.className = "problem error";
      message.textContent = failed || tx("返事を途中で止めました");
    }
  }

  return {
    open() {
      cost.textContent = "";
      dialog.showModal();
      update();
      reply.select();
    },
    ask,
  };
}
