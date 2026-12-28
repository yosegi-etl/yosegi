import { invoke } from "@tauri-apps/api/core";
import { tx } from "./i18n";
// 「バインドログ」のタブ: 宣言したバインド変数の、版ごとの値（横に変数、縦に版: 初期値・版2・版3 …）。
// 版は変数ごとに数える（STREAM bind.名前 version=番号; の番号と同じ）

function el(tag: string, text = "", cls = ""): HTMLElement {
  const e = document.createElement(tag);
  e.textContent = text;
  if (cls) e.className = cls;
  return e;
}

/** 1 つの欄に、1 行に 1 つずつ出す値の数（残りは、数だけ出す。値の数に上限は無いので、欄が縦に伸びすぎないように） */
const SHOWN = 10;

export function createBindLog(pane: HTMLElement, source: () => string) {
  let seq = 0; // 古い答えが後から届いても使わないための番号

  // values は先頭の何個かだけ（裏で切ってある）。total が、全部の数
  const cell = ([values, total]: [string[], number], latest: boolean) => {
    const td = el("td", "", latest ? "latest" : "");
    if (!values.length) td.append(el("span", tx("（空）"), "null"));
    else {
      td.textContent = values.slice(0, SHOWN).join("\n");
      if (total > SHOWN) td.append("\n", el("span", tx(`… ほか {0} 個（全部で {1} 個）`, (total - SHOWN).toLocaleString(), total.toLocaleString()), "more"));
    }
    td.title = values.join("\n") + (total > values.length ? "\n" + tx(`… ほか {0} 個`, (total - values.length).toLocaleString()) : "");
    return td;
  };

  return {
    /** 今の中身を読んで、出し直す */
    async reload() {
      const mine = ++seq;
      let rows: [string, [string[], number][]][] | null;
      try {
        rows = await invoke("bind_history", { source: source() });
      } catch (e) {
        if (mine === seq) pane.replaceChildren(el("div", String(e), "error"));
        return;
      }
      if (mine !== seq || (rows === null && pane.childElementCount)) return;
      if (!rows?.length) {
        pane.replaceChildren(el("div", tx("バインド変数がありません（BIND 型 名前 = 初期値; で宣言します）"), "note"));
        return;
      }
      const most = Math.max(1, ...rows.map(([, versions]) => versions.length));
      const head = el("tr");
      head.append(el("th", tx("版")), ...rows.map(([name]) => el("th", "@" + name)));
      const body = Array.from({ length: most }, (_, i) => {
        const tr = el("tr");
        tr.append(el("th", i === 0 ? tx("初期値") : tx(`版{0}`, i + 1)));
        for (const [, versions] of rows) tr.append(i < versions.length ? cell(versions[i], i === versions.length - 1) : el("td"));
        return tr;
      });
      const table = el("table", "", "bind-log");
      const thead = el("thead");
      const tbody = el("tbody");
      thead.append(head);
      tbody.append(...body);
      table.append(thead, tbody);
      pane.replaceChildren(table);
    },
  };
}
