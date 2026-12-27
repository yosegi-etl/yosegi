// 「ヘルプ → ライセンス情報」の画面: このアプリに組み込んでいる部品（Rust のクレートと JavaScript のパッケージ）の、
// 名前・版・ライセンスと、ライセンスの文面。
// 一覧は scripts/licenses.py が作る（ui/public/licenses.json）。大きいので、画面を開いたときに読む
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { el } from "./grid";

interface Package {
  kind: string;
  name: string;
  version: string;
  license: string;
  url: string;
  /** ライセンスのファイル: [ファイルの名前, texts の中の番号] */
  files: [string, number][];
}

interface Licenses {
  packages: Package[];
  texts: string[];
}

let loaded: Promise<Licenses> | null = null;

export function showLicenses() {
  const dialog = el("dialog", "", "properties licenses");
  const filter = el("input");
  filter.placeholder = tx("名前・ライセンスで探す（例: MIT、arrow）");
  const count = el("span", "", "count");
  const bar = el("div", "", "bar");
  bar.append(filter, count);
  const list = el("div", "", "list");
  const detail = el("div", "", "detail");
  const panes = el("div", "", "panes");
  panes.append(list, detail);
  const close = el("button", tx("閉じる"));
  close.addEventListener("click", () => dialog.close());
  const foot = el("div", "", "foot");
  foot.append(close);
  // いちばん上: このアプリ自身のこと
  const about = el("table", "", "facts about");
  const body = el("div", "", "body");
  body.append(
    el("h3", tx("このアプリ")),
    about,
    el("h3", tx("組み込んでいる部品")),
    el("p", tx("このアプリは、次のオープンソースの部品を組み込んでいます。それぞれの部品は、その部品のライセンスで提供されています。"), "lead"),
    bar,
    panes,
  );
  dialog.append(el("h2", tx("バージョンとライセンス情報")), body, foot);
  invoke<[string, string, string, string]>("app_info")
    .then(([name, version, description, tauri]) => {
      for (const [k, v] of [
        [tx("名前"), name],
        [tx("版"), version],
        [tx("説明"), description],
        [tx("土台"), `Tauri ${tauri}（画面は、この PC の WebView2 で出しています）`],
      ]) {
        const tr = el("tr");
        tr.append(el("th", k), el("td", v));
        about.append(tr);
      }
    })
    .catch(() => {});
  dialog.addEventListener("close", () => dialog.remove());
  // 外側（暗い所）を押しても閉じる
  dialog.addEventListener("mousedown", (e) => {
    if (e.target === dialog) dialog.close();
  });
  list.append(el("p", tx("読み込み中…"), "none"));
  document.body.append(dialog);
  dialog.showModal();

  loaded ??= fetch("/licenses.json").then((r) => {
    if (!r.ok) throw new Error(tx(`licenses.json を読めません（{0}）`, r.status));
    return r.json() as Promise<Licenses>;
  });
  loaded
    .then((data) => {
      let selected: Package | null = null;

      function show(p: Package) {
        selected = p;
        for (const row of list.querySelectorAll("tr")) row.classList.toggle("active", (row as HTMLElement).dataset.id === id(p));
        const facts = el("table", "", "facts");
        const fact = (name: string, value: string) => {
          const tr = el("tr");
          tr.append(el("th", name), el("td", value));
          facts.append(tr);
        };
        fact(tx("種類"), p.kind === "Rust" ? tx("Rust のクレート") : tx("JavaScript のパッケージ"));
        fact(tx("ライセンス"), p.license);
        fact(tx("入手先"), p.url);
        const out: HTMLElement[] = [el("h3", `${p.name} ${p.version}`), facts];
        if (!p.files.length) out.push(el("p", tx("この部品には、ライセンスの文面のファイルが付いていません。上の「ライセンス」の名前と、入手先を見てください。"), "none"));
        for (const [file, text] of p.files) out.push(el("h4", file), el("pre", data.texts[text]));
        detail.replaceChildren(...out);
        detail.scrollTop = 0;
      }

      const id = (p: Package) => `${p.kind} ${p.name} ${p.version}`;

      function draw() {
        const words = filter.value.toLowerCase().split(/\s+/).filter(Boolean);
        const shown = data.packages.filter((p) => words.every((w) => `${p.name} ${p.license} ${p.kind}`.toLowerCase().includes(w)));
        count.textContent = tx(`{0} / {1} 個`, shown.length.toLocaleString(), data.packages.length.toLocaleString());
        const table = el("table", "", "columns");
        const head = el("tr");
        head.append(el("th", tx("名前")), el("th", tx("版")), el("th", tx("ライセンス")));
        table.append(head);
        for (const p of shown) {
          const tr = el("tr", "", selected && id(selected) === id(p) ? "active" : "");
          tr.dataset.id = id(p);
          tr.append(el("td", p.name), el("td", p.version), el("td", p.license));
          tr.addEventListener("click", () => show(p));
          table.append(tr);
        }
        list.replaceChildren(table);
      }

      filter.addEventListener("input", draw);
      draw();
      if (data.packages.length) show(data.packages[0]);
      filter.focus();
    })
    .catch((e) => {
      loaded = null;
      list.replaceChildren(el("p", tx("ライセンスの一覧を読めませんでした: ") + String(e), "error"));
    });
}
