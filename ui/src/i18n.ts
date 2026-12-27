// 画面の言葉（ヘルプ → 言語）。基準は日本語で、コードには日本語の文をそのまま書き、tx( ) で包む。
// 英語のときは、en.ts の表から、日本語の文をキーにして引く（表に無い文は、日本語のまま出す）。
// 値を埋め込む文は、tx("ステップ {0}（{1} 行目）", 番号, 行) のように、{0}・{1}… の場所に入れる。
// 言語を変えたら、画面を読み直す（main.ts の setLanguage）。エンジンが作る文（エラー・統計・ホバーの説明）は、まだ日本語のまま。
import { EN } from "./en";

export type Language = "ja" | "en";

/** 今の言語（起動したときに決まる） */
export const language: Language = localStorage.getItem("language") === "en" ? "en" : "ja";

/** 画面に出す文を、今の言語にする */
export function tx(text: string, ...args: unknown[]): string {
  const base = language === "en" ? (EN[text] ?? text) : text;
  return args.length ? base.replace(/\{(\d+)\}/g, (whole, i) => (Number(i) < args.length ? String(args[Number(i)]) : whole)) : base;
}

/** index.html に直接書いてある文（文字・title・aria-label・placeholder）を、今の言語にする。起動したときに 1 回呼ぶ */
export function translatePage(root: ParentNode = document) {
  if (language === "ja") return;
  const walker = document.createTreeWalker(root as Node, NodeFilter.SHOW_TEXT);
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    const text = node.textContent ?? "";
    const found = EN[text.trim()];
    if (found !== undefined) node.textContent = text.replace(text.trim(), found);
  }
  for (const e of root.querySelectorAll<HTMLElement>("[title], [aria-label], [placeholder]")) {
    for (const name of ["title", "aria-label", "placeholder"]) {
      const found = EN[e.getAttribute(name) ?? ""];
      if (found !== undefined) e.setAttribute(name, found);
    }
  }
}
