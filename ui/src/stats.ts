import { tx } from "./i18n";
// 「統計」のタブのツリー: ステップの下に、文ごとの行数・読込サイズ・メモリ・時間を出す。
// 数値はエンジンが文ごとにまとめたもの（src/report.rs の nodes）。文章（ログと同じ）は「くわしい記録」の中

/** 数値1つ（Rust 側の MetricReply） */
interface Metric {
  name: string;
  shown: string;
  /** 全体 of に対する割合。level は plain（内訳）か、メモリの予算に対する余裕（safe / near / over） */
  share: { ratio: number; of: string; level: "plain" | "safe" | "near" | "over" } | null;
}

/** 文1つ分の統計（Rust 側の NodeReply） */
export interface StatNode {
  /** 文の行（ステップ全体のことなら null） */
  line: number | null;
  title: string;
  /** STREAM が 0。FOREACH の中の文は1つずつ深くなる */
  depth: number;
  metrics: Metric[];
  texts: string[];
}

function el<K extends keyof HTMLElementTagNameMap>(tag: K, text = "", cls = ""): HTMLElementTagNameMap[K] {
  const e = document.createElement(tag);
  e.textContent = text;
  if (cls) e.className = cls;
  return e;
}

const MEANING = {
  plain: "",
  safe: tx("メモリの予算に、まだ余裕があります"),
  near: tx("メモリの予算に近づいています。データが増えると、ディスクに書き出しながら続けるので遅くなります"),
  over: tx("メモリの予算を超えたので、ディスクに書き出しながら続けました（結果は同じです）"),
};

type Share = NonNullable<Metric["share"]>;

function bar(share: Share): HTMLElement {
  const back = el("span", "", "bar-back");
  const fill = el("span", "", "bar-fill " + share.level);
  fill.style.width = Math.min(100, share.ratio * 100) + "%";
  back.append(fill);
  return back;
}

const percentText = (ratio: number) => (ratio > 0 && ratio < 0.01 ? tx("1% 未満") : `${Math.round(ratio * 100)}%`);

/** 数値を1列に続ける（閉じたとき） */
function chips(metrics: Metric[]): HTMLElement {
  const out = el("span", "", "metrics");
  for (const { name, shown, share } of metrics) {
    const chip = el("span", name + " ", "metric");
    if (share) {
      chip.append(bar(share), el("b", percentText(share.ratio), share.level), ` ${shown} / ${share.of}`);
      chip.title = MEANING[share.level];
    } else {
      chip.append(el("b", shown));
    }
    out.append(chip);
  }
  return out;
}

/** 割合の文: 「全5列 のうち 40%」「全2.2 KB のうち 68%」（日本語の単位の前の空白は詰める）。フロー図の吹き出しも同じ文 */
export function shareText(of: string, percent: string): string {
  return tx(`全{0} のうち {1}`, of.replace(/ (?=[^A-Za-z])/, ""), percent);
}

/** 数値を1行ずつ並べる。深さが違う文の間でも、値と横棒の位置をそろえる（styles.css の --depth） */
function rows(metrics: Metric[]): HTMLElement {
  const out = el("div", "", "stat-rows");
  for (const { name, shown, share } of metrics) {
    const row = el("div", "", "stat-row");
    row.append(el("span", name, "stat-name"), el("b", shown));
    if (share) {
      row.append(bar(share), el("span", shareText(share.of, percentText(share.ratio)), share.level));
      row.title = MEANING[share.level];
    }
    out.append(row);
  }
  return out;
}

const FOLDED = "statsFolded"; // 1列にまとめて見るか（覚えておく）

/** 数値を全部開く・短くまとめるボタン */
export function foldButton(pane: HTMLElement): HTMLElement {
  const b = el("button", "", "stat-fold");
  const show = () => (b.textContent = localStorage.getItem(FOLDED) ? tx("1行ずつ並べる") : tx("短くまとめる"));
  b.addEventListener("click", () => {
    if (localStorage.getItem(FOLDED)) localStorage.removeItem(FOLDED);
    else localStorage.setItem(FOLDED, "1");
    for (const d of pane.querySelectorAll<HTMLDetailsElement>(".stat")) d.open = !localStorage.getItem(FOLDED);
    show();
  });
  show();
  return b;
}

/** 文1つ。開くと数値を1行ずつ、閉じると1列に出す。ログの文章は「くわしい記録」の中 */
function item(title: HTMLElement, node: StatNode, depth: number): HTMLElement {
  const d = el("details", "", "stat");
  d.open = !localStorage.getItem(FOLDED);
  d.style.setProperty("--depth", String(depth));
  const head = el("summary");
  head.append(title, chips(node.metrics));
  d.append(head, rows(node.metrics));
  if (node.texts.length) {
    const texts = el("details", "", "stat-texts");
    texts.append(el("summary", tx("くわしい記録")), ...node.texts.map((t) => el("pre", t)));
    d.append(texts);
  }
  return d;
}

/** ステップ1つのツリー。行番号を押すと jump を呼ぶ */
export function renderStats(title: string, nodes: StatNode[], jump: (line: number) => void): HTMLElement {
  const step = el("details", "", "stat-step");
  step.open = true;
  const whole = nodes.find((n) => n.line === null);
  const head = el("summary");
  head.append(el("strong", title), chips(whole?.metrics.slice(0, 1) ?? [])); // 合計時間
  step.append(head);
  // 全体を先に、続いて文の順
  for (const node of [...nodes].sort((a, b) => Number(a.line !== null) - Number(b.line !== null))) {
    const name = el("span");
    if (node.line === null) {
      name.append(el("b", tx("ステップ全体")));
    } else {
      const line = node.line;
      const link = el("button", tx(`{0}行目`, line), "stat-line");
      link.title = tx("この行へ移る");
      link.addEventListener("click", (e) => {
        e.preventDefault(); // 開け閉めはしない
        jump(line);
      });
      name.append(el("b", node.title), " ", link);
    }
    step.append(item(name, node, node.depth + 1));
  }
  return step;
}
