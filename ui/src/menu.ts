// 上のメニューバー。項目は main.ts が渡す（ここは、開け閉めと見た目だけ）

/** メニューの項目。"-" は区切りの線 */
export type MenuItem =
  | "-"
  | {
      label: string;
      /** 右に出すキー（「F5」など。出すだけで、キーの受け取りは別） */
      key?: string;
      run: () => void;
      /** チェックの付く項目なら、今チェックが付いているか */
      checked?: () => boolean;
      /** 今は選べないなら true */
      disabled?: () => boolean;
    }
  | {
      label: string;
      /** 右に開く、下の段のメニュー（マウスを乗せるか、押すと開く） */
      items: MenuItem[];
    };

/** bar にメニューを並べる。開いている間は、隣の見出しにマウスを乗せると、そちらに切り替わる */
/** 項目は、並びそのものか、開くたびに並びを作る関数（中身が変わるメニュー） */
export function createMenuBar(bar: HTMLElement, menus: [string, MenuItem[] | (() => MenuItem[])][]) {
  let open: { head: HTMLElement; list: HTMLElement } | null = null;
  let lists: HTMLElement[] = []; // 開いている並び（上の段から順。下の段のメニューを開くと増える）
  const closeFrom = (depth: number) => {
    for (const l of lists.splice(depth)) l.remove();
  };
  const close = () => {
    closeFrom(0);
    open?.head.classList.remove("open");
    open = null;
  };
  /** 項目の並びを作る。depth は段の深さ（見出しのすぐ下が 0） */
  const build = (items: MenuItem[], depth: number): HTMLElement => {
    const list = document.createElement("div");
    list.className = "menu-list";
    for (const item of items) {
      if (item === "-") {
        list.append(document.createElement("hr"));
        continue;
      }
      const b = document.createElement("button");
      b.type = "button";
      const mark = document.createElement("span");
      mark.className = "mark";
      const label = document.createElement("span");
      label.className = "label";
      label.textContent = item.label;
      const key = document.createElement("span");
      key.className = "key";
      b.append(mark, label, key);
      if ("items" in item) {
        // 下の段のメニュー: 右に「›」を出し、乗せるか押すと、右に開く
        key.textContent = "›";
        key.classList.add("more");
        const openChild = () => {
          if (b.classList.contains("open")) return;
          closeFrom(depth + 1);
          list.querySelectorAll(".open").forEach((e) => e.classList.remove("open"));
          const child = build(item.items, depth + 1);
          const at = b.getBoundingClientRect();
          child.style.left = `${at.right - 2}px`;
          child.style.top = `${at.top - 4}px`;
          document.body.append(child);
          lists.push(child);
          b.classList.add("open");
        };
        b.addEventListener("mouseenter", openChild);
        b.addEventListener("click", openChild);
      } else {
        mark.textContent = item.checked?.() ? "✓" : "";
        key.textContent = item.key ?? "";
        b.disabled = item.disabled?.() ?? false;
        b.addEventListener("click", () => {
          close();
          item.run();
        });
        // 隣の項目に移ったら、開いていた下の段を閉じる
        b.addEventListener("mouseenter", () => {
          closeFrom(depth + 1);
          list.querySelectorAll(".open").forEach((e) => e.classList.remove("open"));
        });
      }
      list.append(b);
    }
    return list;
  };
  const show = (head: HTMLElement, source: MenuItem[] | (() => MenuItem[])) => {
    close();
    const list = build(typeof source === "function" ? source() : source, 0);
    const at = head.getBoundingClientRect();
    list.style.left = `${at.left}px`;
    list.style.top = `${at.bottom}px`;
    document.body.append(list);
    lists.push(list);
    head.classList.add("open");
    open = { head, list };
  };
  for (const [title, items] of menus) {
    const head = document.createElement("button");
    head.type = "button";
    head.className = "menu-head";
    head.textContent = title;
    head.addEventListener("click", () => (open?.head === head ? close() : show(head, items)));
    head.addEventListener("mouseenter", () => open && open.head !== head && show(head, items));
    bar.append(head);
  }
  // 外を押したとき・Esc・ウインドウの外へ移ったときに閉じる
  document.addEventListener(
    "mousedown",
    (e) => {
      if (open && e.target instanceof Node && !lists.some((l) => l.contains(e.target as Node)) && !bar.contains(e.target)) close();
    },
    true,
  );
  document.addEventListener("keydown", (e) => e.key === "Escape" && close(), true);
  window.addEventListener("blur", close);
}
