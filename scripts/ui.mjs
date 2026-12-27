// 動いているエディタ（Yosegi ETL）を、外から操作して、画面を撮る（見た目と動きの確かめ用）。
//
// 用意: エディタを、操作する口を開けて起動しておく（この PC の中からだけつながる。開発のときだけ使う）
//   PowerShell:  $env:WEBVIEW2_ADDITIONAL_BROWSER_ARGUMENTS = '--remote-debugging-port=9222'; npm run tauri dev
//
// 使い方:  node scripts/ui.mjs 命令 [引数] [命令 [引数] ...]     （左から順に実行する）
//   shot  出力先.png        画面を撮る（エディタの中身だけ。タイトルバーは scripts/shot.py で撮る）
//   click セレクタ          その部品のまん中を押す（text=文字 と書くと、その文字の部品）
//   dblclick セレクタ       ダブルクリック
//   rclick セレクタ         右クリック
//   hover セレクタ          その部品のまん中にマウスを乗せる
//   move  x y               マウスを、その位置へ動かす
//   key   名前              キーを押す（F5・F10・Escape・Enter など。Ctrl+z・Ctrl+Home のように Ctrl も付けられる）
//   type  文字              文字を打つ
//   eval  式                画面の中で JavaScript の式を動かして、結果を出す
//   wait  ミリ秒            待つ
//   text  セレクタ          その部品の文字を出す
//
// 入れてあるもの（Node の標準の部品）だけで動く。
import { writeFileSync } from "node:fs";

const PORT = process.env.YOSEGI_DEBUG_PORT ?? "9222";

async function connect() {
  let pages;
  try {
    pages = await (await fetch(`http://127.0.0.1:${PORT}/json`)).json();
  } catch {
    throw new Error(`エディタにつながりません（${PORT} 番）。このファイルの頭に書いた起動の仕方で、エディタを起動してください`);
  }
  // エディタが 2 つ動いているとき（開発用とリリース）は、YOSEGI_PAGE に URL の一部を入れて選ぶ（リリースは tauri.localhost）
  const want = process.env.YOSEGI_PAGE ?? "";
  const page = pages.find((p) => p.type === "page" && p.url.includes(want));
  if (!page) throw new Error("エディタの画面が見つかりません");
  const socket = new WebSocket(page.webSocketDebuggerUrl);
  await new Promise((ok, ng) => {
    socket.onopen = ok;
    socket.onerror = () => ng(new Error("エディタにつながりません"));
  });
  let id = 0;
  const waiting = new Map();
  socket.onmessage = (e) => {
    const m = JSON.parse(e.data);
    const w = waiting.get(m.id);
    if (!w) return;
    waiting.delete(m.id);
    m.error ? w.ng(new Error(m.error.message)) : w.ok(m.result);
  };
  const send = (method, params = {}) =>
    new Promise((ok, ng) => {
      waiting.set(++id, { ok, ng });
      socket.send(JSON.stringify({ id, method, params }));
    });
  return { send, close: () => socket.close() };
}

async function evaluate(send, expression) {
  const r = await send("Runtime.evaluate", { expression, returnByValue: true, awaitPromise: true });
  if (r.exceptionDetails) throw new Error(r.exceptionDetails.exception?.description ?? r.exceptionDetails.text);
  return r.result.value;
}

/** セレクタの部品（text=文字 なら、その文字をちょうど持つ、いちばん内側の見えている部品）の、まん中の位置 */
async function center(send, selector) {
  const find = selector.startsWith("text=")
    ? `[...document.querySelectorAll("body *")].filter((e) => e.getClientRects().length && [...e.childNodes].some((n) => n.nodeType === 3 && n.textContent.trim() === ${JSON.stringify(selector.slice(5))}))[0]`
    : `document.querySelector(${JSON.stringify(selector)})`;
  const at = await evaluate(send, `(() => { const e = ${find}; if (!e) return null; e.scrollIntoView({ block: "nearest", inline: "nearest" }); const r = e.getBoundingClientRect(); return [r.left + r.width / 2, r.top + r.height / 2]; })()`);
  if (!at) throw new Error(`部品が見つかりません: ${selector}`);
  return at;
}

const sleep = (ms) => new Promise((ok) => setTimeout(ok, ms));

async function mouse(send, [x, y], button, count = 1) {
  await send("Input.dispatchMouseEvent", { type: "mouseMoved", x, y });
  for (let n = 1; n <= count; n++) {
    await send("Input.dispatchMouseEvent", { type: "mousePressed", x, y, button, clickCount: n });
    await send("Input.dispatchMouseEvent", { type: "mouseReleased", x, y, button, clickCount: n });
  }
}

const KEYS = { Enter: 13, Escape: 27, Tab: 9, Backspace: 8, Delete: 46, ArrowUp: 38, ArrowDown: 40, ArrowLeft: 37, ArrowRight: 39, Home: 36, End: 35, ...Object.fromEntries([...Array(12)].map((_, i) => [`F${i + 1}`, 112 + i])) };

async function main() {
  const args = process.argv.slice(2);
  if (!args.length) throw new Error("命令がありません（使い方は、このファイルの頭にあります）");
  const { send, close } = await connect();
  try {
    while (args.length) {
      const command = args.shift();
      const need = (what) => {
        if (!args.length) throw new Error(`${command} には、${what} が要ります`);
        return args.shift();
      };
      if (command === "shot") {
        const path = need("出力先");
        const { data } = await send("Page.captureScreenshot", { format: "png" });
        writeFileSync(path, Buffer.from(data, "base64"));
        console.log(`画面を ${path} に撮りました`);
      } else if (command === "click") await mouse(send, await center(send, need("セレクタ")), "left");
      else if (command === "dblclick") await mouse(send, await center(send, need("セレクタ")), "left", 2);
      else if (command === "rclick") await mouse(send, await center(send, need("セレクタ")), "right");
      else if (command === "hover") {
        const [x, y] = await center(send, need("セレクタ"));
        await send("Input.dispatchMouseEvent", { type: "mouseMoved", x: x - 2, y: y - 2 });
        await send("Input.dispatchMouseEvent", { type: "mouseMoved", x, y });
      } else if (command === "move") await send("Input.dispatchMouseEvent", { type: "mouseMoved", x: Number(need("x")), y: Number(need("y")) });
      else if (command === "key") {
        // 「Ctrl+z」「Ctrl+Home」のように、頭に Ctrl+ を付けると Ctrl を押しながら押す
        const name = need("キーの名前");
        const ctrl = name.startsWith("Ctrl+");
        const key = ctrl ? name.slice(5) : name;
        const code = KEYS[key] ?? (/^[a-z]$/.test(key) ? key.toUpperCase().charCodeAt(0) : undefined);
        if (!code) throw new Error(`知らないキーです: ${key}（使えるのは ${Object.keys(KEYS).join("・")}・Ctrl+英字）`);
        const event = { key, code: /^[a-z]$/.test(key) ? `Key${key.toUpperCase()}` : key, windowsVirtualKeyCode: code, modifiers: ctrl ? 2 : 0 };
        await send("Input.dispatchKeyEvent", { type: "rawKeyDown", ...event });
        await send("Input.dispatchKeyEvent", { type: "keyUp", ...event });
      } else if (command === "type") await send("Input.insertText", { text: need("文字") });
      else if (command === "eval") console.log(JSON.stringify(await evaluate(send, need("式")), null, 1));
      else if (command === "wait") await sleep(Number(need("ミリ秒")));
      else if (command === "text") console.log(await evaluate(send, `document.querySelector(${JSON.stringify(need("セレクタ"))})?.innerText ?? null`));
      else throw new Error(`知らない命令です: ${command}`);
      await sleep(120); // 画面が描き直されるのを待つ
    }
  } finally {
    close();
  }
}

main().catch((e) => {
  console.error("エラー: " + e.message);
  process.exit(1);
});
