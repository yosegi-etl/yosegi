// Monaco エディタの準備。色分け・補完は手順2・3で足す
import { tx } from "./i18n";
import * as monaco from "monaco-editor";
import EditorWorker from "monaco-editor/editor/editor.worker?worker";

// Monaco が裏で使う処理（Web Worker）。言語ごとの処理は使わないので、基本のものだけ
self.MonacoEnvironment = {
  getWorker: () => new EditorWorker(),
};

/** 編集欄を作る */
export function createEditor(container: HTMLElement, value: string): monaco.editor.IStandaloneCodeEditor {
  return monaco.editor.create(container, {
    value,
    language: "etl",
    automaticLayout: true, // 窓の大きさに合わせる
    fontFamily: '"BIZ UDGothic", "MS Gothic", monospace',
    fontSize: 14,
    tabSize: 3,
    codeLensFontFamily: '"Yu Gothic UI", "Meiryo", sans-serif', // STREAM の上の実行ボタン
    dropIntoEditor: { enabled: false }, // ツリーからのドラッグは drop.ts が受け取る
    minimap: { enabled: false },
    contextmenu: false, // 右クリックのメニューは、main.ts で作る（切り取り・コピー・貼り付け）
    glyphMargin: true, // 行番号の左に、デバッガの止める点を出す
    readOnlyMessage: { value: tx("デバッグの間は編集できません（停止は Shift+F5）") },
    // 全角の文字・空白を「紛らわしい文字」として枠で囲まない（日本語のスクリプトでは当たり前に使う）
    unicodeHighlight: { ambiguousCharacters: false, invisibleCharacters: false, nonBasicASCII: false },
    renderWhitespace: "selection",
  });
}

export { monaco };
