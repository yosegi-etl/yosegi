// この言語の色分け（Monaco の Monarch という仕組みで、字句の決まりを書く）。
// 語の一覧は Rust 側（etl_engine::language）から受け取る
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { monaco } from "./editor";

export const LANGUAGE_ID = "etl";

/** Rust 側の language_info が返す一覧（ui/src-tauri/src/lib.rs の LanguageInfo） */
export interface LanguageInfo {
  keywords: string[];
  /** 文の名前の短い形（out・del など）。式の中では、変数として色を付ける */
  short_keywords: string[];
  options: string[];
  types: string[];
  aggregates: string[];
  functions: string[];
}

// 単語に使える文字（エンジンの字句解析と同じく、空白・記号以外はすべて単語。日本語の名前もそのまま）
const WORD = /[^\s;=,'"+\-*/()<>^|.]+(?:\.(?!\.)[^\s;=,'"+\-*/()<>^|.]+)*/;

/** 言語を登録する（色分けの決まりは setLanguageInfo で入れる） */
export function registerLanguage() {
  monaco.languages.register({ id: LANGUAGE_ID });
  monaco.languages.setLanguageConfiguration(LANGUAGE_ID, {
    comments: { blockComment: ["/*", "*/"] },
    // 単語の決まり（補完で打ちかけの語を見分ける）。エンジンと同じく空白・記号の手前まで。. でも区切る（売上. の後の語）
    wordPattern: /[^\s;=,'"+\-*/()<>^|.]+/,
    brackets: [["(", ")"]],
    autoClosingPairs: [
      { open: "(", close: ")" },
      { open: "'", close: "'", notIn: ["string", "comment"] },
      { open: '"', close: '"', notIn: ["string", "comment"] },
      { open: "/*", close: " */", notIn: ["string"] },
    ],
  });
  // 色: VS Code の明るい配色に近いもの
  monaco.editor.defineTheme("etl-light", {
    base: "vs",
    inherit: true,
    rules: [
      { token: "keyword", foreground: "0000ff", fontStyle: "bold" },
      { token: "option", foreground: "795e26" },
      { token: "type", foreground: "267f99" },
      { token: "function", foreground: "af00db" },
      { token: "string", foreground: "a31515" },
      { token: "date", foreground: "098658", fontStyle: "bold" },
      { token: "bind", foreground: "c2410c", fontStyle: "bold" },
      { token: "number", foreground: "098658" },
      { token: "comment", foreground: "008000", fontStyle: "italic" },
      { token: "operator", foreground: "555555" },
    ],
    colors: {},
  });
  monaco.editor.setTheme("etl-light");
}

/** Rust 側の complete_script が返す候補（ui/src-tauri/src/lib.rs の Completion） */
interface Completion {
  label: string;
  kind: "keyword" | "option" | "function" | "type" | "name" | "dataset" | "column";
  insert: string;
  detail: string;
  order: number;
}

/** 補完: 候補は Rust 側（etl_engine::language::complete）が決め、絞り込みは Monaco がする */
/** folder は LIB の相対パスの基準のフォルダ（画面のフォルダ欄の今の値を返す関数） */
export function registerCompletion(folder: () => string) {
  const kinds = {
    keyword: monaco.languages.CompletionItemKind.Keyword,
    option: monaco.languages.CompletionItemKind.Property,
    function: monaco.languages.CompletionItemKind.Function,
    type: monaco.languages.CompletionItemKind.TypeParameter,
    name: monaco.languages.CompletionItemKind.Variable,
    dataset: monaco.languages.CompletionItemKind.Module,
    column: monaco.languages.CompletionItemKind.Field,
  };
  monaco.languages.registerCompletionItemProvider(LANGUAGE_ID, {
    triggerCharacters: [".", "@"], // 売上. と打ったらすぐデータセット名を、@ と打ったらすぐバインド変数を出す
    async provideCompletionItems(model, position) {
      const items = await invoke<Completion[]>("complete_script", {
        source: model.getValue(),
        line: position.lineNumber,
        col: position.column,
        folder: folder(),
      });
      const word = model.getWordUntilPosition(position);
      const range = new monaco.Range(position.lineNumber, word.startColumn, position.lineNumber, word.endColumn);
      return {
        suggestions: items.map((c) => ({
          label: c.label,
          kind: kinds[c.kind],
          detail: c.detail,
          insertText: c.insert,
          insertTextRules: c.insert.includes("$0") ? monaco.languages.CompletionItemInsertTextRule.InsertAsSnippet : undefined,
          sortText: `${c.order}${c.label}`,
          range,
        })),
      };
    },
  });
}

/** Rust 側の hover_script が返す説明（ui/src-tauri/src/lib.rs の Hover） */
interface Hover {
  line: number;
  col: number;
  end_col: number;
  markdown: string;
}

/** ホバー: マウスを乗せた語の説明。中身は Rust 側（etl_engine::language::hover）が決める */
export function registerHover(folder: () => string) {
  monaco.languages.registerHoverProvider(LANGUAGE_ID, {
    async provideHover(model, position) {
      const h = await invoke<Hover | null>("hover_script", {
        source: model.getValue(),
        line: position.lineNumber,
        col: position.column,
        folder: folder(),
      });
      if (!h) return null;
      return { range: new monaco.Range(h.line, h.col, h.line, h.end_col), contents: [{ value: h.markdown }] };
    },
  });
}

/** STREAM の上に実行ボタンを出す。押すと、runOnly / runUntil のコマンドを、ステップの番号（1 から）を付けて呼ぶ */
export function registerStepButtons(runOnly: string, runUntil: string, debugOnly: string) {
  monaco.languages.registerCodeLensProvider(LANGUAGE_ID, {
    async provideCodeLenses(model) {
      const lines = await invoke<number[]>("list_steps", { source: model.getValue() });
      const lenses = lines.flatMap((line, i) => {
        const range = new monaco.Range(line, 1, line, 1);
        return [
          { range, command: { id: runOnly, title: tx("▶ このステップを実行"), tooltip: tx("このステップだけを実行します（work とバインド変数は、前の実行のものを使います）"), arguments: [i + 1] } },
          { range, command: { id: runUntil, title: tx("ここまで実行"), tooltip: tx("work を空にして、最初のステップからここまでを実行します"), arguments: [i + 1] } },
          { range, command: { id: debugOnly, title: tx("デバッグ"), tooltip: tx("このステップだけをデバッグ実行します（work は前の実行のものを使います）"), arguments: [i + 1] } },
        ];
      });
      return { lenses, dispose() {} };
    },
  });
}

/** Rust 側から受け取った語の一覧で、色分けの決まりを入れる */
export function setLanguageInfo(info: LanguageInfo) {
  monaco.languages.setMonarchTokensProvider(LANGUAGE_ID, {
    ignoreCase: true, // キーワードは大文字小文字を区別しない（エンジンと同じ）
    keywords: info.keywords,
    shorts: info.short_keywords,
    options: [...info.options, ...info.aggregates], // 集計は sum=数量 のようにオプションの形で書く
    types: info.types,
    functions: info.functions,
    tokenizer: {
      root: [
        [/\/\*/, "comment", "@comment"],
        // 日付・日時の定数（'2026-01-01'd / '2026-01-01 10:00:00'dt）
        [/'(?:[^']|'')*'dt?\b/, "date"],
        [/"(?:[^"]|"")*"dt?\b/, "date"],
        [/'/, "string", "@sq"],
        [/"/, "string", "@dq"],
        // バインド変数（@名前 と、宣言の BIND 名前）
        [/@[^\s;=,'"+\-*/()<>^|.@]+/, "bind"],
        [new RegExp(`(bind)(\\s+)(${WORD.source})`), ["keyword", "", "bind"]],
        // オプション（keep= のように = が続く語）
        [new RegExp(`(${WORD.source})(\\s*)(=)`), [{ cases: { "@options": "option", "@default": "identifier" } }, "", "operator"]],
        // 関数（( が続く語）
        [new RegExp(`(${WORD.source})(\\s*)(\\()`), [{ cases: { "@functions": "function", "@default": "identifier" } }, "", "operator"]],
        // 数値（数字だけでできた語。列1 のような名前は数値にしない）
        [/\d+(?:\.\d+)?(?:e[+-]?\d+)?(?![^\s;=,'"+\-*/()<>^|])/, "number"],
        [WORD, { cases: { "@keywords": "keyword", "@types": "type", "@default": "identifier" } }],
        [/\+\+|;|\)/, "operator"],
        // 演算子・( ・, のすぐ後ろの語は、式の中の語（out = del - 1; の del は変数）
        [/\+=|\^=|<=|>=|\|\||\.\.|[=,+\-*/(<>]/, "operator", "@value"],
      ],
      // 演算子のすぐ後ろ: 文の名前の短い形は、変数として色を付ける（ほかは、いつもの決まりに戻る）
      value: [
        [/[ \t]+/, ""],
        [new RegExp(`(?:${WORD.source})(?!\\s*[=(])`), { cases: { "@shorts": { token: "identifier", next: "@pop" }, "@default": { token: "@rematch", next: "@pop" } } }],
        [/(?=[\s\S])/, "", "@pop"],
        [/$/, "", "@pop"],
      ],
      comment: [
        [/\*\//, "comment", "@pop"],
        [/[^*]+/, "comment"],
        [/\*/, "comment"],
      ],
      sq: [
        [/''/, "string"],
        [/'/, "string", "@pop"],
        [/[^']+/, "string"],
      ],
      dq: [
        [/""/, "string"],
        [/"/, "string", "@pop"],
        [/[^"]+/, "string"],
      ],
    },
  } as monaco.languages.IMonarchLanguage);
}

/** Rust 側の check_script が返す誤り（ui/src-tauri/src/lib.rs の Diagnostic） */
export interface Diagnostic {
  line: number;
  col: number;
  end_col: number;
  message: string;
  /** 注意（実行はできる）なら true、誤りなら false */
  warning: boolean;
}

/** 誤りを編集欄に波線で出す（マウスを乗せると理由が出る。右端のスクロールバーにも印が出る） */
export function showDiagnostics(editor: monaco.editor.ICodeEditor, diagnostics: Diagnostic[]) {
  const model = editor.getModel();
  if (!model) return;
  monaco.editor.setModelMarkers(
    model,
    "etl",
    diagnostics.map((d) => ({
      severity: d.warning ? monaco.MarkerSeverity.Warning : monaco.MarkerSeverity.Error,
      startLineNumber: d.line,
      startColumn: d.col,
      endLineNumber: d.line,
      endColumn: d.end_col,
      message: d.message,
    })),
  );
}
