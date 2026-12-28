// ツリーのデータセットをエディタに落としたときの挿入。
// どこに何を入れるかは Rust 側（etl_engine::language::drop_dataset）が決める
import { tx } from "./i18n";
import { invoke } from "@tauri-apps/api/core";
import { monaco } from "./editor";
import { askStream, askLookup, type LookupForm, type StreamColumn } from "./lookup";
import { DATASET_DRAG } from "./tree";

/** Rust 側の drop_dataset が返すもの（ui/src-tauri/src/lib.rs の DropReply） */
type InsertReply = { kind: "insert"; start_line: number; start_col: number; end_line: number; end_col: number; snippet: string; columns: StreamColumn[] };
type DropReply = InsertReply | ({ kind: "inside"; line: number } & LookupForm);

/** Monaco のスニペットの機能（型の定義には出ていない） */
interface SnippetController extends monaco.editor.IEditorContribution {
  insert(template: string, options?: { adjustWhitespace?: boolean }): void;
}

export function registerDrop(
  editor: monaco.editor.IStandaloneCodeEditor,
  container: HTMLElement,
  folder: () => string,
  tell: (message: string) => void,
) {
  const mark = editor.createDecorationsCollection();
  const isDataset = (e: DragEvent) => e.dataTransfer?.types.includes(DATASET_DRAG) ?? false;

  /** マウスの位置の行。最後の行より下なら、行の数 + 1 */
  function lineAt(e: DragEvent): number {
    const target = editor.getTargetAtClientPoint(e.clientX, e.clientY);
    const count = editor.getModel()!.getLineCount();
    if (!target?.position) return count + 1;
    const after = target.type === monaco.editor.MouseTargetType.CONTENT_EMPTY && target.detail.isAfterLines;
    return after ? count + 1 : target.position.lineNumber;
  }

  // STREAM・LOOKUP・FOREACH が読む名前の場所。スクリプトが変わったときだけ調べ直す
  let names: monaco.Range[] = [];
  let namesOf = -1;
  function findNames() {
    const model = editor.getModel()!;
    const version = model.getVersionId();
    if (namesOf === version) return;
    namesOf = version;
    names = [];
    invoke<[number, number, number, number][]>("read_names", { source: model.getValue() })
      .then((found) => {
        if (namesOf === version) names = found.map((r) => new monaco.Range(...r));
      })
      .catch(() => {});
  }
  /** マウスの下の、入れ替えられる名前（無ければ undefined） */
  function nameAt(e: DragEvent): monaco.Range | undefined {
    const target = editor.getTargetAtClientPoint(e.clientX, e.clientY);
    if (target?.type !== monaco.editor.MouseTargetType.CONTENT_TEXT || namesOf !== editor.getModel()!.getVersionId()) return undefined;
    return names.find((r) => r.containsPosition(target.position));
  }

  // Monaco より先に受け取る（capture）
  container.addEventListener(
    "dragover",
    (e) => {
      if (!isDataset(e)) return;
      e.preventDefault();
      e.stopPropagation();
      e.dataTransfer!.dropEffect = "copy";
      findNames();
      const name = nameAt(e);
      if (name) {
        mark.set([{ range: name, options: { className: "drop-name" } }]);
        return;
      }
      const line = lineAt(e);
      const count = editor.getModel()!.getLineCount();
      const at = Math.min(line, count);
      mark.set([{ range: new monaco.Range(at, 1, at, 1), options: { isWholeLine: true, className: line > count ? "drop-after" : "drop-before" } }]);
    },
    true,
  );
  container.addEventListener("dragleave", (e) => {
    if (!container.contains(e.relatedTarget as Node | null)) mark.clear();
  });
  window.addEventListener("dragend", () => mark.clear());
  container.addEventListener(
    "drop",
    async (e) => {
      if (!isDataset(e)) return;
      e.preventDefault();
      e.stopPropagation();
      mark.clear();
      const dataset = e.dataTransfer!.getData(DATASET_DRAG);
      const model = editor.getModel()!;
      const version = model.getVersionId();
      const name = nameAt(e);
      if (name) {
        // 読む名前の上: 名前だけを入れ替える（keep=・key= などは、書いたまま。Ctrl+Z 1 回で戻る）
        const text = await invoke<string>("written_name", { dataset });
        if (model.getVersionId() !== version) return;
        editor.pushUndoStop();
        editor.executeEdits("drop", [{ range: name, text }]);
        editor.pushUndoStop();
        editor.setPosition({ lineNumber: name.startLineNumber, column: name.startColumn + text.length });
        editor.focus();
        return;
      }
      const line = lineAt(e);
      let reply: DropReply;
      try {
        reply = await invoke<DropReply>("drop_dataset", { source: model.getValue(), folder: folder(), line, dataset });
      } catch (err) {
        tell(tx("挿入できませんでした: ") + String(err));
        return;
      }
      if (model.getVersionId() !== version) {
        tell(tx("スクリプトが変わったので、挿入をやめました。もう一度ドラッグしてください"));
        return;
      }
      // ウインドウに出す、データの見本（先頭の何行か。条件があれば、それに合う行の先頭）
      const rows = (condition?: string) => invoke<{ columns: string[]; numeric: boolean[]; rows: (string | null)[][] }>("preview_dataset", { source: model.getValue(), folder: folder(), dataset, condition: condition ?? null });
      if (reply.kind === "inside") {
        // STREAM の内側: LOOKUP / FOREACH と列を選んでもらう（開いている間、エディタは触れない）
        const at = reply.line;
        const choice = await askLookup(dataset, reply, {
          rows,
          code: async (choice) => (await invoke<InsertReply | null>("insert_lookup", { source: model.getValue(), line: at, dataset, choice }))?.snippet ?? null,
        });
        if (!choice) {
          editor.focus();
          return;
        }
        const text = await invoke<InsertReply | null>("insert_lookup", { source: model.getValue(), line: reply.line, dataset, choice });
        if (!text) {
          tell(tx("挿入する場所が見つかりませんでした"));
          return;
        }
        reply = text;
      } else if (reply.columns.length) {
        // STREAM の外側: データの見本を見て、読む行の範囲を書いてもらう（列を読めないデータセットなら、そのまま入れる）
        const whole = reply.snippet;
        const condition = await askStream(dataset, {
          rows,
          code: async (condition) => (condition ? ((await invoke<InsertReply | null>("insert_stream", { source: model.getValue(), folder: folder(), line, dataset, condition }))?.snippet ?? null) : whole),
        });
        if (condition === null) {
          editor.focus();
          return;
        }
        if (condition) reply = (await invoke<InsertReply | null>("insert_stream", { source: model.getValue(), folder: folder(), line, dataset, condition })) ?? reply;
      }
      editor.focus();
      editor.setSelection(new monaco.Range(reply.start_line, reply.start_col, reply.end_line, reply.end_col));
      editor.getContribution<SnippetController>("snippetController2")!.insert(reply.snippet, { adjustWhitespace: false });
      editor.revealPositionInCenterIfOutsideViewport(editor.getPosition()!);
    },
    true,
  );
}
