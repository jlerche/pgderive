import React, { useEffect, useRef } from "react";
import { basicSetup } from "codemirror";
import { Compartment, EditorState, Prec } from "@codemirror/state";
import { Decoration, EditorView, keymap, placeholder } from "@codemirror/view";
import { PostgreSQL, sql } from "@codemirror/lang-sql";
import { HighlightStyle, syntaxHighlighting } from "@codemirror/language";
import { sqlLocation } from "./query-errors.js";
import { tags } from "@lezer/highlight";

const colors = HighlightStyle.define([
  { tag: tags.keyword, color: "var(--syntax-keyword)" },
  { tag: tags.string, color: "var(--syntax-string)" },
  { tag: tags.number, color: "var(--syntax-number)" },
  { tag: tags.comment, color: "var(--muted-foreground)", fontStyle: "italic" },
  { tag: tags.operator, color: "var(--foreground)" },
  { tag: tags.typeName, color: "var(--syntax-type)" },
]);

const theme = EditorView.theme({
  "&": { backgroundColor: "var(--background)", color: "var(--foreground)", border: "1px solid var(--input)", borderRadius: "var(--radius)", overflow: "hidden" },
  "&.cm-focused": { outline: "1px solid var(--ring)", borderColor: "var(--ring)", boxShadow: "var(--focus-ring)" },
  ".cm-scroller": { fontFamily: '"Geist Mono Variable", monospace', lineHeight: "1.7", minHeight: "270px", maxHeight: "480px", overflow: "auto" },
  ".cm-content": { padding: "1rem 0", caretColor: "var(--foreground)" },
  ".cm-line": { padding: "0 .85rem" },
  ".cm-gutters": { backgroundColor: "var(--muted)", color: "var(--muted-foreground)", borderRight: "1px solid var(--border)" },
  ".cm-gutterElement": { padding: "0 .5rem" },
  ".cm-placeholder": { color: "var(--muted-foreground)" },
  ".cm-line:has(.cm-placeholder)": { backgroundColor: "transparent" },
  ".cm-activeLine, .cm-activeLineGutter": { backgroundColor: "var(--muted)" },
  ".cm-cursor, .cm-dropCursor": { borderLeftColor: "var(--foreground)" },
  ".cm-selectionBackground, &.cm-focused .cm-selectionBackground": { backgroundColor: "var(--selected)" },
  ".cm-tooltip, .cm-panels": { backgroundColor: "var(--muted)", color: "var(--foreground)", border: "1px solid var(--border)" },
  ".cm-panel .cm-textfield, .cm-panel .cm-button": { background: "var(--background)", color: "var(--foreground)", border: "1px solid var(--input)", borderRadius: "var(--radius)" },
  ".cm-panel .cm-button:hover": { background: "var(--hover)" },
  ".cm-tooltip-autocomplete ul li[aria-selected]": { backgroundColor: "var(--selected)", color: "var(--foreground)" },
  ".cm-searchMatch": { backgroundColor: "var(--selected)", outline: "1px solid var(--input)" },
});

export default function SqlEditor({ value, onChange, disabled, readOnly, describedBy, diagnostic }) {
  const host = useRef(null);
  const editor = useRef(null);
  const callback = useRef(onChange);
  const controls = useRef(new Compartment());
  const errors = useRef(new Compartment());
  callback.current = onChange;

  useEffect(() => {
    const view = new EditorView({
      parent: host.current,
      state: EditorState.create({
        extensions: [
          basicSetup, sql({ dialect: PostgreSQL }), theme, syntaxHighlighting(colors),
          placeholder("-- Write a SELECT query"),
          controls.current.of([]), errors.current.of([]),
          Prec.high(keymap.of([{ key: "Mod-Enter", run: (view) => {
            if (!view.state.readOnly) view.dom.closest("form")?.requestSubmit();
            return true;
          } }])),
          EditorView.updateListener.of((update) => {
            if (update.docChanged) callback.current?.(update.state.doc.toString());
          }),
        ],
      }),
    });
    editor.current = view;
    return () => { editor.current = null; view.destroy(); };
  }, []);

  useEffect(() => {
    const view = editor.current;
    if (view && view.state.doc.toString() !== value) {
      view.dispatch({ changes: { from: 0, to: view.state.doc.length, insert: value } });
    }
  }, [value]);

  useEffect(() => {
    editor.current?.dispatch({ effects: controls.current.reconfigure([
      EditorState.readOnly.of(Boolean(disabled || readOnly)), EditorView.editable.of(!disabled && !readOnly),
      EditorView.contentAttributes.of({ role: "textbox", "aria-label": "SQL", "aria-multiline": "true", "aria-disabled": String(Boolean(disabled)), "aria-readonly": String(Boolean(readOnly)), ...(readOnly && { tabindex: "0" }), "aria-describedby": describedBy, spellcheck: "false" }),
    ]) });
  }, [disabled, readOnly, describedBy]);

  useEffect(() => {
    const view = editor.current;
    if (!view) return;
    const location = sqlLocation(value, diagnostic?.position, diagnostic?.end_position);
    const decorations = [];
    if (location) {
      decorations.push(Decoration.line({ class: "cm-sql-error-line" }).range(view.state.doc.lineAt(location.from).from));
      if (location.to > location.from) decorations.push(Decoration.mark({ class: "cm-sql-error-mark" }).range(location.from, location.to));
    }
    view.dispatch({ effects: [errors.current.reconfigure(EditorView.decorations.of(Decoration.set(decorations, true))), ...(location ? [EditorView.scrollIntoView(location.from, { y: "center" })] : [])] });
  }, [value, diagnostic]);

  return <div ref={host} className="sql-editor" />;
}
