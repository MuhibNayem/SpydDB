<script lang="ts">
  import { onDestroy, onMount } from "svelte";
  import { EditorState, Prec } from "@codemirror/state";
  import {
    EditorView,
    keymap,
    lineNumbers,
    highlightActiveLine,
    highlightActiveLineGutter,
    drawSelection,
    placeholder as placeholderExtension,
  } from "@codemirror/view";
  import { defaultKeymap, history, historyKeymap, indentWithTab } from "@codemirror/commands";
  import {
    bracketMatching,
    syntaxHighlighting,
    HighlightStyle,
    indentOnInput,
  } from "@codemirror/language";
  import {
    autocompletion,
    closeBrackets,
    closeBracketsKeymap,
    completionKeymap,
  } from "@codemirror/autocomplete";
  import { searchKeymap, highlightSelectionMatches } from "@codemirror/search";
  import { tags } from "@lezer/highlight";
  import { spydql, spydqlCompletions } from "./spydql-language";
  import { auth } from "$lib/session.svelte";

  let {
    value = $bindable(""),
    onRun,
    placeholder = "",
    label,
    class: className = "",
  }: {
    value?: string;
    onRun?: () => void;
    placeholder?: string;
    label: string;
    class?: string;
  } = $props();

  let host: HTMLDivElement;
  let view: EditorView | null = null;

  const highlight = HighlightStyle.define([
    { tag: tags.keyword, color: "var(--primary)", fontWeight: "600" },
    { tag: tags.string, color: "var(--success)" },
    { tag: tags.number, color: "var(--chart-4)" },
    { tag: tags.comment, color: "var(--subtle)", fontStyle: "italic" },
    { tag: tags.special(tags.operator), color: "var(--chart-3)", fontWeight: "700" },
    { tag: tags.operator, color: "var(--muted-foreground)" },
    { tag: tags.special(tags.variableName), color: "var(--chart-5)" },
    { tag: tags.function(tags.variableName), color: "var(--chart-2)" },
  ]);

  const theme = EditorView.theme({
    "&": {
      fontSize: "13px",
      backgroundColor: "transparent",
      color: "var(--foreground)",
      height: "100%",
    },
    "&.cm-focused": { outline: "none" },
    ".cm-scroller": { fontFamily: "var(--font-mono)", lineHeight: "1.6" },
    ".cm-content": { padding: "10px 0", caretColor: "var(--primary)" },
    ".cm-gutters": {
      backgroundColor: "transparent",
      color: "var(--subtle)",
      border: "none",
      paddingInlineStart: "4px",
    },
    ".cm-activeLine": { backgroundColor: "color-mix(in oklab, var(--muted) 70%, transparent)" },
    ".cm-activeLineGutter": { backgroundColor: "transparent", color: "var(--foreground)" },
    ".cm-selectionBackground, &.cm-focused .cm-selectionBackground, ::selection": {
      backgroundColor: "color-mix(in oklab, var(--primary) 22%, transparent) !important",
    },
    ".cm-cursor": { borderLeftColor: "var(--primary)", borderLeftWidth: "2px" },
    ".cm-placeholder": { color: "var(--subtle)" },
    ".cm-tooltip": {
      backgroundColor: "var(--popover)",
      color: "var(--popover-foreground)",
      border: "1px solid var(--border)",
      borderRadius: "8px",
      boxShadow: "var(--shadow-float)",
      overflow: "hidden",
    },
    ".cm-tooltip-autocomplete > ul": { fontFamily: "var(--font-mono)", fontSize: "12.5px" },
    ".cm-tooltip-autocomplete > ul > li[aria-selected]": {
      backgroundColor: "var(--accent)",
      color: "var(--accent-foreground)",
    },
    ".cm-completionDetail": {
      color: "var(--muted-foreground)",
      fontStyle: "normal",
      marginInlineStart: "8px",
    },
    ".cm-matchingBracket": { backgroundColor: "var(--accent)", outline: "none" },
  });

  onMount(() => {
    // The editor lives in a shadow root. CodeMirror then installs its styles as
    // a constructed stylesheet instead of a <style> tag, which the server's
    // Content Security Policy (style-src 'self') would block. Theme colours are
    // CSS variables, so they still inherit from the page.
    const shadow = host.shadowRoot ?? host.attachShadow({ mode: "open" });
    const mount = document.createElement("div");
    mount.style.height = "100%";
    shadow.replaceChildren(mount);
    view = new EditorView({
      root: shadow,
      parent: mount,
      state: EditorState.create({
        doc: value,
        extensions: [
          lineNumbers(),
          highlightActiveLine(),
          highlightActiveLineGutter(),
          drawSelection(),
          history(),
          indentOnInput(),
          bracketMatching(),
          closeBrackets(),
          highlightSelectionMatches(),
          spydql,
          syntaxHighlighting(highlight),
          autocompletion({ override: [spydqlCompletions(() => auth.catalog)] }),
          placeholderExtension(placeholder),
          theme,
          EditorView.contentAttributes.of({ "aria-label": label }),
          Prec.highest(
            keymap.of([
              {
                key: "Mod-Enter",
                run: () => {
                  onRun?.();
                  return true;
                },
              },
            ]),
          ),
          keymap.of([
            ...closeBracketsKeymap,
            ...defaultKeymap,
            ...historyKeymap,
            ...searchKeymap,
            ...completionKeymap,
            indentWithTab,
          ]),
          EditorView.updateListener.of((update) => {
            if (update.docChanged) value = update.state.doc.toString();
          }),
        ],
      }),
    });
  });

  // Keep the editor in step when the value is replaced from outside.
  $effect(() => {
    const next = value;
    if (view && next !== view.state.doc.toString()) {
      view.dispatch({ changes: { from: 0, to: view.state.doc.length, insert: next } });
    }
  });

  export function focus(): void {
    view?.focus();
  }

  onDestroy(() => view?.destroy());
</script>

<div bind:this={host} class={className}></div>
