import { StreamLanguage, type StreamParser } from "@codemirror/language";
import type { Completion, CompletionContext, CompletionResult } from "@codemirror/autocomplete";
import type { Catalog } from "$lib/api";

// Reserved words from spyd-query's lexer, plus the pipeline stages and
// statement words people type most.
export const KEYWORDS = [
  "agg",
  "and",
  "as",
  "audit",
  "between",
  "by",
  "case",
  "collection",
  "consistency",
  "create",
  "cross_join",
  "delete",
  "distinct",
  "else",
  "end",
  "exists",
  "explain",
  "false",
  "get",
  "group",
  "in",
  "index",
  "insert",
  "is",
  "join",
  "left_join",
  "like",
  "not",
  "null",
  "on",
  "or",
  "pick",
  "policy",
  "set",
  "skip",
  "sort",
  "take",
  "then",
  "true",
  "upsert",
  "when",
  "where",
  "window",
  "count",
  "asc",
  "desc",
  "drop",
  "alter",
  "view",
  "materialized",
  "schema",
  "role",
  "grant",
  "revoke",
  "system",
  "stats",
  "analyze",
  "unique",
  "using",
  "primary",
  "default",
  "schemaless",
];

const KEYWORD_SET = new Set(KEYWORDS);

const FUNCTIONS = [
  "count",
  "sum",
  "avg",
  "min",
  "max",
  "lower",
  "upper",
  "length",
  "substring",
  "concat",
  "now",
  "coalesce",
  "approx_percentile",
  "match",
  "highlight",
];

const FUNCTION_SET = new Set(FUNCTIONS);

interface State {
  inComment: boolean;
}

const parser: StreamParser<State> = {
  name: "spydql",
  startState: () => ({ inComment: false }),
  token(stream, state) {
    if (state.inComment) {
      if (stream.skipTo("*/")) {
        stream.match("*/");
        state.inComment = false;
      } else {
        stream.skipToEnd();
      }
      return "comment";
    }
    if (stream.eatSpace()) return null;
    if (stream.match("--")) {
      stream.skipToEnd();
      return "comment";
    }
    if (stream.match("/*")) {
      state.inComment = true;
      return "comment";
    }
    if (stream.match(/^"(?:[^"\\]|\\.)*"?/)) return "string";
    if (stream.match(/^`(?:[^`]|``)*`?/)) return "variableName.special";
    if (stream.match(/^\$\d+/)) return "variableName.special";
    if (stream.match(/^-?\d+(\.\d+)?([eE][+-]?\d+)?/)) return "number";
    if (stream.match("|")) return "operator.special";
    if (stream.match(/^(==|!=|<=|>=|=|<|>|\+|-|\*|\/|%)/)) return "operator";
    if (stream.match(/^[A-Za-z_][A-Za-z0-9_]*/)) {
      const word = stream.current().toLowerCase();
      if (KEYWORD_SET.has(word)) return "keyword";
      if (FUNCTION_SET.has(word) && stream.peek() === "(") return "function(variableName)";
      return "variableName";
    }
    stream.next();
    return null;
  },
  languageData: {
    commentTokens: { line: "--", block: { open: "/*", close: "*/" } },
  },
};

export const spydql = StreamLanguage.define(parser);

/** Completions for keywords, functions, collections, and their fields. */
export function spydqlCompletions(getCatalog: () => Catalog | null) {
  return (context: CompletionContext): CompletionResult | null => {
    const word = context.matchBefore(/[A-Za-z_][\w.]*/);
    if (!word || (word.from === word.to && !context.explicit)) return null;
    const catalog = getCatalog();
    const options: Completion[] = [];
    for (const collection of catalog?.collections ?? []) {
      const name =
        collection.schema && collection.schema !== "public"
          ? `${collection.schema}.${collection.name}`
          : collection.name;
      options.push({ label: name, type: "class", detail: "collection", boost: 3 });
      for (const field of collection.fields) {
        options.push({ label: field.name, type: "property", detail: collection.name, boost: 1 });
      }
    }
    for (const view of catalog?.views ?? []) {
      options.push({ label: view.name, type: "class", detail: "view", boost: 2 });
    }
    for (const keyword of KEYWORDS) options.push({ label: keyword, type: "keyword" });
    for (const fn of FUNCTIONS) {
      options.push({ label: fn, type: "function", apply: `${fn}(`, detail: "function" });
    }
    return { from: word.from, options, validFor: /^[\w.]*$/ };
  };
}
