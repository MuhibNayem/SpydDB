/** JSON with big integers.
 *
 * SonicDB emits `u64`, `i64`, and decimal mantissas as plain JSON integer
 * literals.  `JSON.parse` rounds anything above 2^53, so this module quotes
 * unsafe integers before parsing and revives them as `bigint`.
 */

const MARKER = "\u0000sonicdb:bigint:";
const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);
const MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER);

export function stringify(value: unknown): string {
  if (value === null) return "null";
  switch (typeof value) {
    case "boolean":
      return value ? "true" : "false";
    case "number":
      if (!Number.isFinite(value)) {
        throw new TypeError("JSON cannot carry NaN or infinity");
      }
      return String(value);
    case "bigint":
      return value.toString();
    case "string":
      return JSON.stringify(value);
    case "undefined":
      throw new TypeError("JSON cannot carry undefined");
    case "object": {
      if (Array.isArray(value)) {
        return `[${value.map((item) => stringify(item === undefined ? null : item)).join(",")}]`;
      }
      if (value instanceof Date) {
        return JSON.stringify(value.toISOString());
      }
      const entries: string[] = [];
      for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
        if (item === undefined) continue;
        entries.push(`${JSON.stringify(key)}:${stringify(item)}`);
      }
      return `{${entries.join(",")}}`;
    }
    default:
      throw new TypeError(`JSON cannot carry a ${typeof value}`);
  }
}

export function parse(text: string): unknown {
  let output = "";
  let inString = false;
  let index = 0;
  while (index < text.length) {
    const character = text[index];
    if (inString) {
      output += character;
      if (character === "\\") {
        output += text[index + 1] ?? "";
        index += 2;
        continue;
      }
      if (character === '"') inString = false;
      index += 1;
      continue;
    }
    if (character === '"') {
      inString = true;
      output += character;
      index += 1;
      continue;
    }
    if (character === "-" || (character >= "0" && character <= "9")) {
      const start = index;
      if (character === "-") index += 1;
      while (index < text.length && text[index] >= "0" && text[index] <= "9") {
        index += 1;
      }
      let integer = true;
      if (text[index] === ".") {
        integer = false;
        index += 1;
        while (index < text.length && text[index] >= "0" && text[index] <= "9") {
          index += 1;
        }
      }
      if (text[index] === "e" || text[index] === "E") {
        integer = false;
        index += 1;
        if (text[index] === "+" || text[index] === "-") index += 1;
        while (index < text.length && text[index] >= "0" && text[index] <= "9") {
          index += 1;
        }
      }
      const token = text.slice(start, index);
      if (integer) {
        const big = BigInt(token);
        if (big > MAX_SAFE || big < MIN_SAFE) {
          output += JSON.stringify(MARKER + token);
        } else {
          output += token;
        }
      } else {
        output += token;
      }
      continue;
    }
    output += character;
    index += 1;
  }
  return JSON.parse(output, (_key, value) => {
    if (typeof value === "string" && value.startsWith(MARKER)) {
      return BigInt(value.slice(MARKER.length));
    }
    return value;
  });
}
