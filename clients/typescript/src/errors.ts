/** Exception hierarchy for SpydDB.
 *
 * The server sends one flat `message` field and no error code, so the classes
 * below classify by the stable prefixes of `SpydError::Display`.
 */

export class SpydError extends Error {
  readonly queryId?: number;
  readonly raw: string;

  constructor(message: string, options: { queryId?: number; raw?: string } = {}) {
    super(message);
    this.name = new.target.name;
    this.queryId = options.queryId;
    this.raw = options.raw ?? message;
  }

  get retryable(): boolean {
    return false;
  }
}

export class SpydValueError extends SpydError {}
export class SpydConnectionError extends SpydError {}
export class SpydTimeoutError extends SpydConnectionError {}
export class SpydProtocolError extends SpydConnectionError {}
export class SpydAuthenticationError extends SpydError {}

export class SpydQueryError extends SpydError {
  get retryable(): boolean {
    const text = this.raw.toLowerCase();
    return (
      text.includes("serialization conflict") ||
      text.includes("catalog changed") ||
      text.includes("after its snapshot") ||
      text.includes("cycle")
    );
  }
}

export class SpydTypeError extends SpydQueryError {}
export class SpydPermissionError extends SpydQueryError {}
export class SpydResourceError extends SpydQueryError {}
export class SpydConstraintError extends SpydQueryError {}
export class SpydSchemaError extends SpydQueryError {}
export class SpydCancelledError extends SpydQueryError {}
export class SpydConflictError extends SpydQueryError {
  get retryable(): boolean {
    return true;
  }
}
export class SpydUnsupportedError extends SpydError {}
export class SpydNoResultError extends SpydQueryError {}
export class SpydMultipleResultsError extends SpydQueryError {}

const CONSTRAINT_MARKERS = [
  "holds a row with",
  "unique index",
  "cannot be null",
  "cannot be both",
  "is not one of the variants",
  "does not fit",
  "has a fraction",
];

export function classifyError(message: string, queryId?: number): SpydError {
  const text = message.trim();
  const lowered = text.toLowerCase();
  const options = { queryId, raw: text };
  if (lowered.includes("cancelled")) return new SpydCancelledError(text, options);
  if (lowered.includes("serialization conflict")) {
    return new SpydConflictError(text, options);
  }
  if (
    lowered.includes("permission denied") ||
    lowered.startsWith("security error:")
  ) {
    return new SpydPermissionError(text, options);
  }
  if (
    lowered.includes("resource budget exceeded") ||
    lowered.includes("quota exceeded")
  ) {
    return new SpydResourceError(text, options);
  }
  if (
    lowered.startsWith("schema error:") ||
    lowered.includes("collection not found") ||
    lowered.includes("there is no collection") ||
    lowered.includes("there is no field") ||
    lowered.includes("field '") ||
    lowered.includes("has a field") ||
    lowered.includes("has no field") ||
    lowered.includes("there is no index") ||
    (lowered.includes("index") && lowered.includes("does not exist"))
  ) {
    return new SpydSchemaError(text, options);
  }
  if (lowered.includes("type error:")) {
    if (CONSTRAINT_MARKERS.some((marker) => lowered.includes(marker))) {
      return new SpydConstraintError(text, options);
    }
    return new SpydTypeError(text, options);
  }
  if (CONSTRAINT_MARKERS.some((marker) => lowered.includes(marker))) {
    return new SpydConstraintError(text, options);
  }
  return new SpydQueryError(text, options);
}
