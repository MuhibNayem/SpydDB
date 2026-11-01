/** Exception hierarchy for SonicDB.
 *
 * The server sends one flat `message` field and no error code, so the classes
 * below classify by the stable prefixes of `SonicError::Display`.
 */

export class SonicError extends Error {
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

export class SonicValueError extends SonicError {}
export class SonicConnectionError extends SonicError {}
export class SonicTimeoutError extends SonicConnectionError {}
export class SonicProtocolError extends SonicConnectionError {}
export class SonicAuthenticationError extends SonicError {}

export class SonicQueryError extends SonicError {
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

export class SonicTypeError extends SonicQueryError {}
export class SonicPermissionError extends SonicQueryError {}
export class SonicResourceError extends SonicQueryError {}
export class SonicConstraintError extends SonicQueryError {}
export class SonicSchemaError extends SonicQueryError {}
export class SonicCancelledError extends SonicQueryError {}
export class SonicConflictError extends SonicQueryError {
  get retryable(): boolean {
    return true;
  }
}
export class SonicUnsupportedError extends SonicError {}
export class SonicNoResultError extends SonicQueryError {}
export class SonicMultipleResultsError extends SonicQueryError {}

const CONSTRAINT_MARKERS = [
  "holds a row with",
  "unique index",
  "cannot be null",
  "cannot be both",
  "is not one of the variants",
  "does not fit",
  "has a fraction",
];

export function classifyError(message: string, queryId?: number): SonicError {
  const text = message.trim();
  const lowered = text.toLowerCase();
  const options = { queryId, raw: text };
  if (lowered.includes("cancelled")) return new SonicCancelledError(text, options);
  if (lowered.includes("serialization conflict")) {
    return new SonicConflictError(text, options);
  }
  if (
    lowered.includes("permission denied") ||
    lowered.startsWith("security error:")
  ) {
    return new SonicPermissionError(text, options);
  }
  if (
    lowered.includes("resource budget exceeded") ||
    lowered.includes("quota exceeded")
  ) {
    return new SonicResourceError(text, options);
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
    return new SonicSchemaError(text, options);
  }
  if (lowered.includes("type error:")) {
    if (CONSTRAINT_MARKERS.some((marker) => lowered.includes(marker))) {
      return new SonicConstraintError(text, options);
    }
    return new SonicTypeError(text, options);
  }
  if (CONSTRAINT_MARKERS.some((marker) => lowered.includes(marker))) {
    return new SonicConstraintError(text, options);
  }
  return new SonicQueryError(text, options);
}
