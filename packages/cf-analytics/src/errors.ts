/** The one error type the engine raises and the client rethrows. `code` is stable; `message` is for people. */
export type ErrorCode =
  | "unauthorized"
  | "bad_request"
  | "not_found"
  | "forbidden" // a statement the guard rejects, or a promotion the scope may not make
  | "sql_error"
  | "conflict" // a promoted table changed on the parent after the fork was taken
  | "stale" // a table the fork read changed on the parent after the fork was taken
  | "checks_failed"
  | "budget_exceeded"
  | "fork_closed"; // promoted, discarded or expired

const STATUS: Record<ErrorCode, number> = {
  unauthorized: 401,
  bad_request: 400,
  not_found: 404,
  forbidden: 403,
  sql_error: 400,
  conflict: 409,
  stale: 409,
  checks_failed: 422,
  budget_exceeded: 402,
  fork_closed: 410,
};

export class AnalyticsError extends Error {
  code: ErrorCode;
  details: Record<string, unknown>;

  constructor(code: ErrorCode, message: string, details: Record<string, unknown> = {}) {
    super(message);
    this.name = "AnalyticsError";
    this.code = code;
    this.details = details;
  }

  get status(): number {
    return STATUS[this.code] ?? 500;
  }

  toJSON(): { code: ErrorCode; message: string; details: Record<string, unknown> } {
    return { code: this.code, message: this.message, details: this.details };
  }
}
