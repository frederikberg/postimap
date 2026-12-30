import type { ErrorClass } from "../db/schema.js";

/** A failure as it is stored: the text goes into a sealed column, the class beside it. */
export interface Failure {
  text: string;
  errorClass: ErrorClass;
}

/** A failure this service names itself, with the class it is stored under. */
export class OperationError extends Error {
  constructor(
    message: string,
    readonly errorClass: ErrorClass,
  ) {
    super(message);
    this.name = "OperationError";
  }
}

/** What the libraries put on the errors they throw. */
export interface LibraryError {
  code?: string;
  /** nodemailer keeps the system error's code here and puts its own category in `code`. */
  originalCode?: string;
  /** undici's fetch wraps the socket error. */
  cause?: { code?: string };
  message?: string;
  name?: string;
  /** imapflow: the server's tagged NO/BAD text and response code. */
  responseText?: string;
  serverResponseCode?: string;
  authenticationFailed?: boolean;
  /** nodemailer: the server's SMTP reply. */
  response?: string;
  responseCode?: number;
  /** nodemailer: whom a refused RCPT TO named. */
  recipient?: string;
}

/** The name or the route to the host failed: nothing answered at that address. */
const UNREACHABLE_CODES = new Set([
  "ENOTFOUND",
  "EAI_AGAIN",
  "EAI_FAIL",
  "EAI_NONAME",
  "EDNS",
  "ECONNREFUSED",
  "EHOSTUNREACH",
  "EHOSTDOWN",
  "ENETUNREACH",
  "ENETDOWN",
  "CONNECT_TIMEOUT",
  "UND_ERR_CONNECT_TIMEOUT",
]);

/** Connected, then nothing arrived in time: typically a port that expects TLS reached without it. */
const TIMEOUT_CODES = new Set([
  "GREETING_TIMEOUT",
  "UPGRADE_TIMEOUT",
  "ETIMEOUT",
  "ETIMEDOUT",
  "UND_ERR_HEADERS_TIMEOUT",
  "UND_ERR_BODY_TIMEOUT",
]);

const TLS_CODES = new Set([
  "ETLS",
  "EPROTO",
  "DEPTH_ZERO_SELF_SIGNED_CERT",
  "SELF_SIGNED_CERT_IN_CHAIN",
  "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
  "UNABLE_TO_GET_ISSUER_CERT",
  "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
]);

/** A connection that was there and went away. */
const LOST_CODES = new Set([
  "ECONNRESET",
  "EPIPE",
  "ECONNECTION",
  "NoConnection",
  "EConnectionClosed",
  "UND_ERR_SOCKET",
]);

function isTlsCode(code: string): boolean {
  return (
    TLS_CODES.has(code) ||
    code.startsWith("CERT_") ||
    code.startsWith("ERR_TLS_") ||
    code.startsWith("ERR_SSL_")
  );
}

/**
 * Sort a failure by what the network said, before any reply text is considered: a refused
 * sign-in and a refused connection need different advice.
 */
export function transportErrorClass(err: LibraryError): ErrorClass | null {
  const codes = [err.originalCode, err.code, err.cause?.code].filter(
    (c): c is string => typeof c === "string",
  );
  if (codes.some(isTlsCode)) return "tls_failed";
  // nodemailer reports a connect that never completed and a greeting that never came
  // under the same code; only the first means nothing is listening.
  if (codes.includes("ETIMEDOUT") && /connection timeout/i.test(err.message ?? "")) {
    return "host_unreachable";
  }
  if (codes.some((c) => UNREACHABLE_CODES.has(c))) return "host_unreachable";
  if (codes.some((c) => TIMEOUT_CODES.has(c)) || err.name === "TimeoutError") return "timeout";
  if (codes.some((c) => LOST_CODES.has(c))) return "host_unreachable";
  return null;
}

export function errorClassOf(err: unknown): ErrorClass {
  if (err instanceof OperationError) return err.errorClass;
  const e = (err ?? {}) as LibraryError;
  // A 4xx reply to AUTH is the server failing for now, not a verdict on the credentials.
  const temporary = e.responseCode !== undefined && e.responseCode >= 400 && e.responseCode < 500;
  if (e.authenticationFailed || (e.code === "EAUTH" && !temporary)) return "sign_in_refused";
  const transport = transportErrorClass(e);
  if (transport) return transport;
  if (e.serverResponseCode === "NONEXISTENT" || e.serverResponseCode === "TRYCREATE") {
    return "not_found";
  }
  if (e.responseText !== undefined || e.response !== undefined || e.responseCode !== undefined) {
    return "server_refused";
  }
  return "internal";
}

export function failureOf(err: unknown): Failure {
  const e = (err ?? {}) as LibraryError;
  const message = err instanceof Error ? err.message : String(err);
  const said = e.responseText ?? e.response;
  return {
    text: said && !message.includes(said) ? `${message}: ${said}` : message,
    errorClass: errorClassOf(err),
  };
}
