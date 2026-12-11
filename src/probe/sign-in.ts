import { ImapFlow } from "imapflow";
import { createTransport } from "nodemailer";
import { DavClient, extractHref } from "../dav/client.js";
import { imapFlowOptions } from "../imap/pool.js";
import { smtpTransportOptions } from "../smtp.js";

/**
 * What one half of a sign-in probe came to. The consumer contract lists the meaning of
 * each; `*_error` carries the server's own words where there were any.
 */
export type ProbeResult =
  | "signed_in"
  | "auth_failed"
  | "unreachable"
  | "tls_failed"
  | "timeout"
  | "mailbox_unavailable"
  | "not_found"
  | "failed";

export interface ProbeOutcome {
  result: ProbeResult;
  error: string | null;
}

/** A server's reply is kept whole up to this length; anything past it is never useful. */
const MAX_ERROR_LENGTH = 2_000;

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
const TIMEOUT_CODES = new Set(["GREETING_TIMEOUT", "UPGRADE_TIMEOUT", "ETIMEOUT", "ETIMEDOUT"]);

const TLS_CODES = new Set([
  "ETLS",
  "EPROTO",
  "DEPTH_ZERO_SELF_SIGNED_CERT",
  "SELF_SIGNED_CERT_IN_CHAIN",
  "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
  "UNABLE_TO_GET_ISSUER_CERT",
  "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
]);

interface LibraryError {
  code?: string;
  /** nodemailer keeps the system error's code here and puts its own category in `code`. */
  originalCode?: string;
  /** undici's fetch wraps the socket error. */
  cause?: { code?: string };
  message?: string;
  name?: string;
  /** imapflow: the server's tagged NO/BAD text. */
  responseText?: string;
  authenticationFailed?: boolean;
  /** nodemailer: the server's SMTP reply. */
  response?: string;
  responseCode?: number;
}

function codesOf(err: LibraryError): string[] {
  return [err.originalCode, err.code, err.cause?.code].filter(
    (c): c is string => typeof c === "string",
  );
}

function isTlsCode(code: string): boolean {
  return (
    TLS_CODES.has(code) ||
    code.startsWith("CERT_") ||
    code.startsWith("ERR_TLS_") ||
    code.startsWith("ERR_SSL_")
  );
}

/**
 * Sort a failure into a result by what the network or the server said, before any reply
 * text is considered: a refused AUTH and a refused connection need different advice.
 */
function classifyTransportError(err: LibraryError): ProbeResult | null {
  const codes = codesOf(err);
  if (codes.some(isTlsCode)) return "tls_failed";
  // nodemailer reports a connect that never completed and a greeting that never came
  // under the same code; only the first means nothing is listening.
  if (codes.includes("ETIMEDOUT") && /connection timeout/i.test(err.message ?? "")) {
    return "unreachable";
  }
  if (codes.some((c) => UNREACHABLE_CODES.has(c))) return "unreachable";
  if (codes.some((c) => TIMEOUT_CODES.has(c)) || err.name === "TimeoutError") return "timeout";
  return null;
}

/**
 * The text stored with a result. The password is replaced wherever it appears, in case a
 * server or library ever echoes it -- nothing observed does, and this keeps it that way.
 */
function errorText(text: string | undefined | null, password: string): string | null {
  if (!text) return null;
  const scrubbed = password ? text.split(password).join("***") : text;
  return scrubbed.slice(0, MAX_ERROR_LENGTH);
}

function fallbackText(err: unknown): string {
  if (err instanceof Error) return err.message;
  return String(err);
}

/**
 * How long past the libraries' own timeouts the hard deadline waits. Their timeouts know
 * which phase ran out -- a connect that never completed is `unreachable`, a greeting that
 * never came is `timeout` -- and the deadline does not, so it only catches what they miss.
 */
const DEADLINE_GRACE_MS = 1_000;

/**
 * Run `attempt` with a hard deadline. `abort` releases whatever the attempt holds open;
 * the attempt's own rejection after that is ignored.
 */
async function withDeadline<T>(
  attempt: Promise<T>,
  timeoutMs: number,
  abort: () => void,
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      abort();
      const err = new Error(`No answer within ${Math.round(timeoutMs / 1_000)} seconds`);
      err.name = "TimeoutError";
      reject(err);
    }, timeoutMs + DEADLINE_GRACE_MS);
  });
  attempt.catch(() => {});
  try {
    return await Promise.race([attempt, deadline]);
  } finally {
    clearTimeout(timer);
  }
}

export interface ImapProbe {
  host: string;
  port: number;
  user: string;
  password: string;
  tlsRejectUnauthorized: boolean;
  timeoutMs: number;
}

/** Connect, sign in and open INBOX read-only, the way the account's sync connection would. */
export async function probeImap(p: ImapProbe): Promise<ProbeOutcome> {
  const flow = new ImapFlow({
    ...imapFlowOptions({
      host: p.host,
      port: p.port,
      user: p.user,
      password: p.password,
      tls: { rejectUnauthorized: p.tlsRejectUnauthorized },
    }),
    connectionTimeout: p.timeoutMs,
    greetingTimeout: p.timeoutMs,
    socketTimeout: p.timeoutMs,
  });
  // ImapFlow reports a failure as 'error' and as the rejection; only the rejection is read.
  flow.on("error", () => {});
  const close = () => {
    try {
      flow.close();
    } catch {
      // already closed
    }
  };

  try {
    await withDeadline(flow.connect(), p.timeoutMs, close);
  } catch (err) {
    close();
    const e = err as LibraryError;
    if (e.authenticationFailed) {
      return {
        result: "auth_failed",
        error: errorText(e.responseText ?? fallbackText(err), p.password),
      };
    }
    return {
      result: classifyTransportError(e) ?? "failed",
      error: errorText(e.responseText ?? fallbackText(err), p.password),
    };
  }

  try {
    await withDeadline(flow.mailboxOpen("INBOX", { readOnly: true }), p.timeoutMs, close);
  } catch (err) {
    const e = err as LibraryError;
    const transport = classifyTransportError(e);
    close();
    return {
      result: transport ?? "mailbox_unavailable",
      error: errorText(e.responseText ?? fallbackText(err), p.password),
    };
  }

  await withDeadline(flow.logout(), p.timeoutMs, close).catch(close);
  return { result: "signed_in", error: null };
}

export interface SmtpProbe {
  host: string;
  port: number;
  user: string;
  password: string;
  tlsRejectUnauthorized: boolean;
  timeoutMs: number;
}

/** Connect, negotiate TLS and AUTH, the way a send from the account would; nothing is sent. */
export async function probeSmtp(p: SmtpProbe): Promise<ProbeOutcome> {
  const transporter = createTransport({
    ...smtpTransportOptions({
      host: p.host,
      port: p.port,
      user: p.user,
      password: p.password,
      tlsRejectUnauthorized: p.tlsRejectUnauthorized,
    }),
    connectionTimeout: p.timeoutMs,
    greetingTimeout: p.timeoutMs,
    socketTimeout: p.timeoutMs,
  });
  try {
    await withDeadline(transporter.verify(), p.timeoutMs, () => transporter.close());
    return { result: "signed_in", error: null };
  } catch (err) {
    const e = err as LibraryError;
    // A 4xx reply to AUTH is the server failing for now (a temporary error), not a verdict
    // on the credentials.
    const temporary = e.responseCode !== undefined && e.responseCode >= 400 && e.responseCode < 500;
    if (e.code === "EAUTH" && !temporary) {
      return {
        result: "auth_failed",
        error: errorText(e.response ?? fallbackText(err), p.password),
      };
    }
    return {
      result: classifyTransportError(e) ?? "failed",
      error: errorText(e.response ?? fallbackText(err), p.password),
    };
  } finally {
    transporter.close();
  }
}

export interface DavProbe {
  url: string;
  username: string;
  password: string;
  tlsRejectUnauthorized: boolean;
  timeoutMs: number;
}

/**
 * Ask the URL for the signed-in user's principal, the first request a DAV account makes.
 * A principal means the credentials work and this is a calendar or contacts server.
 */
export async function probeDav(p: DavProbe): Promise<ProbeOutcome> {
  let url: URL;
  try {
    url = new URL(p.url);
  } catch {
    return { result: "not_found", error: "Not a valid URL" };
  }
  if (url.protocol !== "https:" && url.protocol !== "http:") {
    return { result: "not_found", error: "Not an http or https URL" };
  }

  const client = new DavClient({
    baseUrl: p.url,
    username: p.username,
    password: p.password,
    tlsRejectUnauthorized: p.tlsRejectUnauthorized,
    requestTimeoutMs: p.timeoutMs,
  });
  try {
    const res = await client.propfind(p.url, { "d:current-user-principal": {} }, "0");
    const first = res[0];
    const status = first?.status ?? 0;
    const statusLine = `${status} ${first?.statusText ?? ""}`.trim();
    if (status === 401 || status === 403) {
      return { result: "auth_failed", error: errorText(statusLine, p.password) };
    }
    const principal = extractHref(first?.props, "currentUserPrincipal");
    if (!first?.ok || !principal) {
      return {
        result: "not_found",
        error: errorText(
          first?.ok ? "The server named no principal for this user" : statusLine,
          p.password,
        ),
      };
    }
    return { result: "signed_in", error: null };
  } catch (err) {
    const e = err as LibraryError;
    return {
      result: classifyTransportError(e) ?? "failed",
      error: errorText(
        e.cause ? `${fallbackText(err)}: ${fallbackText(e.cause)}` : fallbackText(err),
        p.password,
      ),
    };
  }
}
