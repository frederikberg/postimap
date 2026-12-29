import { ImapFlow } from "imapflow";
import { createTransport } from "nodemailer";
import { DavClient, extractHref } from "../dav/client.js";
import { imapFlowOptions } from "../imap/pool.js";
import { smtpTransportOptions } from "../smtp.js";
import { errorClassOf, type Failure, type LibraryError } from "../util/failure.js";

/** What one half of a sign-in probe came to: null when it signed in. */
export type ProbeOutcome = Failure | null;

/** A server's reply is kept whole up to this length; anything past it is never useful. */
const MAX_ERROR_LENGTH = 2_000;

/**
 * The text stored with a result. The password is replaced wherever it appears, in case a
 * server or library ever echoes it -- nothing observed does, and this keeps it that way.
 */
function errorText(text: string, password: string): string {
  const scrubbed = password ? text.split(password).join("***") : text;
  return scrubbed.slice(0, MAX_ERROR_LENGTH);
}

function fallbackText(err: unknown): string {
  if (err instanceof Error) return err.message;
  return String(err);
}

/** A half that threw, with the server's own words where there were any. */
function refused(err: unknown, said: string | undefined, password: string): Failure {
  return { text: errorText(said ?? fallbackText(err), password), errorClass: errorClassOf(err) };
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
    return refused(err, (err as LibraryError).responseText, p.password);
  }

  try {
    await withDeadline(flow.mailboxOpen("INBOX", { readOnly: true }), p.timeoutMs, close);
  } catch (err) {
    close();
    return refused(err, (err as LibraryError).responseText, p.password);
  }

  await withDeadline(flow.logout(), p.timeoutMs, close).catch(close);
  return null;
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
    return null;
  } catch (err) {
    return refused(err, (err as LibraryError).response, p.password);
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
    return { text: "Not a valid URL", errorClass: "not_found" };
  }
  if (url.protocol !== "https:" && url.protocol !== "http:") {
    return { text: "Not an http or https URL", errorClass: "not_found" };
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
      return { text: statusLine, errorClass: "sign_in_refused" };
    }
    const principal = extractHref(first?.props, "currentUserPrincipal");
    if (!first?.ok || !principal) {
      return {
        text: first?.ok ? "The server named no principal for this user" : statusLine,
        errorClass: "not_found",
      };
    }
    return null;
  } catch (err) {
    const { cause } = err as LibraryError;
    const text = cause ? `${fallbackText(err)}: ${fallbackText(cause)}` : undefined;
    return refused(err, text, p.password);
  }
}
