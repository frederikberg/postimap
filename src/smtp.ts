import { Readable } from "node:stream";
import SMTPTransport from "nodemailer/lib/smtp-transport/index.js";
import type { LibraryError } from "./util/failure.js";

export interface SmtpConnection {
  host: string;
  port: number;
  /** No AUTH is attempted without a user. */
  user: string | null;
  password: string;
  tlsRejectUnauthorized: boolean;
}

/**
 * nodemailer transport options for one account's SMTP server: implicit TLS on port 465,
 * otherwise plain with STARTTLS whenever the server offers it.
 *
 * Shared by the outbox and the sign-in probe, so a probe connects exactly the way a send
 * from the account it stands for would.
 */
export function smtpTransportOptions(conn: SmtpConnection): SMTPTransport.Options {
  return {
    host: conn.host,
    port: conn.port,
    secure: conn.port === 465,
    auth: conn.user ? { user: conn.user, pass: conn.password } : undefined,
    tls: { rejectUnauthorized: conn.tlsRejectUnauthorized },
  };
}

/** How a transmission ended. */
export type Transmission =
  /** The server took the message, for every recipient but those it `refused`. */
  | { outcome: "accepted"; refused: LibraryError[] }
  /** Nothing left: the server never saw the end of the message, or it said no. */
  | { outcome: "not sent"; err: unknown }
  /** The server may have the whole message and gave no answer that settles it. */
  | { outcome: "unconfirmed"; err: unknown };

/**
 * Transmit composed bytes over SMTP.
 *
 * `beforeLastByte` runs when the server has accepted sender and recipients and has the whole
 * message except the line that ends it. A server discards a message whose end it never saw,
 * so a failure up to and including `beforeLastByte` means nothing was sent; after it, only
 * the server's answer says whether the message was taken.
 */
export async function transmit(
  options: SMTPTransport.Options,
  message: { envelope: { from: string | false; to: string[] }; messageId: string; raw: Buffer },
  beforeLastByte: () => Promise<void>,
): Promise<Transmission> {
  let failed = false;
  let endGiven = false;
  let handingOver: Promise<void> | undefined;
  async function* body() {
    yield message.raw;
    handingOver = beforeLastByte();
    await handingOver;
    endGiven = !failed;
  }
  const transport = new SMTPTransport(options);
  // The transport's own interface, as nodemailer's mailer calls it. The body is handed over
  // directly because the mailer would read it ahead, before the recipients are accepted.
  const mail = {
    data: {},
    message: {
      getEnvelope: () => message.envelope,
      messageId: () => message.messageId,
      createReadStream: () => Readable.from(body()),
    },
  };
  try {
    const info = await new Promise<SMTPTransport.SentMessageInfo | undefined>((resolve, reject) => {
      transport.send(mail as never, (err, sent) => (err ? reject(err) : resolve(sent)));
    });
    return { outcome: "accepted", refused: (info?.rejectedErrors ?? []) as LibraryError[] };
  } catch (err) {
    failed = true;
    // Still being written when the connection broke: over before the caller takes it back.
    await handingOver?.catch(() => {});
    // Only a complete 4xx or 5xx reply is a refusal; anything else leaves it open.
    const refused = ((err as LibraryError).responseCode ?? 0) >= 400;
    return { outcome: endGiven && !refused ? "unconfirmed" : "not sent", err };
  }
}
