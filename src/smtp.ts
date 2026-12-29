import { Readable } from "node:stream";
import SMTPTransport from "nodemailer/lib/smtp-transport/index.js";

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

/**
 * Transmit composed bytes over SMTP.
 *
 * `beforeLastByte` runs when the server has accepted sender and recipients and has the whole
 * message except the line that ends it. A server discards a message whose end it never saw,
 * so a failure up to and including `beforeLastByte` means nothing was sent; after it, only
 * the server's answer says whether the message was taken.
 */
export function transmit(
  options: SMTPTransport.Options,
  message: { envelope: { from: string | false; to: string[] }; messageId: string; raw: Buffer },
  beforeLastByte: () => Promise<void>,
): Promise<void> {
  async function* body() {
    yield message.raw;
    await beforeLastByte();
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
  return new Promise((resolve, reject) => {
    transport.send(mail as never, (err: Error | null) => (err ? reject(err) : resolve()));
  });
}
