import type SMTPTransport from "nodemailer/lib/smtp-transport/index.js";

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
