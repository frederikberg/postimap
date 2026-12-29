import * as net from "node:net";

export interface ReceivedMail {
  recipients: string[];
  /** What the server holds of the message, dot-unstuffed when it is complete. */
  raw: string;
  /** Whether the line that ends the message arrived. Only then is a server free to deliver it. */
  complete: boolean;
}

/** What the server does once it has the whole message: a reply line, or a function that owns the socket. */
export type EndOfData = string | ((socket: net.Socket, mail: ReceivedMail) => void);

export interface ScriptedSmtp {
  host: string;
  port: number;
  mails: ReceivedMail[];
  /** Everything the client wrote, credentials included. */
  transcript: () => string;
  /** One entry per message to come; the last one stays in force. */
  onEnd(...answers: EndOfData[]): void;
  /** Reply to RCPT TO by address; anything not named is accepted. */
  refuse(address: string, reply: string): void;
  /** Drop every connection. */
  cut(): void;
  close(): Promise<void>;
}

/** An SMTP server without TLS whose answer to the end of a message is the test's to choose. */
export async function startScriptedSmtp(): Promise<ScriptedSmtp> {
  const mails: ReceivedMail[] = [];
  const refusals = new Map<string, string>();
  const written: Buffer[] = [];
  let answers: EndOfData[] = ["250 2.0.0 taken"];
  const sockets = new Set<net.Socket>();

  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    socket.on("error", () => {});
    const reply = (line: string) => socket.write(`${line}\r\n`);
    let buffer = "";
    let mail: ReceivedMail | null = null;
    let recipients: string[] = [];
    reply("220 scripted.test ESMTP");
    socket.on("data", (chunk) => {
      written.push(chunk);
      buffer += chunk.toString("latin1");
      while (true) {
        if (mail) {
          mail.raw = buffer;
          const end = buffer.indexOf("\r\n.\r\n");
          if (end === -1) return;
          mail.raw = buffer.slice(0, end + 2).replace(/^\.\./gm, ".");
          mail.complete = true;
          buffer = buffer.slice(end + 5);
          const done = mail;
          mail = null;
          const answer = answers.length > 1 ? (answers.shift() as EndOfData) : answers[0];
          if (typeof answer === "string") reply(answer);
          else answer(socket, done);
          continue;
        }
        const at = buffer.indexOf("\r\n");
        if (at === -1) return;
        const line = buffer.slice(0, at);
        buffer = buffer.slice(at + 2);
        const verb = line.slice(0, 4).toUpperCase();
        if (verb === "EHLO")
          socket.write("250-scripted.test\r\n250-AUTH PLAIN\r\n250 8BITMIME\r\n");
        else if (verb === "AUTH") reply("235 2.7.0 ok");
        else if (verb === "MAIL") {
          recipients = [];
          reply("250 ok");
        } else if (verb === "RCPT") {
          const address = /<(.*?)>/.exec(line)?.[1] ?? "";
          const refusal = refusals.get(address);
          if (!refusal) recipients.push(address);
          reply(refusal ?? "250 ok");
        } else if (verb === "DATA") {
          mail = { recipients, raw: "", complete: false };
          mails.push(mail);
          reply("354 go ahead");
        } else if (verb === "QUIT") {
          reply("221 bye");
          socket.end();
        } else reply("250 ok");
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));

  return {
    host: "127.0.0.1",
    port: (server.address() as net.AddressInfo).port,
    mails,
    transcript: () => Buffer.concat(written).toString("latin1"),
    onEnd: (...next) => {
      answers = next;
    },
    refuse: (address, reply) => {
      refusals.set(address, reply);
    },
    cut: () => {
      for (const socket of sockets) socket.destroy();
    },
    close: () => {
      for (const socket of sockets) socket.destroy();
      return new Promise((resolve) => server.close(() => resolve()));
    },
  };
}
