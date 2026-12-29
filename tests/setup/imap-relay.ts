import * as net from "node:net";
import * as tls from "node:tls";
import { env } from "./env.js";
import type { Relay } from "./service.js";

/** What becomes of a command: passed on, never arriving, or arriving with its answer lost. */
export type Fate = "pass" | "cut" | "swallow answer";

export interface ImapRelay extends Relay {
  /** Decide each command's fate from what the client wrote; replaces the last such rule. */
  onCommand(rule: ((command: string) => Fate) | null): void;
  /** Take capabilities out of what the server announces. */
  hide(...capabilities: string[]): void;
}

/**
 * A relay to the test mail server that sees the commands: it speaks TLS to the server and
 * plain text to the client, so a test can break the line at one exact command.
 */
export async function startImapRelay(): Promise<ImapRelay> {
  const sockets = new Set<net.Socket>();
  let rule: ((command: string) => Fate) | null = null;
  // Compressed, the commands could not be read.
  let hidden = ["COMPRESS=DEFLATE"];
  let away = false;
  let deaf = false;

  const server = net.createServer((client) => {
    if (away) {
      client.destroy();
      return;
    }
    const raw = net.connect(env.IMAP_PORT, env.IMAP_HOST);
    const drop = () => {
      client.destroy();
      raw.destroy();
    };
    for (const socket of [client, raw]) {
      sockets.add(socket);
      socket.on("error", () => {});
      socket.on("close", () => {
        sockets.delete(socket);
        drop();
      });
    }
    raw.once("data", () => {
      raw.write("relay STARTTLS\r\n");
      raw.once("data", () => {
        const upstream = tls.connect({ socket: raw, rejectUnauthorized: false }, () => {
          let swallowing = false;
          client.write("* OK relay ready\r\n");
          client.on("data", (chunk) => {
            const fate = rule?.(chunk.toString("latin1")) ?? "pass";
            if (fate === "cut") {
              drop();
              return;
            }
            if (fate === "swallow answer") swallowing = true;
            upstream.write(chunk);
          });
          upstream.on("data", (chunk) => {
            if (deaf || swallowing) return;
            let text = chunk.toString("latin1");
            for (const name of hidden) {
              text = text.replace(new RegExp(` ${name}(?=[ \\]\\r])`, "g"), "");
            }
            client.write(Buffer.from(text, "latin1"));
          });
        });
        upstream.on("error", drop);
      });
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const cut = () => {
    for (const socket of [...sockets]) socket.destroy();
  };
  return {
    host: "127.0.0.1",
    port: (server.address() as net.AddressInfo).port,
    onCommand: (next) => {
      rule = next;
    },
    hide: (...names) => {
      hidden = ["COMPRESS=DEFLATE", ...names];
    },
    cut,
    outage: async (ms) => {
      away = true;
      cut();
      await new Promise((resolve) => setTimeout(resolve, ms));
      away = false;
    },
    deafen: (on) => {
      deaf = on;
    },
    close: () => {
      const closed = new Promise<void>((resolve) => server.close(() => resolve()));
      cut();
      return closed;
    },
  };
}
