import * as http from "node:http";
import type * as net from "node:net";
import { env } from "./env.js";
import type { Fate } from "./imap-relay.js";

export interface HttpRelay {
  url: string;
  /** Decide each request's fate by method and path; a number answers with that status instead. */
  onRequest(rule: ((method: string, path: string) => Fate | number) | null): void;
  /** Method and path of every request that arrived. */
  seen: string[];
  cut(): void;
  close(): Promise<void>;
}

/** A relay to the test DAV server on which one exact request, or its answer, can be lost. */
export async function startDavRelay(): Promise<HttpRelay> {
  let rule: ((method: string, path: string) => Fate | number) | null = null;
  const seen: string[] = [];
  const sockets = new Set<net.Socket>();
  const server = http.createServer((req, res) => {
    const method = req.method ?? "";
    const path = req.url ?? "/";
    const chunks: Buffer[] = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", () => {
      seen.push(`${method} ${path}`);
      const fate = rule?.(method, path) ?? "pass";
      if (typeof fate === "number") {
        res.writeHead(fate).end();
        return;
      }
      if (fate === "cut") {
        req.socket.destroy();
        return;
      }
      const own = `http://127.0.0.1:${(server.address() as net.AddressInfo).port}`;
      const there = `http://${env.RADICALE_HOST}:${env.RADICALE_PORT}`;
      const headers = { ...req.headers, host: `${env.RADICALE_HOST}:${env.RADICALE_PORT}` };
      const destination = headers.destination;
      if (typeof destination === "string") headers.destination = destination.replace(own, there);
      const upstream = http.request(
        { host: env.RADICALE_HOST, port: env.RADICALE_PORT, method, path, headers },
        (answer) => {
          if (fate === "swallow answer") {
            answer.resume();
            answer.on("end", () => req.socket.destroy());
            return;
          }
          res.writeHead(answer.statusCode ?? 502, answer.headers);
          answer.pipe(res);
        },
      );
      upstream.on("error", () => req.socket.destroy());
      upstream.end(Buffer.concat(chunks));
    });
  });
  server.on("connection", (socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const cut = () => {
    for (const socket of sockets) socket.destroy();
  };
  return {
    url: `http://127.0.0.1:${(server.address() as net.AddressInfo).port}/`,
    onRequest: (next) => {
      rule = next;
    },
    seen,
    cut,
    close: () => {
      const closed = new Promise<void>((resolve) => server.close(() => resolve()));
      cut();
      return closed;
    },
  };
}
