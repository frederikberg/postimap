import { afterEach, expect, test } from "vitest";
import { type MomentContext, setupMoment } from "../../setup/moment-context.js";
import { waitFor } from "../../setup/wait-for.js";

let ctx: MomentContext;
afterEach(async () => {
  await ctx?.close();
});

const mail = (name: string, headers: string[], body = "text") =>
  Buffer.from([`Subject: ${name}`, ...headers, "", body].join("\r\n"), "latin1");

const file = (type: string, name: string) =>
  [
    "--b",
    `Content-Type: ${type}`,
    `Content-Disposition: attachment; filename="${name}"`,
    "",
    "content",
    "--b--",
    "",
  ].join("\r\n");
const parts = 'Content-Type: multipart/mixed; boundary="b"';

/** Everything a sender can get wrong, or do on purpose. A mail left out is a mail lost. */
const HOSTILE: Record<string, Buffer> = {
  "no date worth the name": mail("m", ["Date: sometime last week"]),
  "a date of a year nobody stores": mail("m", ["Date: Mon, 01 Jan 275000 00:00:00 +0000"]),
  "a date before any calendar": mail("m", ["Date: Mon, 01 Jan 0000 00:00:00 +9999"]),
  "no header at all": Buffer.from("\r\nonly a body\r\n"),
  "nothing but a line end": Buffer.from("\r\n"),
  "headers without a body": Buffer.from("Subject: m\r\n"),
  "bytes of no charset": mail("\xff\xfe\x80", ["From: \xe4\xf6 <\xfc@x.test>"], "\xff\xfe\x00\x80"),
  "a zero byte in encoded words": mail("=?utf-8?B?YQBi?=", ["From: =?utf-8?B?YQBi?= <a@x.test>"]),
  "a zero byte in a file's name": mail("m", [parts], file("text/plain", "=?utf-8?B?YQBi?=")),
  "an endless type": mail("m", [parts], file(`application/${"x".repeat(9_000)}`, "f")),
  "a type of odd bytes": mail("m", [parts], file("\x01\x02/\xff\xe4;;=", "f")),
  "a type that is encoded": mail("m", [parts], file("=?utf-8?B?YQBi?=/x", "f")),
  "thousands of references": mail("m", [
    `References: ${Array.from({ length: 3_000 }, (_, i) => `<r${i}@x.test>`).join("\r\n ")}`,
  ]),
  "an endless Message-ID": mail("m", [`Message-ID: <${"i".repeat(20_000)}@x.test>`]),
  "a broken multipart": mail("m", [parts], "--b\r\nContent-Type: multipart/mixed; boundary=c\r\n"),
  "half a surrogate": mail("=?utf-8?B?7aCA?=", []),
};

test("E2E: no mail is left out for what is in it", async () => {
  ctx = await setupMoment("hostile");
  for (const raw of Object.values(HOSTILE)) await ctx.mua.append("INBOX", raw);
  await ctx.start();
  await ctx.reaches("active");
  await waitFor(async () => (await ctx.rows("folders"))[0].initial_sync_done);

  const rows = await ctx.rows("messages");
  const mirrored = new Set(rows.map((row) => Number(row.imap_uid)));
  const missing = Object.keys(HOSTILE).filter((_, index) => !mirrored.has(index + 1));
  expect(missing).toEqual([]);
});
