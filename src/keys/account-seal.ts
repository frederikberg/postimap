import {
  blindHash,
  DIGEST_LENGTH,
  keyIdOf,
  keywordHashes,
  msgKeyContent,
  open,
  type SealKey,
  seal,
} from "../seal/codec.js";

/** What a sealed column holds; the name is bound into the encryption (docs/classification.json). */
export type Domain =
  | "account.name"
  | "account.connection"
  | "account.state_error"
  | "account.capabilities"
  | "folder.imap_name"
  | "folder.display_name"
  | "folder.sync_error"
  | "message.message_id"
  | "message.in_reply_to"
  | "message.references"
  | "message.envelope"
  | "message.body_text"
  | "message.body_html"
  | "message.raw_headers"
  | "message.raw_source"
  | "message.keywords"
  | "attachment.filename"
  | "attachment.content_id"
  | "attachment.data"
  | "sync_state.last_error"
  | "sync_queue.error"
  | "sync_audit.detail"
  | "outbox.draft"
  | "outbox.error"
  | "outbox_attachment.meta"
  | "sync_notification.error"
  | "sync_notification.detail"
  | "dav_account.name"
  | "dav_account.connection"
  | "dav_account.state_error"
  | "dav_account.discovered"
  | "dav_collection.href"
  | "dav_collection.slug"
  | "dav_collection.display_name"
  | "dav_collection.description"
  | "dav_collection.sync_error"
  | "dav_object.href"
  | "dav_object.data"
  | "dav_object.uid"
  | "dav_object.envelope"
  | "dav_sync_queue.error"
  | "dav_notification.error"
  | "dav_notification.detail"
  | "probe.request"
  | "probe.error";

/**
 * No key is held for the account, or not the one a value names (`missing`: the account's set
 * of keys changed and the new ones are not here yet). Neither a failure nor worth an attempt:
 * whoever meets it puts its work back as it was, and it goes on when the keys arrive.
 */
export class LockedError extends Error {
  constructor(readonly reason: "locked" | "unreachable" | "incomplete" | "missing" = "locked") {
    super("No key is held for this account");
    this.name = "LockedError";
  }
}

/** The keys of one account: one to seal with, that one and the retired ones to open with. */
export interface KeyRing {
  current: SealKey;
  byId: ReadonlyMap<string, SealKey>;
}

/** Where a seal looks its keys up, at every use. */
export interface RingSource {
  ring(accountId: string): KeyRing | null;
  epoch(accountId: string): number;
}

/**
 * Seals and opens the values of one account. The keys are looked up at every use and never
 * remembered, so dropping them stops work already under way at its next value.
 */
export class AccountSeal {
  constructor(
    readonly accountId: string,
    private source: RingSource,
  ) {}

  /** Whether the keys are held right now. */
  get available(): boolean {
    return this.source.ring(this.accountId) !== null;
  }

  /** Changes whenever the keys are dropped: equal before and after means never locked between. */
  get epoch(): number {
    return this.source.epoch(this.accountId);
  }

  private ring(): KeyRing {
    const ring = this.source.ring(this.accountId);
    if (!ring) throw new LockedError();
    return ring;
  }

  seal(domain: Domain, content: Buffer, compress = true): Buffer {
    return seal(this.ring().current, content, domain, { compress });
  }

  open(domain: Domain, sealed: Buffer): Buffer {
    const ring = this.ring();
    const key = ring.byId.get(keyIdOf(sealed, domain).toString("hex"));
    if (!key) throw new LockedError("missing");
    return open(key, sealed, domain);
  }

  sealText(domain: Domain, text: string): Buffer;
  sealText(domain: Domain, text: string | null | undefined): Buffer | null;
  sealText(domain: Domain, text: string | null | undefined): Buffer | null {
    return text == null ? null : this.seal(domain, Buffer.from(text));
  }

  openText(domain: Domain, sealed: Buffer): string;
  openText(domain: Domain, sealed: Buffer | null): string | null;
  openText(domain: Domain, sealed: Buffer | null): string | null {
    return sealed === null ? null : this.open(domain, sealed).toString("utf8");
  }

  sealJson(domain: Domain, value: unknown): Buffer {
    return this.seal(domain, Buffer.from(JSON.stringify(value)));
  }

  /** A list; an empty one is NULL, as in every sealed column. */
  sealList(domain: Domain, list: string[] | null): Buffer | null {
    return list && list.length > 0 ? this.sealJson(domain, list) : null;
  }

  openJson<T>(domain: Domain, sealed: Buffer): T;
  openJson<T>(domain: Domain, sealed: Buffer | null): T | null;
  openJson<T>(domain: Domain, sealed: Buffer | null): T | null {
    return sealed === null ? null : (JSON.parse(this.open(domain, sealed).toString("utf8")) as T);
  }

  /** The bytes of a sealed value a queue entry carries in hex. */
  openHex(domain: Domain, hex: unknown): string | null {
    return typeof hex === "string" ? this.openText(domain, Buffer.from(hex, "hex")) : null;
  }

  hash(domain: Domain, text: string): Buffer {
    return blindHash(this.ring().current, text, domain);
  }

  digest(domain: Domain, content: Buffer | string): Buffer {
    return blindHash(this.ring().current, content, domain, DIGEST_LENGTH);
  }

  keywordHashes(keywords: string[]): Buffer[] {
    return keywordHashes(this.ring().current, keywords);
  }

  msgKey(message: Parameters<typeof msgKeyContent>[0]): Buffer {
    return blindHash(this.ring().current, msgKeyContent(message), "message.msg_key");
  }
}

/** Hands out the seal of an account; the one thing the processors know of keys. */
export type SealOf = (accountId: string) => AccountSeal;

/** Whether work that failed with `err` was cut short by the keys going away. */
export function stoppedByLock(err: unknown, seal: AccountSeal, epoch: number): boolean {
  return err instanceof LockedError || seal.epoch !== epoch;
}
