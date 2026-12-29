import { readFileSync } from "node:fs";
import * as path from "node:path";
import type postgres from "postgres";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { connectPg, createTestSchema, dropTestSchema } from "../../setup/pg-helpers.js";

interface Column {
  form: "readable" | "sealed" | "hash" | "digest" | "wrapped";
  reason?: string;
  key?: string;
  domain?: string;
  holds?: string;
  array?: boolean;
  consumer: string[];
}

interface Classification {
  unclassified_tables: Record<string, string>;
  tables: Record<
    string,
    { holds: string; consumer_delete: boolean; columns: Record<string, Column> }
  >;
}

const classification: Classification = JSON.parse(
  readFileSync(path.resolve(import.meta.dirname, "../../../docs/classification.json"), "utf8"),
);

/** The database type a column of each form must have. */
const TYPE_OF_FORM: Record<Column["form"], string[]> = {
  sealed: ["sealed"],
  hash: ["blind_hash", "_bytea"],
  digest: ["digest"],
  readable: [],
  wrapped: ["bytea"],
};
const CONTENT_TYPES = new Set(["sealed", "blind_hash", "digest"]);

let pgSql: postgres.Sql;
let schema: string;

beforeAll(async () => {
  const bootstrapSql = connectPg();
  schema = await createTestSchema(bootstrapSql);
  await bootstrapSql.end();
  pgSql = connectPg(schema);
});

afterAll(async () => {
  if (pgSql && schema) {
    await dropTestSchema(pgSql, schema);
    await pgSql.end();
  }
});

/** Everything in which the schema and the classification disagree. */
async function disagreements(): Promise<string[]> {
  const rows = await pgSql<
    { table_name: string; column_name: string; type: string; can: string[]; can_delete: boolean }[]
  >`
    SELECT c.table_name, c.column_name, COALESCE(c.domain_name, c.udt_name) AS type,
           array_remove(ARRAY[
             CASE WHEN has_column_privilege('postimap_app', q.name, c.column_name, 'SELECT') THEN 'select' END,
             CASE WHEN has_column_privilege('postimap_app', q.name, c.column_name, 'INSERT') THEN 'insert' END,
             CASE WHEN has_column_privilege('postimap_app', q.name, c.column_name, 'UPDATE') THEN 'update' END
           ], NULL) AS can,
           has_table_privilege('postimap_app', q.name, 'DELETE') AS can_delete
    FROM information_schema.columns c
    JOIN information_schema.tables t USING (table_schema, table_name)
    CROSS JOIN LATERAL (SELECT format('%I.%I', c.table_schema, c.table_name) AS name) q
    WHERE c.table_schema = ${schema} AND t.table_type = 'BASE TABLE'
  `;
  const problems: string[] = [];
  const seen = new Set<string>();
  for (const row of rows) {
    if (row.table_name in classification.unclassified_tables) continue;
    const name = `${row.table_name}.${row.column_name}`;
    seen.add(name);
    const table = classification.tables[row.table_name];
    const column = table?.columns[row.column_name];
    if (!column) {
      problems.push(`${name} is not classified`);
      continue;
    }
    const wanted = TYPE_OF_FORM[column.form];
    if (column.form === "readable" ? CONTENT_TYPES.has(row.type) : !wanted.includes(row.type)) {
      problems.push(`${name} is classified ${column.form} and has the type ${row.type}`);
    }
    if (column.form === "readable" || column.form === "wrapped" ? !column.reason : !column.domain) {
      problems.push(`${name} lacks its ${column.form === "sealed" ? "domain" : "reason"}`);
    }
    if (column.consumer.join() !== row.can.join()) {
      problems.push(
        `${name}: the consumer may [${row.can}], the classification says [${column.consumer}]`,
      );
    }
    if (table.consumer_delete !== row.can_delete) {
      problems.push(
        `${row.table_name}: consumer_delete is ${table.consumer_delete}, the grant says ${row.can_delete}`,
      );
    }
  }
  for (const [tableName, table] of Object.entries(classification.tables)) {
    for (const columnName of Object.keys(table.columns)) {
      if (!seen.has(`${tableName}.${columnName}`))
        problems.push(`${tableName}.${columnName} is classified and does not exist`);
    }
  }
  return [...new Set(problems)];
}

describe("column classification", () => {
  test("names every column with its form, its type and what the consumer may do", async () => {
    expect(await disagreements()).toEqual([]);
  });

  test("a column added without an entry is reported", async () => {
    await pgSql`ALTER TABLE folders ADD COLUMN nickname text`;
    try {
      expect(await disagreements()).toEqual(["folders.nickname is not classified"]);
    } finally {
      await pgSql`ALTER TABLE folders DROP COLUMN nickname`;
    }
  });

  test("a readable entry for an encrypted column is reported", async () => {
    await pgSql`ALTER TABLE folders ADD COLUMN note sealed`;
    classification.tables.folders.columns.note = {
      form: "readable",
      reason: "x",
      consumer: ["select"],
    };
    try {
      expect(await disagreements()).toEqual([
        "folders.note is classified readable and has the type sealed",
      ]);
    } finally {
      delete classification.tables.folders.columns.note;
      await pgSql`ALTER TABLE folders DROP COLUMN note`;
    }
  });

  test("a sealed column refuses bytes that are not sealed", async () => {
    await expect(
      pgSql`INSERT INTO key_holders (id, generation, key_id) VALUES (gen_random_uuid(), 1, 'k') RETURNING id`.then(
        ([holder]) =>
          pgSql`INSERT INTO accounts (key_holder_id, name, connection)
                VALUES (${holder.id}, ${Buffer.from("me@example.com")}, ${Buffer.from("{}")})`,
      ),
    ).rejects.toThrow(/sealed_check/);
  });
});
