import { readFileSync } from "node:fs";
import { expect, test } from "vitest";
import { SEALED_TABLES } from "../../src/db/sealed-tables.js";

/** A column left out would keep its old key for good, and the delete of that key would fail. */
test("the values a new key is given to are those the classification seals with an account's key", () => {
  const { tables } = JSON.parse(
    readFileSync(new URL("../../docs/classification.json", import.meta.url), "utf8"),
  ) as {
    tables: Record<
      string,
      { columns: Record<string, { form: string; key?: string; domain?: string }> }
    >;
  };
  const classified = Object.entries(tables).flatMap(([table, { columns }]) =>
    Object.entries(columns)
      .filter(([, column]) => column.form === "sealed" && column.key !== "probe")
      .map(([name, column]) => `${table}.${name} ${column.domain}`),
  );
  const moved = SEALED_TABLES.flatMap(({ table, columns }) =>
    Object.entries(columns).map(([name, domain]) => `${table}.${name} ${domain}`),
  );
  expect(classified.length).toBeGreaterThan(40);
  expect(moved.sort()).toEqual(classified.sort());
});
