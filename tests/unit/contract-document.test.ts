import { readFileSync } from "node:fs";
import * as path from "node:path";
import { expect, test } from "vitest";

const docs = path.resolve(import.meta.dirname, "../../docs");
const classification = JSON.parse(readFileSync(path.join(docs, "classification.json"), "utf8"));
const contract = readFileSync(path.join(docs, "consumer-contract.md"), "utf8");

/** The column tables of the contract, each as "column form consumer" lines. */
function documentedTables(): string[][] {
  const tables: string[][] = [];
  let current: string[] | null = null;
  for (const line of contract.split("\n")) {
    if (line.startsWith("| column | form | consumer |")) {
      current = [];
      tables.push(current);
    } else if (current && line.startsWith("| `")) {
      const [column, form, consumer] = line
        .split("|")
        .slice(1, 4)
        .map((cell) => cell.trim());
      current.push(`${column.replaceAll("`", "")} ${form} ${consumer}`);
    } else if (current && !line.startsWith("|")) {
      current = null;
    }
  }
  return tables;
}

test("the contract's column tables are the classification", () => {
  const classified = Object.values(classification.tables).map((table) =>
    Object.entries(
      (table as { columns: Record<string, { form: string; consumer: string[] }> }).columns,
    ).map(([column, entry]) => {
      const writes = entry.consumer.filter((privilege) => privilege !== "select").join(", ");
      return `${column} ${entry.form} ${writes || (entry.consumer.includes("select") ? "read" : "none")}`;
    }),
  );
  expect(
    documentedTables()
      .map((table) => table.join("\n"))
      .sort(),
  ).toEqual(classified.map((table) => table.join("\n")).sort());
});
