import type postgres from "postgres";

/** Every way a value written by mistake would still show its content. */
function formsOf(marker: string): { form: string; needle: string; exact: boolean }[] {
  const bytes = Buffer.from(marker);
  // Three alignments, each without the characters its neighbours have a part in.
  const base64 = [0, 1, 2].map((shift) => {
    const text = Buffer.concat([Buffer.alloc(shift), bytes])
      .toString("base64")
      .replace(/=+$/, "");
    return text.slice(Math.ceil((shift * 8) / 6), Math.floor(((shift + bytes.length) * 8) / 6));
  });
  return [
    { form: "text", needle: marker.toLowerCase(), exact: false },
    { form: "hex", needle: bytes.toString("hex"), exact: false },
    { form: "hex", needle: Buffer.from(marker.toLowerCase()).toString("hex"), exact: false },
    ...base64.map((needle) => ({ form: "base64", needle, exact: true })),
  ];
}

export interface Find {
  marker: string;
  form: string;
  where: string;
}

/** Look for every marker, in every form, in `text`. */
export function search(markers: Record<string, string>, where: string, text: string): Find[] {
  const lower = text.toLowerCase();
  return Object.entries(markers).flatMap(([marker, value]) =>
    formsOf(value)
      .filter(({ needle, exact }) => (exact ? text : lower).includes(needle))
      .map(({ form }) => ({ marker, form, where })),
  );
}

/** Every column of every table in the database, whatever the migrations have made. */
export async function searchTables(
  sql: postgres.Sql,
  markers: Record<string, string>,
): Promise<{ finds: Find[]; tables: string[] }> {
  const tables = await sql<{ name: string }[]>`
    SELECT table_name AS name FROM information_schema.tables
    WHERE table_schema = 'public' AND table_type = 'BASE TABLE' ORDER BY 1`;
  const finds: Find[] = [];
  for (const { name } of tables) {
    const rows = await sql`SELECT to_jsonb(t)::text AS row FROM ${sql(name)} t`;
    for (const { row } of rows) {
      for (const [column, value] of Object.entries(JSON.parse(row) as object)) {
        const text = typeof value === "string" ? value : JSON.stringify(value);
        finds.push(...search(markers, `${name}.${column}`, text));
      }
    }
  }
  return {
    finds: [...new Set(finds.map((find) => JSON.stringify(find)))].map((f) => JSON.parse(f)),
    tables: tables.map((t) => t.name),
  };
}
