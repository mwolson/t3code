import * as Digest from "effect/crypto/Digest";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Hex from "effect/encoding/Hex";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { RelayDb, RelayTransactions } from "t3code-relay/db";

export interface Migration {
  readonly name: string;
  readonly sha256: string;
  readonly sql: string;
}
export class MigrationError extends Schema.TaggedError<MigrationError>()("MigrationError", {
  operation: Schema.Literals(["read", "apply", "verify"]),
  cause: Schema.Defect(),
}) {
  override get message(): string {
    return "Personal relay migration failed.";
  }
}

export const loadMigrations = Effect.fn("personalRelay.loadMigrations")(
  function* (paths: { readonly relay: string; readonly personal: string }) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const digest = yield* Digest.Digest;
    const migrations: Migration[] = [];
    const append = Effect.fnUntraced(function* (name: string, file: string) {
      const sql = yield* fs.readFileString(file);
      const sha256 = Hex.encode(yield* digest.digest(Digest.sha256, new TextEncoder().encode(sql)));
      migrations.push({ name, sql, sha256 });
    });
    for (const name of (yield* fs.readDirectory(paths.relay)).sort()) {
      yield* append(`relay/${name}`, path.join(paths.relay, name, "migration.sql"));
    }
    for (const name of (yield* fs.readDirectory(paths.personal))
      .filter((name) => name.endsWith(".sql"))
      .sort()) {
      yield* append(`personal/${name}`, path.join(paths.personal, name));
    }
    return migrations;
  },
  Effect.mapError((cause) => new MigrationError({ operation: "read", cause })),
);

/**
 * Splits a SQL migration chunk into individual statements for drivers that
 * execute `sql.unsafe` through Postgres extended query protocol (one command
 * per statement), respecting quotes, dollar-quoted blocks, and comments.
 */
export function splitSqlStatements(sqlText: string): ReadonlyArray<string> {
  const statements: Array<string> = [];
  let start = 0;
  let i = 0;
  let inSingle = false;
  let inDouble = false;
  let inLineComment = false;
  let blockCommentDepth = 0;
  let dollarTag: string | null = null;
  const len = sqlText.length;

  const pushSlice = (end: number) => {
    const trimmed = sqlText.slice(start, end).trim();
    if (trimmed.length > 0 && trimmed.replace(/--[^\n]*(?:\n|$)/g, "").trim().length > 0) {
      statements.push(trimmed);
    }
  };

  while (i < len) {
    const ch = sqlText[i]!;
    const next = i + 1 < len ? sqlText[i + 1] : "";

    if (inLineComment) {
      if (ch === "\n") inLineComment = false;
      i += 1;
      continue;
    }
    if (blockCommentDepth > 0) {
      if (ch === "/" && next === "*") {
        blockCommentDepth += 1;
        i += 2;
      } else if (ch === "*" && next === "/") {
        blockCommentDepth -= 1;
        i += 2;
      } else {
        i += 1;
      }
      continue;
    }
    if (dollarTag !== null) {
      if (sqlText.startsWith(dollarTag, i)) {
        i += dollarTag.length;
        dollarTag = null;
      } else {
        i += 1;
      }
      continue;
    }
    if (inSingle) {
      if (ch === "'" && next === "'") {
        i += 2;
      } else if (ch === "'") {
        inSingle = false;
        i += 1;
      } else {
        i += 1;
      }
      continue;
    }
    if (inDouble) {
      if (ch === '"' && next === '"') {
        i += 2;
      } else if (ch === '"') {
        inDouble = false;
        i += 1;
      } else {
        i += 1;
      }
      continue;
    }

    if (ch === "-" && next === "-") {
      inLineComment = true;
      i += 2;
      continue;
    }
    if (ch === "/" && next === "*") {
      blockCommentDepth = 1;
      i += 2;
      continue;
    }
    if (ch === "'") {
      inSingle = true;
      i += 1;
      continue;
    }
    if (ch === '"') {
      inDouble = true;
      i += 1;
      continue;
    }
    if (ch === "$") {
      const rest = sqlText.slice(i);
      const match = /^\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$/.exec(rest);
      if (match !== null) {
        dollarTag = match[0];
        i += dollarTag.length;
        continue;
      }
    }
    if (ch === ";") {
      pushSlice(i);
      start = i + 1;
    }
    i += 1;
  }
  pushSlice(len);
  return statements;
}

export const migrate = Effect.fn("personalRelay.migrate")(function* (
  migrations: ReadonlyArray<Migration>,
) {
  const db = yield* RelayDb;
  const transactions = yield* RelayTransactions;
  const sql = db.$client;
  for (const migration of migrations) {
    yield* transactions
      .withTransaction(
        Effect.gen(function* () {
          yield* sql`SELECT pg_advisory_xact_lock(hashtextextended('t3-relay:migrate', 0))`;
          yield* sql.unsafe(`CREATE TABLE IF NOT EXISTS personal_relay_migrations (
        name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now()
      )`);
          const rows = yield* sql<{
            sha256: string;
          }>`SELECT sha256 FROM personal_relay_migrations WHERE name = ${migration.name}`;
          if (rows[0] !== undefined) {
            if (rows[0].sha256 !== migration.sha256)
              return yield* new MigrationError({
                operation: "verify",
                cause: `Checksum mismatch: ${migration.name}`,
              });
            return;
          }
          if (migration.name === "relay/20261228095028_delivery_attempts_job_key") {
            // Earlier personal-relay builds wrote relay_delivery_attempts with NULL source_job_id.
            // Backfill from the previous PK (id) before promoting source_job_id to the primary key.
            yield* sql`UPDATE relay_delivery_attempts SET source_job_id = id WHERE source_job_id IS NULL`;
          }
          for (const chunk of migration.sql.split("--> statement-breakpoint")) {
            for (const statement of splitSqlStatements(chunk)) {
              yield* sql.unsafe(statement);
            }
          }
          yield* sql`INSERT INTO personal_relay_migrations (name, sha256) VALUES (${migration.name}, ${migration.sha256})`;
        }),
      )
      .pipe(Effect.mapError((cause) => new MigrationError({ operation: "apply", cause })));
  }
});

export const verifyMigrations = Effect.fn("personalRelay.verifyMigrations")(
  function* (migrations: ReadonlyArray<Migration>) {
    const db = yield* RelayDb;
    const sql = db.$client;
    const table = yield* sql<{
      name: string | null;
    }>`SELECT to_regclass('personal_relay_migrations')::text AS name`;
    if (table[0]?.name == null)
      return yield* new MigrationError({ operation: "verify", cause: "Migration ledger missing" });
    const rows = yield* sql<{
      name: string;
      sha256: string;
    }>`SELECT name, sha256 FROM personal_relay_migrations`;
    if (
      rows.length !== migrations.length ||
      migrations.some(
        (file) => !rows.some((row) => row.name === file.name && row.sha256 === file.sha256),
      )
    ) {
      return yield* new MigrationError({
        operation: "verify",
        cause: "Pending, unknown or changed migration",
      });
    }
  },
  Effect.mapError((cause) => new MigrationError({ operation: "verify", cause })),
);
