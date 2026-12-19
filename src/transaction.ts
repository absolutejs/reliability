import { check, connectionIssue } from "./rules";
export type SqlQueryResult = {
  command?: string;
  rowCount?: number | null;
  rows: Array<Record<string, unknown>>;
};
export type SqlClient = {
  query: (
    text: string,
    values?: ReadonlyArray<unknown>,
  ) => Promise<SqlQueryResult>;
};
export type SqlPool = {
  connect: () => Promise<SqlClient & { release: (discard?: boolean) => void }>;
};
export type TransactionRunner = {
  transaction: <T>(run: (client: SqlClient) => Promise<T>) => Promise<T>;
};
/** Discard clients whose transaction state is uncertain. Never retry the callback. */
export const createPostgresTransactionRunner = (
  pool: SqlPool,
): TransactionRunner => {
  check(connectionIssue(typeof pool?.connect === "function"));
  return {
    transaction: async (run) => {
      const client = await pool.connect();
      let discard = true;
      try {
        await client.query("BEGIN");
        let result;
        try {
          result = await run(client);
        } catch (error) {
          try {
            await client.query("ROLLBACK");
            discard = false;
          } catch {
            /* retain original error */
          }
          throw error;
        }
        const committed = await client.query("COMMIT");
        if (committed.command && committed.command !== "COMMIT")
          throw Error("transaction did not commit");
        discard = false;
        return result;
      } finally {
        client.release(discard);
      }
    },
  };
};
