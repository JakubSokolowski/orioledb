import pg from "pg";
import * as sdk from "@jakubsokolowski/savescum";
import type { ElleOp, TxOpEntry, WorkloadRuleContext } from "@jakubsokolowski/savescum";
import {
  BtreeOracle,
  SavepointOracle,
  canonicalSnapshotDigest,
  compareIndexScans,
  evaluateClusterConvergence,
  type BtreeKeyChange,
  type BtreeRow,
  type NodeSnapshot,
  type SavepointRow,
} from "./oracle.ts";

const { Client } = pg;

const PRIMARY_HOST = process.env.ORIOLE_PRIMARY_HOST ?? "oriole1";
const REPLICA_HOST = process.env.ORIOLE_REPLICA_HOST ?? "oriole2";
const PG_USER = process.env.ORIOLE_USER ?? "postgres";
const PG_DATABASE = process.env.ORIOLE_DATABASE ?? "oriole";

const ELLE_KEYS = ["k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"] as const;
const MAX_BTREE_KEY = 48;

interface PgOk<T> {
  ok: true;
  value: T;
}

interface PgErr {
  ok: false;
  transient: boolean;
  serializationFailure: boolean;
  code: string;
  message: string;
}

type PgCallResult<T> = PgOk<T> | PgErr;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function classifyPgError(err: unknown): PgErr {
  const obj = typeof err === "object" && err !== null ? (err as Record<string, unknown>) : null;
  const code = typeof obj?.code === "string" ? obj.code : "";
  const message = err instanceof Error ? err.message : String(err ?? "");
  const serializationFailure = code === "40001" || code === "40P01";
  const transient =
    serializationFailure ||
    sdk.isScopedTransientError(err, {
      baseCodes: [
        "08000",
        "08001",
        "08003",
        "08004",
        "08006",
        "08007",
        "08P01",
        "25006",
        "53000",
        "53100",
        "53200",
        "53300",
        "57000",
        "57014",
        "57P01",
        "57P02",
        "57P03",
        "ECONNREFUSED",
        "ECONNRESET",
        "ETIMEDOUT",
        "EPIPE",
        "EHOSTUNREACH",
        "ENETUNREACH",
      ],
      basePatterns: [
        "connection terminated",
        "timeout",
        "terminating connection",
        "starting up",
        "shutting down",
        "recovery mode",
        "conflict with recovery",
        "could not serialize",
        "deadlock",
        "socket",
        "econn",
        "etimedout",
        "client has encountered a connection error",
        "read-only transaction",
        "not yet accepting connections",
      ],
    });
  return { ok: false, transient, serializationFailure, code, message };
}

interface PgClientLike {
  connect(): Promise<void>;
  end(): Promise<void>;
  query(text: string, values?: readonly unknown[]): Promise<{ rows: unknown[] }>;
  on(event: string, listener: (...args: unknown[]) => void): unknown;
}

async function queryRows<R>(
  client: PgClientLike,
  text: string,
  values?: readonly unknown[]
): Promise<R[]> {
  const res = values !== undefined ? await client.query(text, values) : await client.query(text);
  return (res.rows ?? []) as R[];
}

async function withPgClient<T>(
  host: string,
  fn: (client: PgClientLike) => Promise<T>,
  timeoutMs = 2500
): Promise<PgCallResult<T>> {
  const client: PgClientLike = new Client({
    host,
    port: 5432,
    user: PG_USER,
    database: PG_DATABASE,
    connectionTimeoutMillis: timeoutMs,
    statement_timeout: Math.max(800, timeoutMs - 300),
    query_timeout: timeoutMs,
  });
  // Prevent unhandled EventEmitter errors when tcp_rst/power_loss drops sockets mid-query.
  client.on("error", () => {});
  try {
    await client.connect();
    const value = await fn(client);
    return { ok: true, value };
  } catch (err) {
    return classifyPgError(err);
  } finally {
    await client.end().catch(() => {});
  }
}

function parseIntArray(raw: unknown): number[] {
  if (Array.isArray(raw)) {
    return raw.map((v) => Number(v)).filter((v) => Number.isFinite(v));
  }
  if (typeof raw === "string") {
    const trimmed = raw.trim();
    if (trimmed === "{}" || trimmed === "") return [];
    const inner = trimmed.startsWith("{") && trimmed.endsWith("}") ? trimmed.slice(1, -1) : trimmed;
    if (inner === "") return [];
    return inner.split(",").map((s) => Number(s.trim()));
  }
  return [];
}

function toTxOps(ops: readonly ElleOp[]): TxOpEntry[] {
  return ops.map((op): TxOpEntry => {
    if (op.type === "r") {
      return ["r", op.key, op.value ?? []];
    }
    return ["append", op.key, op.value];
  });
}

interface ConsistentNodeAuditData {
  readonly snapshot: NodeSnapshot;
  readonly pkBtreeRows: readonly BtreeRow[];
  readonly idxBtreeRows: readonly BtreeRow[];
}

/**
 * Reads all three tables AND compares PK/seq scan vs secondary-index scan of `btree_items`
 * strictly inside a single `REPEATABLE READ READ ONLY` transaction snapshot (Rule 3).
 */
async function readConsistentNodeSnapshot(
  host: string,
  timeoutMs = 2500
): Promise<ConsistentNodeAuditData | null> {
  const res = await withPgClient(
    host,
    async (client) => {
      await client.query("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY");
      try {
        const elleRows = await queryRows<{ k: string; vals: unknown }>(
          client,
          "SELECT k, vals FROM elle_lists ORDER BY k"
        );
        const elleLists: Record<string, number[]> = {};
        for (const row of elleRows) {
          elleLists[row.k] = parseIntArray(row.vals);
        }

        const spRows = await queryRows<{
          id: number;
          tag: string;
          val: number;
          phase: string;
        }>(client, "SELECT id, tag, val, phase FROM savepoint_ledger ORDER BY id");
        const savepointRows: SavepointRow[] = spRows.map((r) => ({
          id: Number(r.id),
          tag: String(r.tag),
          val: Number(r.val),
          phase: String(r.phase),
        }));

        // Scan 1: Primary / sequential scan of btree_items inside the same snapshot.
        await client.query("SET LOCAL enable_seqscan = on");
        await client.query("SET LOCAL enable_indexscan = off");
        await client.query("SET LOCAL enable_bitmapscan = off");
        const pkRowsRaw = await queryRows<{
          id: number;
          bucket: number;
          version: number;
          payload: string;
        }>(client, "SELECT id, bucket, version, payload FROM btree_items ORDER BY id");
        const pkBtreeRows: BtreeRow[] = pkRowsRaw.map((r) => ({
          id: Number(r.id),
          bucket: Number(r.bucket),
          version: Number(r.version),
          payload: String(r.payload),
        }));

        // Scan 2: Secondary-index scan of btree_items inside the SAME REPEATABLE READ snapshot.
        await client.query("SET LOCAL enable_seqscan = off");
        await client.query("SET LOCAL enable_indexscan = on");
        await client.query("SET LOCAL enable_bitmapscan = on");
        const idxRowsRaw = await queryRows<{
          id: number;
          bucket: number;
          version: number;
          payload: string;
        }>(
          client,
          "SELECT id, bucket, version, payload FROM btree_items WHERE bucket >= 0 ORDER BY bucket, id"
        );
        const idxBtreeRows: BtreeRow[] = idxRowsRaw.map((r) => ({
          id: Number(r.id),
          bucket: Number(r.bucket),
          version: Number(r.version),
          payload: String(r.payload),
        }));

        await client.query("COMMIT");
        return {
          snapshot: {
            node: host,
            elleLists,
            savepointRows,
            btreeRows: pkBtreeRows,
          },
          pkBtreeRows,
          idxBtreeRows,
        };
      } catch (err) {
        await client.query("ROLLBACK").catch(() => {});
        throw err;
      }
    },
    timeoutMs
  );
  return res.ok ? res.value : null;
}

async function waitForClusterReady(): Promise<void> {
  console.log(`driver: waiting for primary ${PRIMARY_HOST} and initializing OrioleDB schema...`);
  let initialized = false;
  for (let attempt = 1; attempt <= 240; attempt++) {
    const res = await withPgClient(
      PRIMARY_HOST,
      async (client) => {
        await client.query("CREATE EXTENSION IF NOT EXISTS orioledb");
        const amRows = await queryRows<{ amname: string }>(
          client,
          "SELECT amname FROM pg_am WHERE amname = 'orioledb'"
        );
        if (amRows.length === 0) {
          throw new Error("orioledb table access method not registered");
        }
        await client.query(`
          CREATE TABLE IF NOT EXISTS elle_lists (
            k TEXT PRIMARY KEY,
            vals INTEGER[] NOT NULL DEFAULT '{}'
          ) USING orioledb
        `);
        await client.query(`
          CREATE TABLE IF NOT EXISTS savepoint_ledger (
            id INTEGER PRIMARY KEY,
            tag TEXT NOT NULL,
            val INTEGER NOT NULL,
            phase TEXT NOT NULL
          ) USING orioledb
        `);
        await client.query(`
          CREATE INDEX IF NOT EXISTS savepoint_ledger_tag_idx
          ON savepoint_ledger (tag)
        `);
        await client.query(`
          CREATE TABLE IF NOT EXISTS btree_items (
            id INTEGER PRIMARY KEY,
            bucket INTEGER NOT NULL,
            version INTEGER NOT NULL,
            payload TEXT NOT NULL
          ) USING orioledb
        `);
        await client.query(`
          CREATE INDEX IF NOT EXISTS btree_items_bucket_idx
          ON btree_items (bucket, id)
        `);

        for (const k of ELLE_KEYS) {
          await client.query(
            "INSERT INTO elle_lists (k, vals) VALUES ($1, '{}') ON CONFLICT (k) DO NOTHING",
            [k]
          );
        }
        await client.query("CHECKPOINT");
      },
      4000
    );
    if (res.ok) {
      initialized = true;
      console.log(`driver: primary ${PRIMARY_HOST} ready and schema initialized (attempt=${attempt})`);
      break;
    }
    await sleep(100);
  }
  if (!initialized) {
    throw new Error(`timed out initializing OrioleDB primary ${PRIMARY_HOST}`);
  }

  console.log(`driver: waiting for replica ${REPLICA_HOST} to replicate initial schema...`);
  for (let attempt = 1; attempt <= 240; attempt++) {
    const res = await withPgClient(
      REPLICA_HOST,
      async (client) => {
        const rows = await queryRows<{ cnt: number }>(
          client,
          "SELECT count(*)::int AS cnt FROM elle_lists"
        );
        const synced = await queryRows<{ synced: boolean }>(
          client,
          "SELECT orioledb_recovery_synchronized() AS synced"
        );
        return {
          cnt: Number(rows[0]?.cnt ?? 0),
          synced: Boolean(synced[0]?.synced),
        };
      },
      2500
    );
    if (res.ok && res.value.cnt === ELLE_KEYS.length && res.value.synced) {
      console.log(`driver: replica ${REPLICA_HOST} synced and ready (attempt=${attempt})`);
      return;
    }
    await sleep(100);
  }
  throw new Error(`timed out waiting for OrioleDB replica ${REPLICA_HOST}`);
}

interface EllePlanStep {
  readonly kind: "r" | "append";
  readonly key: string;
}

interface ElleTxnPlan {
  readonly steps: readonly EllePlanStep[];
  readonly explicitRollback: boolean;
}

interface WorkloadState {
  readonly elle: sdk.ElleListAppendHistory;
  readonly savepoints: SavepointOracle;
  readonly btree: BtreeOracle;
  nextSavepointRowId: number;
  nextSavepointVal: number;
  nextBtreeVersion: number;
  elleCommittedCount: number;
  checkpointsCompleted: number;
  faultEverObserved: boolean;
  lastReplicaLagSeen: boolean;
  lastHealStep: number;
  stepsExecuted: number;
}

function createInitialState(): WorkloadState {
  return {
    elle: sdk.createElleListAppendHistory(),
    savepoints: new SavepointOracle(),
    btree: new BtreeOracle(),
    nextSavepointRowId: 1,
    nextSavepointVal: 100,
    nextBtreeVersion: 1,
    elleCommittedCount: 0,
    checkpointsCompleted: 0,
    faultEverObserved: false,
    lastReplicaLagSeen: false,
    lastHealStep: 0,
    stepsExecuted: 0,
  };
}

async function noteCommitSuccess(state: WorkloadState): Promise<void> {
  if (!state.faultEverObserved) {
    const fs = await sdk.faultState();
    if (
      fs.available &&
      (fs.everInjected(PRIMARY_HOST) ||
        fs.everInjected(REPLICA_HOST) ||
        fs.globalEverInjected.length > 0)
    ) {
      state.faultEverObserved = true;
    }
  }
  if (state.faultEverObserved) {
    sdk.reachable("post_fault_commit");
  }
}

function drawEllePlan(ctx: WorkloadRuleContext, allowExplicitRollback: boolean): ElleTxnPlan {
  const stepCount = ctx.drawInt(2, 4);
  const steps: EllePlanStep[] = [];
  let hasAppend = false;
  for (let i = 0; i < stepCount; i++) {
    const key = ctx.drawChoice(ELLE_KEYS);
    const kind: "r" | "append" = ctx.drawBool(0.55) ? "append" : "r";
    if (kind === "append") hasAppend = true;
    steps.push({ kind, key });
  }
  if (!hasAppend) {
    steps.push({ kind: "append", key: ctx.drawChoice(ELLE_KEYS) });
  }
  const explicitRollback = allowExplicitRollback && ctx.drawBool(0.15);
  return { steps, explicitRollback };
}

async function executeEllePlan(
  state: WorkloadState,
  plan: ElleTxnPlan,
  clientTag: string
): Promise<"ok" | "aborted" | "indeterminate" | "unreachable"> {
  const txId = state.elle.nextTxnId();
  const ops: ElleOp[] = [];
  let commitSent = false;
  let began = false;

  const res = await withPgClient(
    PRIMARY_HOST,
    async (client) => {
      await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
      began = true;

      for (const step of plan.steps) {
        if (step.kind === "r") {
          const rows = await queryRows<{ vals: unknown }>(
            client,
            "SELECT vals FROM elle_lists WHERE k = $1",
            [step.key]
          );
          const vals = rows.length > 0 ? parseIntArray(rows[0]?.vals) : [];
          ops.push({ type: "r", key: step.key, value: vals });
        } else {
          const val = state.elle.nextValue(step.key);
          ops.push({ type: "append", key: step.key, value: val });
          await client.query(
            "UPDATE elle_lists SET vals = array_append(vals, $1) WHERE k = $2",
            [val, step.key]
          );
        }
      }

      if (plan.explicitRollback) {
        await client.query("ROLLBACK");
        return "aborted" as const;
      }

      commitSent = true;
      await client.query("COMMIT");
      return "ok" as const;
    },
    2500
  );

  if (res.ok) {
    if (res.value === "ok") {
      state.elle.recordOk(ops, { id: txId, client: clientTag, node: PRIMARY_HOST });
      sdk.txRecord(`t${txId}`, "ok", toTxOps(ops));
      state.elleCommittedCount += 1;
      sdk.reachable("elle_tx_committed");
      sdk.maximize("elle_committed_txns", state.elleCommittedCount);
      sdk.explore("elle_outcome", "committed");
      await noteCommitSuccess(state);
      return "ok";
    }
    state.elle.recordAborted(ops, { id: txId, client: clientTag, node: PRIMARY_HOST });
    sdk.txRecord(`t${txId}`, "fail", toTxOps(ops));
    sdk.explore("elle_outcome", "explicit_rollback");
    return "aborted";
  }

  if (!began) {
    return "unreachable";
  }

  if (res.serializationFailure) {
    sdk.sometimes("elle_serialization_conflict", true);
    sdk.explore("elle_outcome", "serialization_retry");
  }

  if (commitSent) {
    // Rule 1: COMMIT was sent and response was lost/reset/timed out -> indeterminate.
    state.elle.recordIndeterminate(ops, { id: txId, client: clientTag, node: PRIMARY_HOST });
    sdk.txRecord(`t${txId}`, "info", toTxOps(ops));
    sdk.explore("elle_outcome", "indeterminate");
    return "indeterminate";
  }

  // Error strictly before COMMIT was sent: Postgres rolls back uncommitted transactions.
  state.elle.recordAborted(ops, { id: txId, client: clientTag, node: PRIMARY_HOST });
  sdk.txRecord(`t${txId}`, "fail", toTxOps(ops));
  sdk.explore("elle_outcome", res.transient ? "aborted_transient" : "aborted_error");
  return "aborted";
}

function emitAuditViolations(
  audit: { readonly status: string; readonly violations: readonly { readonly id: string; readonly signature: string; readonly detail: Record<string, unknown> }[] },
  passId: string
): boolean {
  if (audit.status === "postponed") {
    return true;
  }
  if (audit.violations.length === 0) {
    sdk.always(passId, true);
    return true;
  }
  for (const v of audit.violations) {
    sdk.always(v.id, false, v.detail, { signature: v.signature });
  }
  return false;
}

async function auditPrimarySnapshot(state: WorkloadState): Promise<boolean> {
  const data = await readConsistentNodeSnapshot(PRIMARY_HOST, 2500);
  if (data === null) {
    // Rule 2: unreachable primary during active faults -> postpone, never false-fail.
    return true;
  }

  const spVerdict = state.savepoints.auditPrimary(data.snapshot.savepointRows);
  const spOk = emitAuditViolations(spVerdict, "savepoint_primary_invariants");

  const btVerdict = state.btree.auditPrimary(data.pkBtreeRows, data.idxBtreeRows);
  const btOk = emitAuditViolations(btVerdict, "btree_primary_invariants");

  let elleOk = true;
  if (state.elle.size > 0) {
    const report = state.elle.assertWithSdk(sdk, data.snapshot.elleLists, {
      isolation: "snapshot_isolation",
    });
    elleOk = report.ok;
  }

  return spOk && btOk && elleOk;
}

async function auditReplicaSnapshot(state: WorkloadState): Promise<boolean> {
  const data = await readConsistentNodeSnapshot(REPLICA_HOST, 2500);
  if (data === null) {
    // Rule 2: unreachable replica -> postpone cleanly.
    return true;
  }

  sdk.reachable("replica_read_ok");
  const idxVerdict = compareIndexScans(REPLICA_HOST, data.pkBtreeRows, data.idxBtreeRows);
  const idxOk = emitAuditViolations(idxVerdict, "replica_btree_index_consistent");

  const spVerdict = state.savepoints.auditReplica(data.snapshot.savepointRows);
  const spOk = emitAuditViolations(spVerdict, "replica_savepoint_invariants");

  return idxOk && spOk;
}

async function runPostHealConvergenceAudit(state: WorkloadState): Promise<void> {
  await sdk.afterHealInvariant(
    "post_heal_orioledb_converged",
    async () => {
      // 1. Wait for both primary and replica to be reachable and replica WAL replay synchronized.
      const syncRes = await withPgClient(
        REPLICA_HOST,
        async (client) => {
          const rows = await queryRows<{ synced: boolean }>(
            client,
            "SELECT orioledb_recovery_synchronized() AS synced"
          );
          return Boolean(rows[0]?.synced);
        },
        2000
      );
      if (!syncRes.ok || !syncRes.value) {
        state.lastReplicaLagSeen = true;
        return false;
      }

      // 2. Check convergence of canonical 3-table snapshots across oriole1 and oriole2.
      const captured: {
        primary: ConsistentNodeAuditData | null;
        replica: ConsistentNodeAuditData | null;
      } = { primary: null, replica: null };

      const conv = await sdk.checkConvergence<NodeSnapshot>(
        [
          {
            replica: PRIMARY_HOST,
            probe: async () => {
              captured.primary = await readConsistentNodeSnapshot(PRIMARY_HOST, 2500);
              return captured.primary?.snapshot ?? null;
            },
          },
          {
            replica: REPLICA_HOST,
            probe: async () => {
              captured.replica = await readConsistentNodeSnapshot(REPLICA_HOST, 2500);
              return captured.replica?.snapshot ?? null;
            },
          },
        ],
        {
          minAvailable: 2,
          timeoutMs: 0,
          canonicalize: canonicalSnapshotDigest,
        }
      );

      const primaryData = captured.primary;
      const replicaData = captured.replica;

      if (conv.inconclusive || !conv.converged || primaryData === null || replicaData === null) {
        const pureConv = evaluateClusterConvergence(
          primaryData?.snapshot ?? null,
          replicaData?.snapshot ?? null
        );
        if (pureConv.status === "violation") {
          state.lastReplicaLagSeen = true;
        }
        return false;
      }

      // 3. Verify all primary and replica invariants on the converged healed state.
      const spPrimary = state.savepoints.auditPrimary(primaryData.snapshot.savepointRows);
      const spPrimaryOk = emitAuditViolations(spPrimary, "savepoint_primary_invariants");

      const spReplica = state.savepoints.auditReplica(replicaData.snapshot.savepointRows);
      const spReplicaOk = emitAuditViolations(spReplica, "replica_savepoint_invariants");

      const btPrimary = state.btree.auditPrimary(primaryData.pkBtreeRows, primaryData.idxBtreeRows);
      const btPrimaryOk = emitAuditViolations(btPrimary, "btree_primary_invariants");

      const btReplica = compareIndexScans(
        REPLICA_HOST,
        replicaData.pkBtreeRows,
        replicaData.idxBtreeRows
      );
      const btReplicaOk = emitAuditViolations(btReplica, "replica_btree_index_consistent");

      let elleOk = true;
      if (state.elle.size > 0) {
        const report = state.elle.assertWithSdk(sdk, primaryData.snapshot.elleLists, {
          isolation: "snapshot_isolation",
        });
        elleOk = report.ok;
      }

      // 4. Native OrioleDB B-tree structural integrity check on primary.
      // Prefer `verify_orioledb` (wait_for_checkpoint=true, retries across checkpointer overlap),
      // falling back to `orioledb_tbl_check` if running an older OrioleDB extension version.
      const tblCheck = await withPgClient(
        PRIMARY_HOST,
        async (client) => {
          const procRows = await queryRows<{ has_verify: boolean }>(
            client,
            "SELECT to_regprocedure('verify_orioledb(regclass,boolean)') IS NOT NULL AS has_verify"
          );
          const hasVerify = Boolean(procRows[0]?.has_verify);
          if (hasVerify) {
            const failures: Array<{ table: string; index_name: string; msg: string }> = [];
            for (const tbl of ["elle_lists", "savepoint_ledger", "btree_items"]) {
              const bad = await queryRows<{ index_name: string; msg: string }>(
                client,
                `SELECT index_name, msg FROM verify_orioledb('${tbl}'::regclass, false)`
              );
              for (const row of bad) {
                failures.push({
                  table: tbl,
                  index_name: String(row.index_name),
                  msg: String(row.msg),
                });
              }
            }
            return { ok: failures.length === 0, detail: { mode: "verify_orioledb", failures } };
          }
          const rows = await queryRows<{ c1: boolean; c2: boolean; c3: boolean }>(
            client,
            `SELECT
              orioledb_tbl_check('elle_lists'::regclass, false) AS c1,
              orioledb_tbl_check('savepoint_ledger'::regclass, false) AS c2,
              orioledb_tbl_check('btree_items'::regclass, false) AS c3`
          );
          const row = rows[0];
          const resObj = {
            elle_lists: Boolean(row?.c1),
            savepoint_ledger: Boolean(row?.c2),
            btree_items: Boolean(row?.c3),
          };
          return {
            ok: resObj.elle_lists && resObj.savepoint_ledger && resObj.btree_items,
            detail: { mode: "orioledb_tbl_check", ...resObj },
          };
        },
        4000
      );

      let tblCheckOk = true;
      if (!tblCheck.ok) {
        // Transient disconnect during check; let afterHealInvariant retry within timeoutMs.
        return false;
      } else {
        tblCheckOk = tblCheck.value.ok;
        sdk.always("orioledb_tbl_check_ok", tblCheckOk, tblCheckOk ? undefined : tblCheck.value.detail, {
          signature: "orioledb_btree_corruption",
        });
        if (tblCheckOk) {
          sdk.reachable("orioledb_tbl_check_ok");
        }
      }

      if (state.lastReplicaLagSeen) {
        sdk.sometimes("replica_lag_caught_up", true);
        state.lastReplicaLagSeen = false;
      }
      sdk.reachable("post_heal_converged");
      return spPrimaryOk && spReplicaOk && btPrimaryOk && btReplicaOk && elleOk && tblCheckOk;
    },
    {
      heal: true,
      settleMs: 350,
      timeoutMs: 15000,
      pollIntervalMs: 250,
      signature: "orioledb_post_heal_divergence",
    }
  );
}

// --- Bootstrapping & Pre-snapshot Warmup ---
await waitForClusterReady();
const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
sdk.reachable("setup_complete");
await sdk.flush();
console.log(`driver: setup_complete sent, entering ${prepared.engine} workload`);

await sdk.runWorkload<WorkloadState>({
  prepared,
  initialState: createInitialState,
  rules: {
    elle_single_tx: {
      weight: 5,
      apply: async (ctx, state) => {
        state.stepsExecuted += 1;
        const plan = drawEllePlan(ctx, true);
        await executeEllePlan(state, plan, "single");
      },
    },

    elle_concurrent_tx: {
      weight: 5,
      apply: async (ctx, state) => {
        state.stepsExecuted += 1;
        // Pre-draw both plans deterministically before launching concurrent connections.
        const planA = drawEllePlan(ctx, true);
        const planB = drawEllePlan(ctx, false);
        const [outA, outB] = await Promise.all([
          executeEllePlan(state, planA, "conc_a"),
          executeEllePlan(state, planB, "conc_b"),
        ]);
        if (outA === "ok" || outB === "ok") {
          sdk.reachable("elle_concurrent_tx_committed");
        }
      },
    },

    savepoint_partial_rollback: {
      weight: 4,
      apply: async (ctx, state) => {
        state.stepsExecuted += 1;
        const isolation = ctx.drawChoice(["READ COMMITTED", "REPEATABLE READ"] as const);
        const nested = ctx.drawBool(0.5);
        const outerId = state.nextSavepointRowId++;
        const innerId1 = state.nextSavepointRowId++;
        const innerId2 = nested ? state.nextSavepointRowId++ : null;
        const outerVal = state.nextSavepointVal++;
        const badVal = state.nextSavepointVal++;
        const tag = `sp-${ctx.drawInt(0, 7)}`;

        const outerRow: SavepointRow = { id: outerId, tag, val: outerVal, phase: "outer" };
        const abortedInnerIds = innerId2 !== null ? [innerId1, innerId2] : [innerId1];

        let savepointRolledBack = false;
        let commitSent = false;

        const res = await withPgClient(
          PRIMARY_HOST,
          async (client) => {
            await client.query(`BEGIN ISOLATION LEVEL ${isolation}`);
            await client.query(
              "INSERT INTO savepoint_ledger (id, tag, val, phase) VALUES ($1, $2, $3, 'outer')",
              [outerId, tag, outerVal]
            );
            await client.query("SAVEPOINT sp1");
            await client.query(
              "INSERT INTO savepoint_ledger (id, tag, val, phase) VALUES ($1, $2, $3, 'inner_aborted')",
              [innerId1, tag, badVal]
            );
            await client.query(
              "UPDATE savepoint_ledger SET val = $1, phase = 'mutated_aborted' WHERE id = $2",
              [badVal, outerId]
            );
            if (innerId2 !== null) {
              await client.query("SAVEPOINT sp2");
              await client.query(
                "INSERT INTO savepoint_ledger (id, tag, val, phase) VALUES ($1, $2, $3, 'inner_aborted')",
                [innerId2, tag, badVal + 1]
              );
              await client.query("ROLLBACK TO SAVEPOINT sp2");
            }
            await client.query("ROLLBACK TO SAVEPOINT sp1");
            savepointRolledBack = true;

            commitSent = true;
            await client.query("COMMIT");
          },
          2500
        );

        if (res.ok) {
          state.savepoints.recordPartialSavepointCommit(outerRow, abortedInnerIds, badVal);
          sdk.reachable("savepoint_rollback_committed");
          sdk.explore("savepoint_iso", isolation === "REPEATABLE READ" ? "rr" : "rc");
          sdk.maximize("savepoint_committed_rows", state.savepoints.confirmedCount);
          await noteCommitSuccess(state);
        } else if (commitSent && savepointRolledBack) {
          state.savepoints.recordPartialSavepointIndeterminate(outerRow, abortedInnerIds, badVal);
          sdk.explore("savepoint_outcome", "indeterminate");
        } else {
          // Failed before COMMIT was sent: whole transaction rolled back.
          state.savepoints.recordAbortedTransaction([outerId, ...abortedInnerIds]);
          sdk.explore("savepoint_outcome", "aborted");
        }
      },
    },

    savepoint_full_rollback: {
      weight: 3,
      apply: async (ctx, state) => {
        state.stepsExecuted += 1;
        const isolation = ctx.drawChoice(["READ COMMITTED", "REPEATABLE READ"] as const);
        const id1 = state.nextSavepointRowId++;
        const id2 = state.nextSavepointRowId++;
        const val1 = state.nextSavepointVal++;
        const val2 = state.nextSavepointVal++;
        const tag = `rb-${ctx.drawInt(0, 7)}`;

        const res = await withPgClient(
          PRIMARY_HOST,
          async (client) => {
            await client.query(`BEGIN ISOLATION LEVEL ${isolation}`);
            await client.query(
              "INSERT INTO savepoint_ledger (id, tag, val, phase) VALUES ($1, $2, $3, 'full_rb')",
              [id1, tag, val1]
            );
            await client.query("SAVEPOINT sp_rel");
            await client.query(
              "INSERT INTO savepoint_ledger (id, tag, val, phase) VALUES ($1, $2, $3, 'full_rb')",
              [id2, tag, val2]
            );
            await client.query("RELEASE SAVEPOINT sp_rel");
            await client.query(
              "UPDATE savepoint_ledger SET val = $1 WHERE id = $2",
              [val2 + 1, id1]
            );
            await client.query("ROLLBACK");
          },
          2500
        );

        // COMMIT was never sent, so both rows are definitively rolled back even on connection drop.
        state.savepoints.recordAbortedTransaction([id1, id2]);
        if (res.ok) {
          sdk.reachable("full_rollback_completed");
        }
      },
    },

    savepoint_update_existing: {
      weight: 3,
      when: (state) => state.savepoints.listConfirmedIds().length > 0,
      apply: async (ctx, state) => {
        state.stepsExecuted += 1;
        const confirmedIds = state.savepoints.listConfirmedIds();
        ctx.assume(confirmedIds.length > 0);
        const targetId = ctx.drawChoice(confirmedIds);
        const existing = state.savepoints.getConfirmed(targetId);
        ctx.assume(existing !== undefined);

        const isolation = ctx.drawChoice(["READ COMMITTED", "REPEATABLE READ"] as const);
        const doCommit = ctx.drawBool(0.7);
        const newVal = state.nextSavepointVal++;
        const badVal = state.nextSavepointVal++;
        const nextRow: SavepointRow = {
          id: existing!.id,
          tag: existing!.tag,
          val: newVal,
          phase: "updated",
        };

        let spRolledBack = false;
        let commitSent = false;

        const res = await withPgClient(
          PRIMARY_HOST,
          async (client) => {
            await client.query(`BEGIN ISOLATION LEVEL ${isolation}`);
            await client.query(
              "UPDATE savepoint_ledger SET val = $1, phase = 'updated' WHERE id = $2",
              [newVal, targetId]
            );
            await client.query("SAVEPOINT sp_upd");
            await client.query(
              "UPDATE savepoint_ledger SET val = $1, phase = 'sp_aborted' WHERE id = $2",
              [badVal, targetId]
            );
            await client.query("ROLLBACK TO SAVEPOINT sp_upd");
            spRolledBack = true;

            if (doCommit) {
              commitSent = true;
              await client.query("COMMIT");
            } else {
              await client.query("ROLLBACK");
            }
          },
          2500
        );

        if (res.ok) {
          if (doCommit) {
            state.savepoints.recordUpdateCommitted(nextRow, badVal);
            await noteCommitSuccess(state);
          } else {
            state.savepoints.recordUpdateAborted(targetId, [newVal, badVal]);
          }
        } else if (commitSent && spRolledBack) {
          state.savepoints.recordUpdateIndeterminate(nextRow, badVal);
        } else {
          state.savepoints.recordUpdateAborted(targetId, [newVal, badVal]);
        }
      },
    },

    btree_churn: {
      weight: 4,
      apply: async (ctx, state) => {
        state.stepsExecuted += 1;
        const isolation = ctx.drawChoice(["READ COMMITTED", "REPEATABLE READ"] as const);
        const opCount = ctx.drawInt(2, 6);
        const planned = new Map<number, BtreeKeyChange>();

        for (let i = 0; i < opCount; i++) {
          const id = ctx.drawInt(1, MAX_BTREE_KEY);
          const action = ctx.drawChoice(["upsert", "upsert", "delete"] as const);
          if (action === "delete") {
            planned.set(id, { id, next: null });
          } else {
            const bucket = ctx.drawInt(0, 15);
            const version = state.nextBtreeVersion++;
            // Vary payload length across leaf-split and TOAST-adjacent sizes.
            const padLen = ctx.drawChoice([16, 64, 256, 512]);
            const payload = `v${version}-b${bucket}-${"x".repeat(padLen)}`;
            planned.set(id, { id, next: { id, bucket, version, payload } });
          }
        }

        const changes = [...planned.values()];
        let commitSent = false;

        const res = await withPgClient(
          PRIMARY_HOST,
          async (client) => {
            await client.query(`BEGIN ISOLATION LEVEL ${isolation}`);
            for (const ch of changes) {
              if (ch.next === null) {
                await client.query("DELETE FROM btree_items WHERE id = $1", [ch.id]);
              } else {
                await client.query(
                  `INSERT INTO btree_items (id, bucket, version, payload)
                   VALUES ($1, $2, $3, $4)
                   ON CONFLICT (id) DO UPDATE
                   SET bucket = EXCLUDED.bucket,
                       version = EXCLUDED.version,
                       payload = EXCLUDED.payload`,
                  [ch.next.id, ch.next.bucket, ch.next.version, ch.next.payload]
                );
              }
            }
            commitSent = true;
            await client.query("COMMIT");
          },
          2500
        );

        if (res.ok) {
          state.btree.recordBatchCommitted(changes);
          sdk.maximize("btree_live_rows", state.btree.confirmedLiveCount);
          await noteCommitSuccess(state);
        } else if (commitSent) {
          state.btree.recordBatchIndeterminate(changes);
          sdk.explore("btree_outcome", "indeterminate");
        } else {
          sdk.explore("btree_outcome", "aborted");
        }
      },
    },

    checkpoint: {
      weight: 2,
      apply: async (ctx, state) => {
        state.stepsExecuted += 1;
        const alsoReplica = ctx.drawBool(0.35);
        const primaryRes = await withPgClient(
          PRIMARY_HOST,
          async (client) => {
            await client.query("CHECKPOINT");
          },
          4000
        );
        if (primaryRes.ok) {
          state.checkpointsCompleted += 1;
          sdk.reachable("checkpoint_completed");
          sdk.maximize("checkpoints_completed", state.checkpointsCompleted);
          if (state.btree.confirmedLiveCount > 0) {
            sdk.sometimes("checkpoint_after_btree_churn", true);
          }
        }
        if (alsoReplica) {
          // Best-effort restartpoint on standby; transient errors are expected during faults.
          await withPgClient(
            REPLICA_HOST,
            async (client) => {
              await client.query("CHECKPOINT");
            },
            3000
          );
        }
      },
    },

    replica_audit: {
      weight: 3,
      apply: async (_ctx, state) => {
        state.stepsExecuted += 1;
        await auditReplicaSnapshot(state);
      },
    },

    post_heal_convergence: {
      weight: 2,
      when: (state) => state.stepsExecuted - state.lastHealStep >= 8,
      apply: async (_ctx, state) => {
        state.lastHealStep = state.stepsExecuted;
        await runPostHealConvergenceAudit(state);
      },
    },
  },
  invariants: {
    primary_snapshot_audit: {
      check: async (_ctx, state) => {
        await auditPrimarySnapshot(state);
      },
    },
  },
});
