/**
 * Pure state-tracking and invariant-checking oracle for OrioleDB Savescum simulations.
 *
 * Zero network, database, filesystem, or SDK dependencies (docs/driver-oracles.md Rule 4).
 * Follows Rules 1, 2, and 3:
 * - Ambiguous COMMIT outcomes stay in an indeterminate set accepting either old or new state
 *   while strictly forbidding rolled-back savepoint mutations.
 * - Missing/unreachable peer telemetry postpones verdicts (`status: "postponed"`) rather than
 *   emitting false failures, evaluating each peer independently.
 * - Multi-scan index comparisons consume snapshots captured inside a single REPEATABLE READ txn.
 */

export interface SavepointRow {
  readonly id: number;
  readonly tag: string;
  readonly val: number;
  readonly phase: string;
}

export interface BtreeRow {
  readonly id: number;
  readonly bucket: number;
  readonly version: number;
  readonly payload: string;
}

export interface OracleViolation {
  readonly id: string;
  readonly signature: string;
  readonly detail: Record<string, unknown>;
}

export type AuditStatus = "ok" | "postponed" | "violation";

export interface AuditVerdict {
  readonly status: AuditStatus;
  readonly violations: readonly OracleViolation[];
  readonly resolvedCount: number;
}

export interface NodeSnapshot {
  readonly node: string;
  readonly elleLists: Readonly<Record<string, readonly number[]>>;
  readonly savepointRows: readonly SavepointRow[];
  readonly btreeRows: readonly BtreeRow[];
}

export interface ConvergenceVerdict {
  readonly status: AuditStatus;
  readonly converged: boolean;
  readonly primaryDigest: string | null;
  readonly replicaDigest: string | null;
  readonly diffSummary: Record<string, unknown> | null;
}

export const FORBIDDEN_SAVEPOINT_PHASES: ReadonlySet<string> = new Set([
  "inner_aborted",
  "mutated_aborted",
  "sp_aborted",
  "full_rb",
]);

function savepointRowEqual(a: SavepointRow | null, b: SavepointRow | null): boolean {
  if (a === null || b === null) {
    return a === b;
  }
  return a.id === b.id && a.tag === b.tag && a.val === b.val && a.phase === b.phase;
}

function btreeRowEqual(a: BtreeRow | null, b: BtreeRow | null): boolean {
  if (a === null || b === null) {
    return a === b;
  }
  return (
    a.id === b.id &&
    a.bucket === b.bucket &&
    a.version === b.version &&
    a.payload === b.payload
  );
}

function dedupeCandidates<T>(
  items: readonly (T | null)[],
  eq: (a: T | null, b: T | null) => boolean
): Array<T | null> {
  const out: Array<T | null> = [];
  for (const item of items) {
    if (!out.some((existing) => eq(existing, item))) {
      out.push(item);
    }
  }
  return out;
}

/**
 * Tracks confirmed committed rows, indeterminate COMMIT rows, and definitively rolled-back
 * row IDs / savepoint-aborted values for `savepoint_ledger`.
 */
export class SavepointOracle {
  private readonly confirmed = new Map<number, SavepointRow>();
  private readonly indeterminate = new Map<number, Array<SavepointRow | null>>();
  private readonly rolledBackIds = new Set<number>();
  private readonly forbiddenValsById = new Map<number, Set<number>>();

  get confirmedCount(): number {
    return this.confirmed.size;
  }

  get indeterminateCount(): number {
    return this.indeterminate.size;
  }

  get rolledBackCount(): number {
    return this.rolledBackIds.size;
  }

  listConfirmedIds(): number[] {
    return [...this.confirmed.keys()].sort((a, b) => a - b);
  }

  getConfirmed(id: number): SavepointRow | undefined {
    return this.confirmed.get(id);
  }

  private addForbiddenVal(id: number, val: number | undefined): void {
    if (val === undefined) return;
    let set = this.forbiddenValsById.get(id);
    if (!set) {
      set = new Set<number>();
      this.forbiddenValsById.set(id, set);
    }
    set.add(val);
  }

  /**
   * Records a `BEGIN; INSERT outer; SAVEPOINT; INSERT inner...; UPDATE outer (badVal);
   * ROLLBACK TO SAVEPOINT; COMMIT;` that returned OK.
   */
  recordPartialSavepointCommit(
    outer: SavepointRow,
    abortedInnerIds: readonly number[],
    abortedMutationVal?: number
  ): void {
    this.indeterminate.delete(outer.id);
    this.rolledBackIds.delete(outer.id);
    this.confirmed.set(outer.id, { ...outer });
    this.addForbiddenVal(outer.id, abortedMutationVal);
    for (const innerId of abortedInnerIds) {
      this.rolledBackIds.add(innerId);
    }
  }

  /**
   * Records a partial-savepoint transaction where `ROLLBACK TO SAVEPOINT` succeeded,
   * then `COMMIT` failed ambiguously (timeout / reset / crash).
   *
   * Per Rule 1: `outer` may be absent or committed with `{outer}`, NEVER `abortedMutationVal`.
   * Because `ROLLBACK TO SAVEPOINT` already succeeded before `COMMIT` was sent, every
   * `abortedInnerId` is definitively rolled back and must never appear.
   */
  recordPartialSavepointIndeterminate(
    outer: SavepointRow,
    abortedInnerIds: readonly number[],
    abortedMutationVal?: number
  ): void {
    this.confirmed.delete(outer.id);
    this.indeterminate.set(outer.id, [null, { ...outer }]);
    this.addForbiddenVal(outer.id, abortedMutationVal);
    for (const innerId of abortedInnerIds) {
      this.rolledBackIds.add(innerId);
    }
  }

  /**
   * Records an explicit `ROLLBACK` or an error strictly before `COMMIT` was sent.
   * PostgreSQL guarantees uncommitted transactions roll back completely.
   */
  recordAbortedTransaction(abortedInsertIds: readonly number[]): void {
    for (const id of abortedInsertIds) {
      if (!this.confirmed.has(id) && !this.indeterminate.has(id)) {
        this.rolledBackIds.add(id);
      }
    }
  }

  /**
   * Records an update to an existing confirmed row where a nested savepoint mutation
   * was rolled back and the outer transaction committed cleanly.
   */
  recordUpdateCommitted(nextRow: SavepointRow, abortedSavepointVal?: number): void {
    this.indeterminate.delete(nextRow.id);
    this.confirmed.set(nextRow.id, { ...nextRow });
    this.addForbiddenVal(nextRow.id, abortedSavepointVal);
  }

  /**
   * Records an update to an existing row whose `COMMIT` outcome was ambiguous.
   * Accepts either the previous allowed state(s) or `nextRow`, while forbidding `abortedSavepointVal`.
   */
  recordUpdateIndeterminate(nextRow: SavepointRow, abortedSavepointVal?: number): void {
    const prevCandidates: Array<SavepointRow | null> = [];
    const existingIndet = this.indeterminate.get(nextRow.id);
    if (existingIndet) {
      prevCandidates.push(...existingIndet);
    } else {
      const existingConfirmed = this.confirmed.get(nextRow.id);
      if (existingConfirmed) {
        prevCandidates.push(existingConfirmed);
      } else {
        prevCandidates.push(null);
      }
    }
    this.confirmed.delete(nextRow.id);
    this.indeterminate.set(
      nextRow.id,
      dedupeCandidates([...prevCandidates, { ...nextRow }], savepointRowEqual)
    );
    this.addForbiddenVal(nextRow.id, abortedSavepointVal);
  }

  /**
   * Records an aborted update on an existing row (e.g. explicit ROLLBACK or pre-COMMIT error).
   * The aborted new values must never appear.
   */
  recordUpdateAborted(id: number, abortedVals: readonly number[]): void {
    for (const val of abortedVals) {
      this.addForbiddenVal(id, val);
    }
  }

  /**
   * Audits `savepoint_ledger` rows observed in a single consistent snapshot on the primary.
   * Returns `postponed` when `observed === null` (Rule 2).
   */
  auditPrimary(observed: readonly SavepointRow[] | null): AuditVerdict {
    if (observed === null) {
      return { status: "postponed", violations: [], resolvedCount: 0 };
    }

    const violations: OracleViolation[] = [];
    const observedById = new Map<number, SavepointRow>();
    let resolvedCount = 0;

    for (const row of observed) {
      if (observedById.has(row.id)) {
        violations.push({
          id: "savepoint_no_duplicate_pk",
          signature: "savepoint_duplicate_pk",
          detail: { id: row.id },
        });
      }
      observedById.set(row.id, row);

      if (this.rolledBackIds.has(row.id)) {
        violations.push({
          id: "savepoint_no_rollback_resurrection",
          signature: "savepoint_rollback_resurrection",
          detail: { id: row.id, phase: row.phase, val: row.val, tag: row.tag },
        });
      }

      if (FORBIDDEN_SAVEPOINT_PHASES.has(row.phase)) {
        violations.push({
          id: "savepoint_no_aborted_mutation_visible",
          signature: "savepoint_mutation_resurrection",
          detail: { id: row.id, phase: row.phase, val: row.val },
        });
      }

      const forbiddenVals = this.forbiddenValsById.get(row.id);
      if (forbiddenVals && forbiddenVals.has(row.val)) {
        violations.push({
          id: "savepoint_no_aborted_mutation_visible",
          signature: "savepoint_aborted_val_resurrection",
          detail: { id: row.id, val: row.val, phase: row.phase },
        });
      }
    }

    // Confirmed rows must all be present with exact committed values.
    for (const [id, expected] of this.confirmed.entries()) {
      const actual = observedById.get(id);
      if (!actual) {
        violations.push({
          id: "savepoint_committed_durable",
          signature: "savepoint_durability_loss",
          detail: { id, expected },
        });
      } else if (!savepointRowEqual(actual, expected)) {
        violations.push({
          id: "savepoint_committed_durable",
          signature: "savepoint_value_mismatch",
          detail: { id, expected, actual },
        });
      }
    }

    // Indeterminate rows must match one of their allowed candidates.
    // Promote to `confirmed` ONLY when the newest post-commit candidate is actually observed,
    // never prematurely marking an absent indeterminate insert as rolled-back in case the server
    // is still finishing COMMIT (Rule 1).
    for (const [id, candidates] of this.indeterminate.entries()) {
      const actual = observedById.get(id) ?? null;
      const matched = candidates.some((cand) => savepointRowEqual(cand, actual));
      if (!matched) {
        violations.push({
          id: "savepoint_indeterminate_valid_state",
          signature: "savepoint_impossible_state",
          detail: { id, actual, allowedCount: candidates.length },
        });
        continue;
      }
      const latestCandidate = candidates[candidates.length - 1] ?? null;
      if (actual !== null && latestCandidate !== null && savepointRowEqual(actual, latestCandidate)) {
        this.indeterminate.delete(id);
        this.confirmed.set(id, { ...actual });
        resolvedCount += 1;
      }
    }

    return {
      status: violations.length === 0 ? "ok" : "violation",
      violations,
      resolvedCount,
    };
  }

  /**
   * Audits `savepoint_ledger` on an asynchronous streaming replica (`oriole2`).
   * Because the replica may legitimately lag behind `oriole1` during active faults, this checks
   * safety properties that must hold at ANY WAL replay position: zero rolled-back resurrections
   * and zero savepoint-aborted mutations. Returns `postponed` when `observed === null`.
   */
  auditReplica(observed: readonly SavepointRow[] | null): AuditVerdict {
    if (observed === null) {
      return { status: "postponed", violations: [], resolvedCount: 0 };
    }

    const violations: OracleViolation[] = [];
    const seenIds = new Set<number>();

    for (const row of observed) {
      if (seenIds.has(row.id)) {
        violations.push({
          id: "replica_savepoint_no_duplicate_pk",
          signature: "replica_savepoint_duplicate_pk",
          detail: { id: row.id },
        });
      }
      seenIds.add(row.id);

      if (this.rolledBackIds.has(row.id)) {
        violations.push({
          id: "replica_savepoint_no_rollback_resurrection",
          signature: "replica_rollback_resurrection",
          detail: { id: row.id, phase: row.phase, val: row.val, tag: row.tag },
        });
      }

      if (FORBIDDEN_SAVEPOINT_PHASES.has(row.phase)) {
        violations.push({
          id: "replica_savepoint_no_aborted_mutation_visible",
          signature: "replica_savepoint_mutation_resurrection",
          detail: { id: row.id, phase: row.phase, val: row.val },
        });
      }

      const forbiddenVals = this.forbiddenValsById.get(row.id);
      if (forbiddenVals && forbiddenVals.has(row.val)) {
        violations.push({
          id: "replica_savepoint_no_aborted_mutation_visible",
          signature: "replica_savepoint_aborted_val_resurrection",
          detail: { id: row.id, val: row.val, phase: row.phase },
        });
      }
    }

    return {
      status: violations.length === 0 ? "ok" : "violation",
      violations,
      resolvedCount: 0,
    };
  }
}

/**
 * Compares a PK/sequential scan against a secondary-index scan captured inside ONE
 * `REPEATABLE READ` snapshot (Rule 3). Postpones when either scan is missing (Rule 2).
 */
export function compareIndexScans(
  node: string,
  pkRows: readonly BtreeRow[] | null,
  idxRows: readonly BtreeRow[] | null
): AuditVerdict {
  if (pkRows === null || idxRows === null) {
    return { status: "postponed", violations: [], resolvedCount: 0 };
  }

  const violations: OracleViolation[] = [];
  const pkMap = new Map<number, BtreeRow>();
  const idxMap = new Map<number, BtreeRow>();

  for (const row of pkRows) {
    if (pkMap.has(row.id)) {
      violations.push({
        id: "btree_pk_secondary_index_consistent",
        signature: "btree_pk_scan_duplicate",
        detail: { node, id: row.id },
      });
    }
    pkMap.set(row.id, row);
  }

  for (const row of idxRows) {
    if (idxMap.has(row.id)) {
      violations.push({
        id: "btree_pk_secondary_index_consistent",
        signature: "btree_secondary_index_duplicate",
        detail: { node, id: row.id },
      });
    }
    idxMap.set(row.id, row);
  }

  for (const [id, pkRow] of pkMap.entries()) {
    const idxRow = idxMap.get(id);
    if (!idxRow) {
      violations.push({
        id: "btree_pk_secondary_index_consistent",
        signature: "btree_missing_from_secondary_index",
        detail: { node, id, pkRow },
      });
    } else if (!btreeRowEqual(pkRow, idxRow)) {
      violations.push({
        id: "btree_pk_secondary_index_consistent",
        signature: "btree_pk_secondary_value_mismatch",
        detail: { node, id, pkRow, idxRow },
      });
    }
  }

  for (const [id, idxRow] of idxMap.entries()) {
    if (!pkMap.has(id)) {
      violations.push({
        id: "btree_pk_secondary_index_consistent",
        signature: "btree_orphan_in_secondary_index",
        detail: { node, id, idxRow },
      });
    }
  }

  return {
    status: violations.length === 0 ? "ok" : "violation",
    violations,
    resolvedCount: 0,
  };
}

export interface BtreeKeyChange {
  readonly id: number;
  /** `null` represents deletion of `id`; a `BtreeRow` represents upsert/insert/update. */
  readonly next: BtreeRow | null;
}

/**
 * Tracks confirmed committed state and indeterminate COMMIT transitions for `btree_items`.
 */
export class BtreeOracle {
  private readonly confirmed = new Map<number, BtreeRow | null>();
  private readonly indeterminate = new Map<number, Array<BtreeRow | null>>();

  get confirmedLiveCount(): number {
    let n = 0;
    for (const v of this.confirmed.values()) {
      if (v !== null) n += 1;
    }
    return n;
  }

  getCurrentKnownRow(id: number): BtreeRow | null {
    if (this.confirmed.has(id)) {
      return this.confirmed.get(id) ?? null;
    }
    const cands = this.indeterminate.get(id);
    if (cands && cands.length > 0) {
      return cands[cands.length - 1] ?? null;
    }
    return null;
  }

  recordBatchCommitted(changes: readonly BtreeKeyChange[]): void {
    for (const ch of changes) {
      this.indeterminate.delete(ch.id);
      this.confirmed.set(ch.id, ch.next ? { ...ch.next } : null);
    }
  }

  recordBatchIndeterminate(changes: readonly BtreeKeyChange[]): void {
    for (const ch of changes) {
      const prev: Array<BtreeRow | null> = [];
      const existingIndet = this.indeterminate.get(ch.id);
      if (existingIndet) {
        prev.push(...existingIndet);
      } else if (this.confirmed.has(ch.id)) {
        prev.push(this.confirmed.get(ch.id) ?? null);
      } else {
        prev.push(null);
      }
      this.confirmed.delete(ch.id);
      const nextVal = ch.next ? { ...ch.next } : null;
      this.indeterminate.set(ch.id, dedupeCandidates([...prev, nextVal], btreeRowEqual));
    }
  }

  /**
   * Audits `btree_items` durability and PK-vs-secondary-index consistency on the primary.
   * Returns `postponed` when either scan is unavailable (Rule 2).
   */
  auditPrimary(
    pkRows: readonly BtreeRow[] | null,
    idxRows: readonly BtreeRow[] | null
  ): AuditVerdict {
    if (pkRows === null || idxRows === null) {
      return { status: "postponed", violations: [], resolvedCount: 0 };
    }

    const indexVerdict = compareIndexScans("oriole1", pkRows, idxRows);
    const violations: OracleViolation[] = [...indexVerdict.violations];
    const observedById = new Map<number, BtreeRow>();
    for (const row of pkRows) {
      observedById.set(row.id, row);
    }

    let resolvedCount = 0;

    for (const [id, expected] of this.confirmed.entries()) {
      const actual = observedById.get(id) ?? null;
      if (expected !== null && actual === null) {
        violations.push({
          id: "btree_committed_durable",
          signature: "btree_durability_loss",
          detail: { id, expected },
        });
      } else if (expected === null && actual !== null) {
        violations.push({
          id: "btree_committed_durable",
          signature: "btree_delete_resurrection",
          detail: { id, actual },
        });
      } else if (!btreeRowEqual(expected, actual)) {
        violations.push({
          id: "btree_committed_durable",
          signature: "btree_value_corruption",
          detail: { id, expected, actual },
        });
      }
    }

    for (const [id, candidates] of this.indeterminate.entries()) {
      const actual = observedById.get(id) ?? null;
      const matched = candidates.some((cand) => btreeRowEqual(cand, actual));
      if (!matched) {
        violations.push({
          id: "btree_indeterminate_valid_state",
          signature: "btree_impossible_state",
          detail: { id, actual, allowedCount: candidates.length },
        });
        continue;
      }
      // Only promote to confirmed if the observed state uniquely equals the latest post-commit
      // state and differs from earlier states (meaning the ambiguous COMMIT definitely landed).
      const latest = candidates[candidates.length - 1] ?? null;
      const earlierMatch = candidates.slice(0, -1).some((cand) => btreeRowEqual(cand, actual));
      if (!earlierMatch && btreeRowEqual(actual, latest)) {
        this.indeterminate.delete(id);
        this.confirmed.set(id, actual ? { ...actual } : null);
        resolvedCount += 1;
      }
    }

    return {
      status: violations.length === 0 ? "ok" : "violation",
      violations,
      resolvedCount,
    };
  }
}

/**
 * Produces a canonical deterministic JSON digest for a full 3-table node snapshot.
 */
export function canonicalSnapshotDigest(snapshot: NodeSnapshot): string {
  const elleEntries = Object.keys(snapshot.elleLists)
    .sort()
    .map((k) => [k, [...(snapshot.elleLists[k] ?? [])]]);
  const spSorted = [...snapshot.savepointRows]
    .sort((a, b) => a.id - b.id)
    .map((r) => [r.id, r.tag, r.val, r.phase]);
  const btSorted = [...snapshot.btreeRows]
    .sort((a, b) => a.id - b.id)
    .map((r) => [r.id, r.bucket, r.version, r.payload]);
  return JSON.stringify({ elle: elleEntries, savepoints: spSorted, btree: btSorted });
}

/**
 * Evaluates post-heal primary vs replica convergence.
 * Postpones cleanly when either node snapshot is unavailable (Rule 2).
 */
export function evaluateClusterConvergence(
  primary: NodeSnapshot | null,
  replica: NodeSnapshot | null
): ConvergenceVerdict {
  if (primary === null || replica === null) {
    return {
      status: "postponed",
      converged: false,
      primaryDigest: primary ? canonicalSnapshotDigest(primary) : null,
      replicaDigest: replica ? canonicalSnapshotDigest(replica) : null,
      diffSummary: null,
    };
  }

  const primaryDigest = canonicalSnapshotDigest(primary);
  const replicaDigest = canonicalSnapshotDigest(replica);
  if (primaryDigest === replicaDigest) {
    return {
      status: "ok",
      converged: true,
      primaryDigest,
      replicaDigest,
      diffSummary: null,
    };
  }

  const elleDiffKeys: string[] = [];
  const allElleKeys = new Set([
    ...Object.keys(primary.elleLists),
    ...Object.keys(replica.elleLists),
  ]);
  for (const k of [...allElleKeys].sort()) {
    const p = primary.elleLists[k] ?? [];
    const r = replica.elleLists[k] ?? [];
    if (p.length !== r.length || p.some((v, idx) => v !== r[idx])) {
      elleDiffKeys.push(k);
    }
  }

  return {
    status: "violation",
    converged: false,
    primaryDigest,
    replicaDigest,
    diffSummary: {
      elleDiffKeys,
      primarySavepointCount: primary.savepointRows.length,
      replicaSavepointCount: replica.savepointRows.length,
      primaryBtreeCount: primary.btreeRows.length,
      replicaBtreeCount: replica.btreeRows.length,
    },
  };
}

/**
 * Evaluates independent primary and replica audits (Rule 2): a confirmed violation on a
 * reachable peer is surfaced immediately even if the other peer is unreachable (postponed).
 */
export function evaluateIndependentPeers(
  primaryAudit: AuditVerdict,
  replicaAudit: AuditVerdict
): {
  readonly status: AuditStatus;
  readonly primaryStatus: AuditStatus;
  readonly replicaStatus: AuditStatus;
  readonly violations: readonly OracleViolation[];
} {
  const violations: OracleViolation[] = [
    ...primaryAudit.violations,
    ...replicaAudit.violations,
  ];
  if (violations.length > 0) {
    return {
      status: "violation",
      primaryStatus: primaryAudit.status,
      replicaStatus: replicaAudit.status,
      violations,
    };
  }
  if (primaryAudit.status === "postponed" && replicaAudit.status === "postponed") {
    return {
      status: "postponed",
      primaryStatus: primaryAudit.status,
      replicaStatus: replicaAudit.status,
      violations: [],
    };
  }
  return {
    status: "ok",
    primaryStatus: primaryAudit.status,
    replicaStatus: replicaAudit.status,
    violations: [],
  };
}
