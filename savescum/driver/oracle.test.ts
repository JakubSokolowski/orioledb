import { describe, expect, test } from "bun:test";
import {
  BtreeOracle,
  SavepointOracle,
  canonicalSnapshotDigest,
  compareIndexScans,
  evaluateClusterConvergence,
  evaluateIndependentPeers,
  type BtreeRow,
  type NodeSnapshot,
  type SavepointRow,
} from "./oracle.ts";

describe("SavepointOracle", () => {
  test("accepts confirmed partial savepoint commit and rejects missing row (durability loss)", () => {
    const oracle = new SavepointOracle();
    const outer: SavepointRow = { id: 1, tag: "sp-1", val: 100, phase: "outer" };
    oracle.recordPartialSavepointCommit(outer, [2, 3], 999);

    const ok = oracle.auditPrimary([outer]);
    expect(ok.status).toBe("ok");
    expect(ok.violations).toHaveLength(0);

    const lost = oracle.auditPrimary([]);
    expect(lost.status).toBe("violation");
    expect(lost.violations[0]?.signature).toBe("savepoint_durability_loss");
  });

  test("detects rolled-back inner savepoint row resurrection on primary and replica", () => {
    const oracle = new SavepointOracle();
    const outer: SavepointRow = { id: 10, tag: "sp-10", val: 42, phase: "outer" };
    oracle.recordPartialSavepointCommit(outer, [11], 888);

    const ghostInner: SavepointRow = { id: 11, tag: "sp-10", val: 888, phase: "inner_aborted" };
    const primaryRes = oracle.auditPrimary([outer, ghostInner]);
    expect(primaryRes.status).toBe("violation");
    expect(primaryRes.violations.some((v) => v.signature === "savepoint_rollback_resurrection")).toBe(
      true
    );

    // Even when replica lags and has not yet replicated `outer`, ghost inner row is still a bug.
    const replicaRes = oracle.auditReplica([ghostInner]);
    expect(replicaRes.status).toBe("violation");
    expect(replicaRes.violations.some((v) => v.signature === "replica_rollback_resurrection")).toBe(
      true
    );
  });

  test("detects rolled-back outer mutation resurrection (savepoint UPDATE leak)", () => {
    const oracle = new SavepointOracle();
    const outer: SavepointRow = { id: 20, tag: "sp-20", val: 50, phase: "outer" };
    oracle.recordPartialSavepointCommit(outer, [21], 5000);

    const mutated: SavepointRow = { id: 20, tag: "sp-20", val: 5000, phase: "mutated_aborted" };
    const res = oracle.auditPrimary([mutated]);
    expect(res.status).toBe("violation");
    expect(
      res.violations.some(
        (v) =>
          v.signature === "savepoint_mutation_resurrection" ||
          v.signature === "savepoint_aborted_val_resurrection"
      )
    ).toBe(true);
  });

  test("handles ambiguous COMMIT in indeterminate set without false positive, then locks in durability once observed", () => {
    const oracle = new SavepointOracle();
    const outer: SavepointRow = { id: 30, tag: "sp-30", val: 77, phase: "outer" };
    oracle.recordPartialSavepointIndeterminate(outer, [31], 7777);

    // Absent on first audit: still indeterminate (could still be committing or rolled back).
    const absentRes = oracle.auditPrimary([]);
    expect(absentRes.status).toBe("ok");
    expect(oracle.indeterminateCount).toBe(1);
    expect(oracle.confirmedCount).toBe(0);

    // Rolled-back inner row from the same indeterminate tx MUST still fail immediately.
    const innerLeak = oracle.auditPrimary([
      { id: 31, tag: "sp-30", val: 7777, phase: "inner_aborted" },
    ]);
    expect(innerLeak.status).toBe("violation");
    expect(
      innerLeak.violations.some((v) => v.signature === "savepoint_rollback_resurrection")
    ).toBe(true);

    // Once `outer` IS observed, it resolves to confirmed durable.
    const seenRes = oracle.auditPrimary([outer]);
    expect(seenRes.status).toBe("ok");
    expect(seenRes.resolvedCount).toBe(1);
    expect(oracle.confirmedCount).toBe(1);
    expect(oracle.indeterminateCount).toBe(0);

    // Now if `outer` vanishes after a subsequent crash, it IS a genuine durability loss!
    const vanishedRes = oracle.auditPrimary([]);
    expect(vanishedRes.status).toBe("violation");
    expect(vanishedRes.violations[0]?.signature).toBe("savepoint_durability_loss");
  });

  test("handles indeterminate update on existing confirmed row while forbidding aborted savepoint val", () => {
    const oracle = new SavepointOracle();
    const v1: SavepointRow = { id: 40, tag: "sp-40", val: 1, phase: "outer" };
    const v2: SavepointRow = { id: 40, tag: "sp-40", val: 2, phase: "updated" };
    oracle.recordPartialSavepointCommit(v1, [41], 901);
    oracle.recordUpdateIndeterminate(v2, 902);

    // Old state v1 is still allowed while indeterminate.
    expect(oracle.auditPrimary([v1]).status).toBe("ok");
    expect(oracle.indeterminateCount).toBe(1);

    // Savepoint-aborted value 902 is NEVER allowed.
    const badRes = oracle.auditPrimary([{ id: 40, tag: "sp-40", val: 902, phase: "updated" }]);
    expect(badRes.status).toBe("violation");
    expect(
      badRes.violations.some((v) => v.signature === "savepoint_aborted_val_resurrection")
    ).toBe(true);

    // Observing v2 promotes it to confirmed; reverting back to v1 later is a durability violation.
    expect(oracle.auditPrimary([v2]).status).toBe("ok");
    expect(oracle.confirmedCount).toBe(1);
    const reverted = oracle.auditPrimary([v1]);
    expect(reverted.status).toBe("violation");
    expect(reverted.violations[0]?.signature).toBe("savepoint_value_mismatch");
  });

  test("detects full rollback resurrection", () => {
    const oracle = new SavepointOracle();
    oracle.recordAbortedTransaction([50, 51]);

    expect(oracle.auditPrimary([]).status).toBe("ok");
    const resurrected = oracle.auditPrimary([{ id: 51, tag: "rb", val: 1, phase: "full_rb" }]);
    expect(resurrected.status).toBe("violation");
    expect(
      resurrected.violations.some((v) => v.signature === "savepoint_rollback_resurrection")
    ).toBe(true);
  });

  test("postpones cleanly when primary or replica telemetry is null (Rule 2)", () => {
    const oracle = new SavepointOracle();
    oracle.recordPartialSavepointCommit({ id: 1, tag: "t", val: 1, phase: "outer" }, [2]);

    expect(oracle.auditPrimary(null).status).toBe("postponed");
    expect(oracle.auditReplica(null).status).toBe("postponed");
  });
});

describe("BtreeOracle & compareIndexScans", () => {
  test("detects PK-scan vs secondary-index-scan mismatches inside a snapshot", () => {
    const r1: BtreeRow = { id: 1, bucket: 3, version: 1, payload: "aaa" };
    const r2: BtreeRow = { id: 2, bucket: 5, version: 2, payload: "bbb" };

    expect(compareIndexScans("oriole1", [r1, r2], [r1, r2]).status).toBe("ok");
    expect(compareIndexScans("oriole1", null, [r1]).status).toBe("postponed");
    expect(compareIndexScans("oriole2", [r1], null).status).toBe("postponed");

    // Missing from secondary index
    const missing = compareIndexScans("oriole1", [r1, r2], [r1]);
    expect(missing.status).toBe("violation");
    expect(missing.violations[0]?.signature).toBe("btree_missing_from_secondary_index");

    // Orphan entry in secondary index
    const orphan = compareIndexScans("oriole2", [r1], [r1, r2]);
    expect(orphan.status).toBe("violation");
    expect(orphan.violations[0]?.signature).toBe("btree_orphan_in_secondary_index");

    // Stale value in secondary index
    const staleIdx: BtreeRow = { id: 2, bucket: 5, version: 1, payload: "bbb" };
    const mismatch = compareIndexScans("oriole1", [r1, r2], [r1, staleIdx]);
    expect(mismatch.status).toBe("violation");
    expect(mismatch.violations[0]?.signature).toBe("btree_pk_secondary_value_mismatch");
  });

  test("tracks confirmed commits, deletes, indeterminate commits, and durability loss", () => {
    const oracle = new BtreeOracle();
    const row1v1: BtreeRow = { id: 1, bucket: 1, version: 1, payload: "p1" };
    const row2v1: BtreeRow = { id: 2, bucket: 2, version: 1, payload: "p2" };
    oracle.recordBatchCommitted([
      { id: 1, next: row1v1 },
      { id: 2, next: row2v1 },
    ]);

    expect(oracle.auditPrimary([row1v1, row2v1], [row1v1, row2v1]).status).toBe("ok");

    // Confirmed delete on key 2
    oracle.recordBatchCommitted([{ id: 2, next: null }]);
    expect(oracle.auditPrimary([row1v1], [row1v1]).status).toBe("ok");

    // Resurrected deleted row is a durability violation
    const resurrected = oracle.auditPrimary([row1v1, row2v1], [row1v1, row2v1]);
    expect(resurrected.status).toBe("violation");
    expect(resurrected.violations[0]?.signature).toBe("btree_delete_resurrection");

    // Indeterminate update on key 1 accepts either v1 or v2, then resolves once v2 is observed
    const row1v2: BtreeRow = { id: 1, bucket: 4, version: 2, payload: "p1-updated" };
    oracle.recordBatchIndeterminate([{ id: 1, next: row1v2 }]);
    expect(oracle.auditPrimary([row1v1], [row1v1]).status).toBe("ok");

    const resolved = oracle.auditPrimary([row1v2], [row1v2]);
    expect(resolved.status).toBe("ok");
    expect(resolved.resolvedCount).toBe(1);

    // Losing key 1 after resolution is a genuine durability loss
    const lost = oracle.auditPrimary([], []);
    expect(lost.status).toBe("violation");
    expect(lost.violations[0]?.signature).toBe("btree_durability_loss");
  });
});

describe("Convergence & independent peer evaluation (Rule 2)", () => {
  const baseSnap = (node: string): NodeSnapshot => ({
    node,
    elleLists: { k0: [1, 2], k1: [3] },
    savepointRows: [{ id: 1, tag: "t1", val: 10, phase: "outer" }],
    btreeRows: [{ id: 1, bucket: 2, version: 1, payload: "abc" }],
  });

  test("postpones convergence when either peer is unreachable", () => {
    const p = baseSnap("oriole1");
    expect(evaluateClusterConvergence(p, null).status).toBe("postponed");
    expect(evaluateClusterConvergence(null, p).status).toBe("postponed");
    expect(evaluateClusterConvergence(null, null).status).toBe("postponed");
  });

  test("passes when primary and replica match regardless of row ordering", () => {
    const p: NodeSnapshot = {
      node: "oriole1",
      elleLists: { k1: [3], k0: [1, 2] },
      savepointRows: [
        { id: 2, tag: "t2", val: 20, phase: "outer" },
        { id: 1, tag: "t1", val: 10, phase: "outer" },
      ],
      btreeRows: [
        { id: 5, bucket: 1, version: 1, payload: "x" },
        { id: 2, bucket: 3, version: 2, payload: "y" },
      ],
    };
    const r: NodeSnapshot = {
      node: "oriole2",
      elleLists: { k0: [1, 2], k1: [3] },
      savepointRows: [
        { id: 1, tag: "t1", val: 10, phase: "outer" },
        { id: 2, tag: "t2", val: 20, phase: "outer" },
      ],
      btreeRows: [
        { id: 2, bucket: 3, version: 2, payload: "y" },
        { id: 5, bucket: 1, version: 1, payload: "x" },
      ],
    };
    expect(canonicalSnapshotDigest(p)).toBe(canonicalSnapshotDigest(r));
    const res = evaluateClusterConvergence(p, r);
    expect(res.status).toBe("ok");
    expect(res.converged).toBe(true);
  });

  test("reports divergence with per-table summary when healed replicas disagree", () => {
    const p = baseSnap("oriole1");
    const r: NodeSnapshot = {
      ...baseSnap("oriole2"),
      elleLists: { k0: [1], k1: [3] },
    };
    const res = evaluateClusterConvergence(p, r);
    expect(res.status).toBe("violation");
    expect(res.converged).toBe(false);
    expect(res.diffSummary?.elleDiffKeys).toEqual(["k0"]);
  });

  test("evaluates reachable primary failure immediately even when replica is unreachable", () => {
    const primaryFail = compareIndexScans(
      "oriole1",
      [{ id: 1, bucket: 1, version: 1, payload: "a" }],
      []
    );
    const replicaDown = compareIndexScans("oriole2", null, null);

    const combined = evaluateIndependentPeers(primaryFail, replicaDown);
    expect(combined.status).toBe("violation");
    expect(combined.primaryStatus).toBe("violation");
    expect(combined.replicaStatus).toBe("postponed");
    expect(combined.violations).toHaveLength(1);
  });
});
