import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  classifyKeyMismatchSignature,
  classifyRpcError,
  consumePendingDelete,
  consumePendingUpdate,
  createOwnedKey,
  hasPendingDeleteForCurrentRev,
  prefixRangeEnd,
  pruneSupersededPendingOps,
  reconcileDeleteCountZero,
  recordTimedOutCreate,
  recordTimedOutDelete,
  recordTimedOutUpdate,
  shouldPostponeWatchLiveness,
  type FaultStateView,
} from "./oracle.ts";

function mockFaultState(opts: {
  available?: boolean;
  active?: Record<string, string[]>;
  ever?: Record<string, string[]>;
}): FaultStateView {
  const available = opts.available ?? true;
  const active = opts.active ?? {};
  const ever = opts.ever ?? {};
  return {
    available,
    isActive(service: string, kind?: string): boolean {
      const list = active[service] ?? [];
      return kind === undefined ? list.length > 0 : list.includes(kind);
    },
    everInjected(service: string, kind?: string): boolean {
      const list = ever[service] ?? [];
      return kind === undefined ? list.length > 0 : list.includes(kind);
    },
    anyEverInjected(kind: string): boolean {
      return Object.values(ever).some((list) => list.includes(kind));
    },
  };
}

describe("classifyRpcError", () => {
  it("flags Postgres scan mismatch as genuine violation even under faults", () => {
    const fs = mockFaultState({ ever: { db: ["disk_io_error", "disk_full"] } });
    const verdict = classifyRpcError(
      "RangePrefixList",
      { code: 2, details: "sql: expected 10 destination arguments in Scan, not 9" },
      { faultState: fs }
    );
    assert.equal(verdict.kind, "violation");
    if (verdict.kind === "violation") {
      assert.equal(verdict.signature, "code_2_sql_expected_n_destination_arguments_in_scan");
    }
  });

  it("treats Postgres EIO as transient ONLY when disk_io_error was injected", () => {
    const err = {
      code: 2,
      details: 'PANIC: could not fdatasync file "000000010000000000000001": I/O error (SQLSTATE 58030)',
    };
    assert.equal(
      classifyRpcError("TxnCreate", err, { faultState: mockFaultState({ ever: { db: ["disk_io_error"] } }) }).kind,
      "transient"
    );
    assert.equal(
      classifyRpcError("TxnCreate", err, { faultState: mockFaultState({}) }).kind,
      "violation"
    );
    assert.equal(
      classifyRpcError("TxnCreate", err, { faultState: mockFaultState({ available: false }) }).kind,
      "postponed"
    );
  });

  it("treats Postgres ENOSPC as transient ONLY when disk_full was injected", () => {
    const err = {
      code: 2,
      details: 'ERROR: could not extend file "base/16384/16399": No space left on device (SQLSTATE 53100)',
    };
    assert.equal(
      classifyRpcError("TxnCreate", err, { faultState: mockFaultState({ ever: { db: ["disk_full"] } }) }).kind,
      "transient"
    );
    assert.equal(
      classifyRpcError("TxnCreate", err, { faultState: mockFaultState({}) }).kind,
      "violation"
    );
    assert.equal(
      classifyRpcError("TxnCreate", err, { faultState: null }).kind,
      "postponed"
    );
  });

  it("treats gRPC RST_STREAM as transient ONLY when network/process fault occurred", () => {
    const err = {
      code: 13,
      details: "Received RST_STREAM with code 0 (Call ended without gRPC status)",
    };
    assert.equal(
      classifyRpcError("RangePrefixList", err, { faultState: mockFaultState({ ever: { kine1: ["tcp_rst"] } }) }).kind,
      "transient"
    );
    assert.equal(
      classifyRpcError("RangePrefixList", err, { faultState: mockFaultState({}) }).kind,
      "violation"
    );
  });

  it("keeps ErrCompacted as violation on revision=0 reads and transient on historical reads", () => {
    const err = { code: 11, details: "etcdserver: mvcc: required revision has been compacted" };
    const fs = mockFaultState({});
    assert.equal(classifyRpcError("RangePrefixList", err, { allowRevisionErrors: false, faultState: fs }).kind, "violation");
    assert.equal(classifyRpcError("HistoricalRange", err, { allowRevisionErrors: true, faultState: fs }).kind, "transient");
  });

  it("keeps Postgres unexpected zero page corruption as violation", () => {
    const err = {
      code: 2,
      details: 'ERROR: index "kine_name_prev_revision_uindex" contains unexpected zero page at block 3 (SQLSTATE XX002)',
    };
    const fs = mockFaultState({ ever: { db: ["disk_io_error", "kill"] } });
    assert.equal(classifyRpcError("SharedGet", err, { faultState: fs }).kind, "violation");
  });
});

describe("shouldPostponeWatchLiveness", () => {
  it("postpones when fault telemetry is unavailable or disruptive fault is active", () => {
    assert.equal(shouldPostponeWatchLiveness("kine1:2379", mockFaultState({ available: false })).postpone, true);
    assert.equal(shouldPostponeWatchLiveness("kine1:2379", mockFaultState({ active: { kine1: ["partition"] } })).postpone, true);
    assert.equal(shouldPostponeWatchLiveness("kine1:2379", mockFaultState({ active: { kine1: ["dns_fault"] } })).postpone, true);
    assert.equal(shouldPostponeWatchLiveness("kine1:2379", mockFaultState({ active: { db: ["disk_slow"] } })).postpone, true);
  });

  it("does not postpone when node and db are clean (even if other node has a fault)", () => {
    const res = shouldPostponeWatchLiveness("kine1:2379", mockFaultState({ active: { kine2: ["pause"] } }));
    assert.equal(res.postpone, false);
  });
});

describe("classifyKeyMismatchSignature & prefixRangeEnd", () => {
  it("distinguishes trailing slash, SQL LIKE metacharacters, and prefix matches", () => {
    assert.equal(classifyKeyMismatchSignature("/registry/meta/app-1/", "/registry/meta/app-1/k0"), "trailing_slash_prefix");
    assert.equal(classifyKeyMismatchSignature("/registry/meta/n%s-a/k0", "/registry/meta/ns-a/k0"), "metachar_match");
    assert.equal(classifyKeyMismatchSignature("/registry/meta/app_1/k0", "/registry/meta/app-1/k0"), "metachar_match");
  });

  it("computes standard etcd prefix range end", () => {
    assert.equal(prefixRangeEnd("/registry/pods/").toString("utf8"), "/registry/pods0");
  });
});

describe("OwnedKey pending mutation tracking", () => {
  it("reconciles delayed CAS delete committing after an intermediate read (run #73 race)", () => {
    const entry = createOwnedKey("/registry/pods/app-1/w3-k0");
    entry.state = "present";
    entry.value = "upd3-v63-b0bfdbc6";
    entry.createRev = 18;
    entry.modRev = 58;

    // Timed-out CAS delete on rev 58 marks key uncertain while keeping rev 58 tracked.
    recordTimedOutDelete(entry, 58);
    assert.equal(entry.state, "uncertain");
    assert.equal(hasPendingDeleteForCurrentRev(entry), true);

    // Intermediate owned_get sees rev 58 before delayed TCP retransmit commits.
    entry.state = "present";
    pruneSupersededPendingOps(entry, 58);
    assert.equal(hasPendingDeleteForCurrentRev(entry), true);

    // Delayed delete commits row 81; next unconditional delete returns deleted=0 -> reconciled.
    assert.equal(reconcileDeleteCountZero(entry, false, 0), true);
    assert.equal(hasPendingDeleteForCurrentRev(entry), false);

    // A second unexpected deleted=0 without any pending delete is NOT reconciled.
    assert.equal(reconcileDeleteCountZero(entry, false, 0), false);
  });

  it("reconciles delayed unconditional delete and never exempts CAS succeeded=true deleted=0", () => {
    const entry = createOwnedKey("/registry/pods/app-1/w3-k0");
    entry.state = "present";
    entry.modRev = 58;

    recordTimedOutDelete(entry, null);
    assert.equal(hasPendingDeleteForCurrentRev(entry), true);

    // Even with a pending delete, a CAS delete returning succeeded=true & deleted=0 is a Kine bug.
    assert.equal(reconcileDeleteCountZero(entry, true, 0), false);
    assert.equal(hasPendingDeleteForCurrentRev(entry), true);

    // Unconditional delete returning deleted=0 consumes the pending unconditional delete.
    assert.equal(reconcileDeleteCountZero(entry, false, 0), true);
    assert.equal(hasPendingDeleteForCurrentRev(entry), false);
  });

  it("prunes superseded revision-pinned pending deletes and updates once modRev advances", () => {
    const entry = createOwnedKey("/registry/pods/app-1/w3-k0");
    entry.state = "present";
    entry.modRev = 58;

    recordTimedOutDelete(entry, 58);
    recordTimedOutUpdate(entry, 58, "upd3-v64");
    entry.modRev = 82;
    pruneSupersededPendingOps(entry, 82);

    assert.equal(hasPendingDeleteForCurrentRev(entry), false);
    assert.equal(consumePendingDelete(entry), false);
    assert.equal(consumePendingUpdate(entry, "upd3-v64", 85), false);
  });

  it("reconciles delayed CAS update committing after an intermediate read while flagging unrelated values", () => {
    const entry = createOwnedKey("/registry/pods/app-1/w3-k0");
    entry.state = "present";
    entry.value = "v1";
    entry.modRev = 58;

    recordTimedOutUpdate(entry, 58, "v2");
    // Intermediate read still sees rev 58.
    entry.state = "present";
    pruneSupersededPendingOps(entry, 58);

    // Unrelated value is rejected.
    assert.equal(consumePendingUpdate(entry, "v-corrupt", 60), false);
    // Matching value at newer rev is reconciled and consumed.
    assert.equal(consumePendingUpdate(entry, "v2", 60), true);
    assert.equal(consumePendingUpdate(entry, "v2", 61), false);
  });

  it("tracks timed-out creates alongside other pending mutations", () => {
    const entry = createOwnedKey("/registry/pods/app-1/w3-k0");
    recordTimedOutCreate(entry, "w3-v1");
    assert.equal(entry.state, "uncertain");
    assert.equal(entry.pendingCreateValues.has("w3-v1"), true);
  });
});
