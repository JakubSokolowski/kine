import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  classifyKeyMismatchSignature,
  classifyRpcError,
  prefixRangeEnd,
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
