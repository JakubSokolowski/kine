/**
 * Pure oracle helpers for the Kine Savescum simulation driver.
 * Zero network, gRPC, or SDK dependencies so every exemption and classification
 * branch can be unit-tested deterministically offline.
 */

export interface FaultStateView {
  readonly available: boolean;
  isActive(service: string, kind?: string): boolean;
  everInjected(service: string, kind?: string): boolean;
  anyEverInjected(kind: string): boolean;
}

export interface RpcErrorLike {
  code?: number;
  details?: string;
  message?: string;
}

export interface RpcClassificationOptions {
  allowRevisionErrors?: boolean;
  nodeService?: string;
  faultState?: FaultStateView | null;
}

export type RpcErrorVerdict =
  | { kind: "transient" }
  | { kind: "postponed"; reason: string }
  | { kind: "violation"; code: number; message: string; signature: string };

export const BASE_TRANSIENT_GRPC_CODES: readonly number[] = [
  1, // CANCELLED
  4, // DEADLINE_EXCEEDED
  8, // RESOURCE_EXHAUSTED
  10, // ABORTED
  14, // UNAVAILABLE
];

export const BASE_TRANSIENT_PATTERNS: readonly string[] = [
  "context canceled",
  "context deadline exceeded",
  "deadline exceeded",
  "connection refused",
  "connection reset",
  "broken pipe",
  "eof",
  "bad connection",
  "server closed",
  "transport is closing",
  "unsupported",
  "could not serialize access",
  "deadlock detected",
  "database system is starting up",
  "database system is shutting down",
  "in recovery",
  "recovery mode",
  "terminating connection",
  "canceling statement",
  "read-only transaction",
  "duplicate key value",
  "sql: database is closed",
  "sql: transaction has already been committed or rolled back",
  "failed to connect",
  "conn closed",
  "connection closed",
  "unexpected eof",
  "server closed the connection",
  "i/o timeout",
  "no such host",
  "network is unreachable",
  "too many clients",
];

export const STORAGE_EIO_PATTERNS: readonly string[] = [
  "sqlstate 58030",
  "i/o error",
  "could not fdatasync",
  "could not read blocks",
];

export const STORAGE_ENOSPC_PATTERNS: readonly string[] = [
  "sqlstate 53100",
  "no space left on device",
  "could not extend file",
];

export const STREAM_RESET_PATTERNS: readonly string[] = [
  "rst_stream",
  "call ended without grpc status",
  "received goaway",
];

export const REVISION_ERROR_PATTERNS: readonly string[] = [
  "compacted",
  "future revision",
];

export const DISRUPTIVE_LIVENESS_FAULTS: readonly string[] = [
  "partition",
  "asymmetric_partition",
  "drop",
  "delay",
  "tcp_rst",
  "dns_fault",
  "pause",
  "kill",
  "sigterm",
  "clock_jump",
  "clock_skew",
  "power_loss",
  "disk_slow",
  "disk_io_error",
  "disk_full",
  "cpu_throttle",
  "memory_pressure",
];

export function serviceNameFromAddr(addr: string): string {
  const idx = addr.indexOf(":");
  return idx >= 0 ? addr.slice(0, idx) : addr;
}

export function classifyRpcSignature(op: string, code: number, msg: string): string {
  const normalized = msg
    .toLowerCase()
    .replace(/0x[0-9a-f]+/g, "hex")
    .replace(/\b\d+\b/g, "n")
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "")
    .slice(0, 44);
  return `code_${code}_${normalized || op.toLowerCase()}`;
}

export function classifyKeyMismatchSignature(requested: string, got: string): string {
  if (requested.endsWith("/") && got.startsWith(requested)) {
    return "trailing_slash_prefix";
  }
  if (/[%_]/.test(requested)) {
    return "metachar_match";
  }
  if (got.startsWith(requested)) {
    return "prefix_match";
  }
  return "different_key";
}

function matchesAny(text: string, patterns: readonly string[]): boolean {
  for (const p of patterns) {
    if (text.includes(p)) {
      return true;
    }
  }
  return false;
}

export function classifyRpcError(
  op: string,
  err: RpcErrorLike | null | undefined,
  opts: RpcClassificationOptions = {}
): RpcErrorVerdict {
  const code = typeof err?.code === "number" ? err.code : -1;
  const rawMsg = String(err?.details || err?.message || "unknown_error").slice(0, 240);
  const lower = rawMsg.toLowerCase();

  if (BASE_TRANSIENT_GRPC_CODES.includes(code) || matchesAny(lower, BASE_TRANSIENT_PATTERNS)) {
    return { kind: "transient" };
  }

  if (opts.allowRevisionErrors && matchesAny(lower, REVISION_ERROR_PATTERNS)) {
    return { kind: "transient" };
  }

  const fs = opts.faultState ?? null;

  if (matchesAny(lower, STORAGE_EIO_PATTERNS)) {
    if (!fs || !fs.available) {
      return { kind: "postponed", reason: "fault_state_unavailable_for_eio" };
    }
    if (
      fs.everInjected("db", "disk_io_error") ||
      fs.anyEverInjected("disk_io_error")
    ) {
      return { kind: "transient" };
    }
  }

  if (matchesAny(lower, STORAGE_ENOSPC_PATTERNS)) {
    if (!fs || !fs.available) {
      return { kind: "postponed", reason: "fault_state_unavailable_for_enospc" };
    }
    if (
      fs.everInjected("db", "disk_full") ||
      fs.anyEverInjected("disk_full")
    ) {
      return { kind: "transient" };
    }
  }

  if (matchesAny(lower, STREAM_RESET_PATTERNS)) {
    if (!fs || !fs.available) {
      return { kind: "postponed", reason: "fault_state_unavailable_for_stream_reset" };
    }
    const netOrProcFault =
      fs.anyEverInjected("tcp_rst") ||
      fs.anyEverInjected("kill") ||
      fs.anyEverInjected("sigterm") ||
      fs.anyEverInjected("partition") ||
      fs.anyEverInjected("asymmetric_partition") ||
      fs.anyEverInjected("power_loss") ||
      fs.anyEverInjected("pause");
    if (netOrProcFault) {
      return { kind: "transient" };
    }
  }

  return {
    kind: "violation",
    code,
    message: rawMsg,
    signature: classifyRpcSignature(op, code, rawMsg),
  };
}

/**
 * Returns whether an idle watch progress liveness timeout should be postponed
 * because a disruptive fault is currently active on the watched node or DB,
 * or because fault telemetry is unavailable.
 */
export function shouldPostponeWatchLiveness(
  nodeAddr: string,
  fs: FaultStateView | null | undefined
): { postpone: boolean; reason: string } {
  if (!fs || !fs.available) {
    return { postpone: true, reason: "fault_state_unavailable" };
  }
  const svc = serviceNameFromAddr(nodeAddr);
  for (const kind of DISRUPTIVE_LIVENESS_FAULTS) {
    if (fs.isActive(svc, kind) || fs.isActive("db", kind)) {
      return { postpone: true, reason: `active_${kind}` };
    }
  }
  return { postpone: false, reason: "clean" };
}

export function prefixRangeEnd(prefix: string): Buffer {
  const bytes = Buffer.from(prefix, "utf8");
  for (let i = bytes.length - 1; i >= 0; i--) {
    if (bytes[i]! < 0xff) {
      const out = Buffer.from(bytes.subarray(0, i + 1));
      out[i]! += 1;
      return out;
    }
  }
  return Buffer.from([0]);
}

export type OwnedKeyState = "absent" | "present" | "deleted" | "uncertain";

export interface OwnedKey {
  key: string;
  state: OwnedKeyState;
  value: string;
  modRev: number;
  createRev: number;
  staleRev: number;
  hasLease: boolean;
  /** Values from timed-out Create RPCs that may still commit after an intermediate read. */
  pendingCreateValues: Set<string>;
  /**
   * Timed-out CAS Update RPCs indexed by target modRev -> possible new values.
   * Postgres UNIQUE(name, prev_revision) prevents a timed-out update on rev R from
   * committing once the key advances past R.
   */
  pendingUpdates: Map<number, Set<string>>;
  /**
   * Timed-out CAS Delete RPCs targeting specific modRevs.
   * Like CAS updates, a timed-out CAS delete on rev R can only commit while modRev === R.
   */
  pendingDeleteRevs: Set<number>;
  /**
   * Count of timed-out unconditional Delete RPCs (useCas=false) that may still be in flight.
   * Because unconditional deletes carry no MOD guard, a delayed RPC can delete whichever live
   * revision exists when it reaches Kine/Postgres.
   */
  pendingUnconditionalDeletes: number;
}

export function createOwnedKey(key: string): OwnedKey {
  return {
    key,
    state: "absent",
    value: "",
    modRev: 0,
    createRev: 0,
    staleRev: 0,
    hasLease: false,
    pendingCreateValues: new Set<string>(),
    pendingUpdates: new Map<number, Set<string>>(),
    pendingDeleteRevs: new Set<number>(),
    pendingUnconditionalDeletes: 0,
  };
}

export function hasPendingDeleteForCurrentRev(entry: OwnedKey): boolean {
  return (
    entry.pendingUnconditionalDeletes > 0 ||
    (entry.modRev > 0 && entry.pendingDeleteRevs.has(entry.modRev))
  );
}

export function recordTimedOutCreate(entry: OwnedKey, value: string): void {
  entry.pendingCreateValues.add(value);
  entry.state = "uncertain";
}

export function recordTimedOutUpdate(entry: OwnedKey, expectedModRev: number, value: string): void {
  if (expectedModRev > 0) {
    let vals = entry.pendingUpdates.get(expectedModRev);
    if (!vals) {
      vals = new Set<string>();
      entry.pendingUpdates.set(expectedModRev, vals);
    }
    vals.add(value);
  }
  entry.state = "uncertain";
}

export function recordTimedOutDelete(entry: OwnedKey, casModRev: number | null): void {
  if (casModRev !== null && casModRev > 0) {
    entry.pendingDeleteRevs.add(casModRev);
  } else {
    entry.pendingUnconditionalDeletes += 1;
  }
  entry.state = "uncertain";
}

/**
 * Drops revision-pinned pending ops whose target revision is strictly older than currentModRev.
 * Leaves pending ops targeting currentModRev itself (and unconditional deletes) intact because
 * an intermediate read can observe currentModRev before a delayed TCP retransmit commits.
 */
export function pruneSupersededPendingOps(entry: OwnedKey, currentModRev: number): void {
  for (const rev of entry.pendingDeleteRevs) {
    if (rev < currentModRev) {
      entry.pendingDeleteRevs.delete(rev);
    }
  }
  for (const rev of entry.pendingUpdates.keys()) {
    if (rev < currentModRev) {
      entry.pendingUpdates.delete(rev);
    }
  }
}

/**
 * Consumes one pending delete that explains an unexpected deletion of `entry` at `entry.modRev`.
 * Returns true if a matching pending delete was present and consumed.
 */
export function consumePendingDelete(entry: OwnedKey): boolean {
  if (entry.modRev > 0 && entry.pendingDeleteRevs.has(entry.modRev)) {
    entry.pendingDeleteRevs.delete(entry.modRev);
    return true;
  }
  if (entry.pendingUnconditionalDeletes > 0) {
    entry.pendingUnconditionalDeletes -= 1;
    return true;
  }
  return false;
}

/**
 * Checks whether an observed value/modRev matches a timed-out CAS update targeting `entry.modRev`,
 * and if so consumes that pending update.
 */
export function consumePendingUpdate(
  entry: OwnedKey,
  observedVal: string,
  observedModRev: number
): boolean {
  if (entry.modRev <= 0 || observedModRev <= entry.modRev) {
    return false;
  }
  const vals = entry.pendingUpdates.get(entry.modRev);
  if (!vals || !vals.has(observedVal)) {
    return false;
  }
  vals.delete(observedVal);
  if (vals.size === 0) {
    entry.pendingUpdates.delete(entry.modRev);
  }
  return true;
}

/**
 * Evaluates a succeeded Delete response for an entry believed to be present without a lease.
 * Returns whether `deletedCount === 0` is explained by an earlier timed-out delete committing first.
 * Note: a CAS delete (useCas=true) with succeeded=true must ALWAYS report deletedCount=1.
 */
export function reconcileDeleteCountZero(
  entry: OwnedKey,
  useCas: boolean,
  deletedCount: number
): boolean {
  if (deletedCount !== 0 || useCas) {
    return false;
  }
  return consumePendingDelete(entry);
}
