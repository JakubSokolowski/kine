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
