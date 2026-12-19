import * as path from "node:path";
import { fileURLToPath } from "node:url";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import * as sdk from "@jakubsokolowski/savescum";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PROTO_PATH = path.join(__dirname, "etcd.proto");

const KINE_NODES = (process.env.KINE_NODES ?? "kine1:2379,kine2:2379")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const packageDef = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});
const grpcObj = grpc.loadPackageDefinition(packageDef) as any;
const etcdpb = grpcObj.etcdserverpb;

interface NodeClients {
  addr: string;
  kv: any;
  watch: any;
  lease: any;
  maintenance: any;
}

const nodes: NodeClients[] = KINE_NODES.map((addr) => ({
  addr,
  kv: new etcdpb.KV(addr, grpc.credentials.createInsecure()),
  watch: new etcdpb.Watch(addr, grpc.credentials.createInsecure()),
  lease: new etcdpb.Lease(addr, grpc.credentials.createInsecure()),
  maintenance: new etcdpb.Maintenance(addr, grpc.credentials.createInsecure()),
}));

function toNum(v: unknown): number {
  if (typeof v === "number") return v;
  if (typeof v === "string" && v.length > 0) return Number(v);
  return 0;
}

function bufToStr(b: unknown): string {
  if (Buffer.isBuffer(b)) return b.toString("utf8");
  if (typeof b === "string") return b;
  return "";
}

function prefixRangeEnd(prefix: string): Buffer {
  const bytes = Buffer.from(prefix, "utf8");
  for (let i = bytes.length - 1; i >= 0; i--) {
    if (bytes[i] < 0xff) {
      const out = Buffer.from(bytes.subarray(0, i + 1));
      out[i] += 1;
      return out;
    }
  }
  return Buffer.from([0]);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function unaryCall<T>(
  client: any,
  method: string,
  req: Record<string, unknown>,
  timeoutMs = 1500
): Promise<{ ok: true; resp: T } | { ok: false; err: any }> {
  return new Promise((resolve) => {
    const deadline = new Date(Date.now() + timeoutMs);
    client[method](req, { deadline }, (err: any, resp: T) => {
      if (err) {
        resolve({ ok: false, err });
      } else {
        resolve({ ok: true, resp });
      }
    });
  });
}

const BASE_TRANSIENT_CODES = [
  grpc.status.UNAVAILABLE,
  grpc.status.DEADLINE_EXCEEDED,
  grpc.status.CANCELLED,
  grpc.status.ABORTED,
  grpc.status.RESOURCE_EXHAUSTED,
];

const BASE_TRANSIENT_PATTERNS = [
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

function classifyRpcSignature(op: string, code: number, msg: string): string {
  const normalized = msg
    .toLowerCase()
    .replace(/0x[0-9a-f]+/g, "hex")
    .replace(/\b\d+\b/g, "n")
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "")
    .slice(0, 44);
  return `code_${code}_${normalized || op.toLowerCase()}`;
}

function classifyKeyMismatchSignature(requested: string, got: string): string {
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

function checkRpcError(
  op: string,
  nodeAddr: string,
  err: any,
  opts: { allowRevisionErrors?: boolean } = {}
): void {
  const isTransient = sdk.isScopedTransientError(err, {
    baseCodes: BASE_TRANSIENT_CODES,
    basePatterns: BASE_TRANSIENT_PATTERNS,
    scoped: [
      {
        when: Boolean(opts.allowRevisionErrors),
        patterns: ["compacted", "future revision"],
      },
    ],
  });
  if (isTransient) {
    return;
  }
  const msg = String(err?.details || err?.message || "unknown_error").slice(0, 240);
  const code = err?.code ?? -1;
  sdk.always(
    "server_no_internal_error",
    false,
    {
      op,
      node: nodeAddr,
      code,
      error: msg,
    },
    { signature: classifyRpcSignature(op, code, msg) }
  );
}

let maxCommittedRev = 0;
let earliestObservedRev = 0;
let lastCompactRev = 0;

function noteRevision(rev: number, isWrite: boolean): void {
  if (rev <= 0) return;
  if (earliestObservedRev === 0 || rev < earliestObservedRev) {
    earliestObservedRev = rev;
  }
  if (isWrite && rev > maxCommittedRev) {
    maxCommittedRev = rev;
  }
}

function checkHeaderRevision(
  op: string,
  nodeAddr: string,
  header: any,
  minExpectedRev = 0
): number {
  const rev = toNum(header?.revision);
  sdk.always("header_revision_positive", rev > 0, {
    op,
    node: nodeAddr,
    revision: rev,
  });
  if (minExpectedRev > 0 && rev > 0) {
    sdk.alwaysGte("revision_monotonic_across_nodes", rev, minExpectedRev, {
      op,
      node: nodeAddr,
      got: rev,
      expectedMin: minExpectedRev,
    });
  }
  return rev;
}

function checkKvMetadata(op: string, nodeAddr: string, kv: any, headerRev: number): void {
  const key = bufToStr(kv?.key);
  const createRev = toNum(kv?.create_revision);
  const modRev = toNum(kv?.mod_revision);
  sdk.always("kv_create_revision_positive", createRev > 0, {
    op,
    node: nodeAddr,
    key,
    createRev,
    modRev,
  });
  sdk.always("kv_mod_ge_create", modRev >= createRev, {
    op,
    node: nodeAddr,
    key,
    createRev,
    modRev,
  });
  if (headerRev > 0) {
    sdk.always("range_header_ge_kv_mod", headerRev >= modRev, {
      op,
      node: nodeAddr,
      key,
      headerRev,
      modRev,
    });
  }
}

type KeyState = "absent" | "present" | "deleted" | "uncertain";

interface OwnedKey {
  key: string;
  state: KeyState;
  value: string;
  modRev: number;
  createRev: number;
  staleRev: number;
  hasLease: boolean;
}

const SHARED_KEYS = [
  "/registry/shared/lock-a",
  "/registry/shared/lock-b",
  "/registry/shared/counter-1",
  "/registry/shared/counter-2",
];

function buildCreateTxn(key: string, value: string, lease = 0): Record<string, unknown> {
  return {
    compare: [
      {
        result: "EQUAL",
        target: "MOD",
        key: Buffer.from(key),
        mod_revision: "0",
      },
    ],
    success: [
      {
        request_put: {
          key: Buffer.from(key),
          value: Buffer.from(value),
          lease: String(lease),
        },
      },
    ],
    failure: [],
  };
}

function buildUpdateTxn(
  key: string,
  expectedModRev: number,
  value: string,
  lease = 0
): Record<string, unknown> {
  return {
    compare: [
      {
        result: "EQUAL",
        target: "MOD",
        key: Buffer.from(key),
        mod_revision: String(expectedModRev),
      },
    ],
    success: [
      {
        request_put: {
          key: Buffer.from(key),
          value: Buffer.from(value),
          lease: String(lease),
        },
      },
    ],
    failure: [
      {
        request_range: {
          key: Buffer.from(key),
        },
      },
    ],
  };
}

function buildCasDeleteTxn(key: string, expectedModRev: number): Record<string, unknown> {
  return {
    compare: [
      {
        result: "EQUAL",
        target: "MOD",
        key: Buffer.from(key),
        mod_revision: String(expectedModRev),
      },
    ],
    success: [
      {
        request_delete_range: {
          key: Buffer.from(key),
        },
      },
    ],
    failure: [
      {
        request_range: {
          key: Buffer.from(key),
        },
      },
    ],
  };
}

function buildUnconditionalDeleteTxn(key: string): Record<string, unknown> {
  return {
    compare: [],
    success: [
      {
        request_range: {
          key: Buffer.from(key),
        },
      },
      {
        request_delete_range: {
          key: Buffer.from(key),
        },
      },
    ],
    failure: [],
  };
}

async function waitForReady(): Promise<void> {
  console.log(`driver: waiting for kine nodes: ${KINE_NODES.join(", ")}`);
  for (let attempt = 1; attempt <= 240; attempt++) {
    let readyCount = 0;
    for (const node of nodes) {
      const res = await unaryCall<any>(node.maintenance, "Status", {}, 500);
      if (res.ok && res.resp) {
        readyCount++;
      }
    }
    if (readyCount === nodes.length) {
      console.log(`driver: all ${nodes.length} kine nodes ready after attempt=${attempt}`);
      return;
    }
    await sleep(100);
  }
  throw new Error("timed out waiting for kine nodes to become ready");
}

await waitForReady();
sdk.setupComplete();
await sdk.flush();
console.log("driver: setup_complete sent, starting etcd v3 conformance & fault workload");

const features = sdk.swarmFeatures(
  [
    "owned_crud",
    "shared_contention",
    "range_list_variants",
    "pagination",
    "historical_reads",
    "watch_stream",
    "watch_progress",
    "watch_liveness",
    "leases",
    "compaction",
  ],
  { minActive: 4, defaultProbability: 0.8 }
);

// Generate run-scoped namespace prefixes using @savescum/sdk near-collision key-path generator
const namespaceSet = new Set<string>(["/registry/pods/default/"]);
for (let i = 0; i < 6; i++) {
  const nsPath = sdk.drawKeyPath({
    prefix: "/registry/pods",
    segments: ["app-1", "ns-a", "default"],
    minDepth: 1,
    maxDepth: 1,
    allowMetacharacters: true,
  });
  namespaceSet.add(nsPath.endsWith("/") ? nsPath : `${nsPath}/`);
}
const NAMESPACES = [...namespaceSet];

function pickNode(): NodeClients {
  return sdk.drawChoice(nodes);
}

let valSeq = 0;
function nextValue(tag: string): string {
  valSeq += 1;
  return `${tag}-v${valSeq}-${sdk.randomU32().toString(16)}`;
}

async function kvWorker(workerId: number): Promise<void> {
  const ownedKeys: OwnedKey[] = [];
  for (const ns of NAMESPACES) {
    for (let j = 0; j < 2; j++) {
      ownedKeys.push({
        key: `${ns}w${workerId}-k${j}`,
        state: "absent",
        value: "",
        modRev: 0,
        createRev: 0,
        staleRev: 0,
        hasLease: false,
      });
    }
  }

  await sleep(workerId * 30);

  while (true) {
    const node = pickNode();
    const actionPool: string[] = [];
    if (features.owned_crud) {
      actionPool.push("owned_create", "owned_get", "owned_update", "owned_delete", "owned_stale_cas");
    }
    if (features.shared_contention) {
      actionPool.push("shared_txn");
    }
    if (features.range_list_variants) {
      actionPool.push("prefix_list");
    }
    if (features.pagination) {
      actionPool.push("paginated_list");
    }
    if (features.historical_reads) {
      actionPool.push("historical_range");
    }
    if (features.compaction) {
      actionPool.push("compact");
    }
    if (actionPool.length === 0) {
      actionPool.push("owned_create", "owned_get");
    }

    const action = sdk.drawChoice(actionPool);
    sdk.explore("driver_op", action);

    if (action === "owned_create") {
      const entry = sdk.drawChoice(ownedKeys);
      let leaseId = 0;
      if (features.leases && sdk.drawBool(0.25)) {
        const ttl = sdk.drawInt(1, 4);
        const lres = await unaryCall<any>(node.lease, "LeaseGrant", { TTL: String(ttl), ID: "0" }, 1000);
        if (lres.ok) {
          leaseId = toNum(lres.resp?.ID);
          sdk.reachable("lease_granted");
        } else {
          checkRpcError("LeaseGrant", node.addr, lres.err);
        }
      }

      const val = nextValue(`w${workerId}`);
      const revBefore = maxCommittedRev;
      const res = await unaryCall<any>(node.kv, "Txn", buildCreateTxn(entry.key, val, leaseId));
      if (!res.ok) {
        checkRpcError("TxnCreate", node.addr, res.err);
        entry.state = "uncertain";
        continue;
      }

      const rev = checkHeaderRevision("TxnCreate", node.addr, res.resp?.header, revBefore);
      if (res.resp?.succeeded) {
        noteRevision(rev, true);
        if (entry.state === "present" && !entry.hasLease) {
          sdk.always("cas_create_exclusive", false, {
            key: entry.key,
            prevModRev: entry.modRev,
            newRev: rev,
            node: node.addr,
          });
        } else {
          sdk.always("cas_create_exclusive", true);
        }

        entry.staleRev = entry.modRev || rev;
        entry.state = "present";
        entry.value = val;
        entry.modRev = rev;
        entry.createRev = rev;
        entry.hasLease = leaseId > 0;
        sdk.reachable("create_succeeded");

        if (!entry.hasLease) {
          const readNode = pickNode();
          const gres = await unaryCall<any>(readNode.kv, "Range", { key: Buffer.from(entry.key) });
          if (gres.ok) {
            const grev = checkHeaderRevision("GetAfterCreate", readNode.addr, gres.resp?.header, rev);
            const kvs = gres.resp?.kvs ?? [];
            sdk.always("create_write_durable_readable", kvs.length === 1, {
              key: entry.key,
              createRev: rev,
              readHeaderRev: grev,
              foundCount: kvs.length,
              writeNode: node.addr,
              readNode: readNode.addr,
            });
            if (kvs.length === 1) {
              checkKvMetadata("GetAfterCreate", readNode.addr, kvs[0], grev);
              const gotVal = bufToStr(kvs[0].value);
              sdk.always("read_after_create_value_matches", gotVal === val, {
                key: entry.key,
                expected: val,
                got: gotVal,
              });
              entry.modRev = toNum(kvs[0].mod_revision);
              entry.createRev = toNum(kvs[0].create_revision);
            }
          } else {
            checkRpcError("GetAfterCreate", readNode.addr, gres.err);
          }
        }
      } else {
        sdk.reachable("create_rejected_exists");
      }
    } else if (action === "owned_get") {
      // Occasionally issue an exact single-key GET on a generated path (including trailing '/')
      if (sdk.drawBool(0.15)) {
        const probePath = sdk.drawKeyPath({
          prefix: "/registry/pods",
          segments: ["app-1", "ns-a", "default"],
          minDepth: 1,
          maxDepth: 2,
          allowTrailingSlash: true,
        });
        const pres = await unaryCall<any>(node.kv, "Range", { key: Buffer.from(probePath) });
        if (!pres.ok) {
          checkRpcError("RangeGetPathProbe", node.addr, pres.err);
          continue;
        }
        const prev = checkHeaderRevision("RangeGetPathProbe", node.addr, pres.resp?.header);
        for (const kv of pres.resp?.kvs ?? []) {
          checkKvMetadata("RangeGetPathProbe", node.addr, kv, prev);
          const gotKey = bufToStr(kv.key);
          sdk.always(
            "range_get_exact_key",
            gotKey === probePath,
            {
              requested: probePath,
              got: gotKey,
              node: node.addr,
            },
            gotKey === probePath
              ? undefined
              : { signature: classifyKeyMismatchSignature(probePath, gotKey) }
          );
        }
        continue;
      }

      const entry = sdk.drawChoice(ownedKeys);
      const keysOnly = sdk.drawBool(0.25);
      const countOnly = !keysOnly && sdk.drawBool(0.15);
      const revBefore = maxCommittedRev;
      const res = await unaryCall<any>(node.kv, "Range", {
        key: Buffer.from(entry.key),
        keys_only: keysOnly,
        count_only: countOnly,
      });
      if (!res.ok) {
        checkRpcError("RangeGet", node.addr, res.err);
        continue;
      }
      const rev = checkHeaderRevision("RangeGet", node.addr, res.resp?.header, revBefore);
      const kvs = res.resp?.kvs ?? [];

      if (countOnly) {
        const count = toNum(res.resp?.count);
        if (entry.state === "present" && !entry.hasLease) {
          sdk.always("count_only_matches_present_key", count === 1, {
            key: entry.key,
            count,
            expectedModRev: entry.modRev,
          });
        }
        continue;
      }

      if (kvs.length === 1) {
        checkKvMetadata("RangeGet", node.addr, kvs[0], rev);
        const gotKey = bufToStr(kvs[0].key);
        sdk.always(
          "range_get_exact_key",
          gotKey === entry.key,
          {
            requested: entry.key,
            got: gotKey,
          },
          gotKey === entry.key
            ? undefined
            : { signature: classifyKeyMismatchSignature(entry.key, gotKey) }
        );
        if (keysOnly) {
          const gotVal = bufToStr(kvs[0].value);
          sdk.always("range_keys_only_empty_value", gotVal.length === 0, {
            key: entry.key,
            valLen: gotVal.length,
          });
        } else {
          const gotVal = bufToStr(kvs[0].value);
          if (entry.state === "present" && !entry.hasLease) {
            sdk.always("owned_get_value_consistent", gotVal === entry.value, {
              key: entry.key,
              expected: entry.value,
              got: gotVal,
              modRev: toNum(kvs[0].mod_revision),
              expectedModRev: entry.modRev,
            });
          } else if (entry.state === "absent" || entry.state === "deleted") {
            sdk.always("deleted_or_absent_key_not_resurrected", false, {
              key: entry.key,
              expectedState: entry.state,
              gotModRev: toNum(kvs[0].mod_revision),
              gotVal,
            });
          }
          if (entry.state === "uncertain") {
            entry.state = "present";
            entry.value = gotVal;
            entry.modRev = toNum(kvs[0].mod_revision);
            entry.createRev = toNum(kvs[0].create_revision);
          }
        }
      } else if (kvs.length === 0) {
        if (entry.state === "present" && !entry.hasLease) {
          sdk.always("durable_key_not_lost", false, {
            key: entry.key,
            expectedModRev: entry.modRev,
            readHeaderRev: rev,
            node: node.addr,
          });
        } else {
          sdk.always("durable_key_not_lost", true);
        }
        if (entry.state === "uncertain" || entry.hasLease) {
          entry.state = "absent";
          entry.hasLease = false;
        }
      }
    } else if (action === "owned_update") {
      const entry = sdk.drawChoice(ownedKeys);
      if (entry.state !== "present" || entry.modRev <= 0) {
        continue;
      }
      const newVal = nextValue(`upd${workerId}`);
      const revBefore = maxCommittedRev;
      const res = await unaryCall<any>(
        node.kv,
        "Txn",
        buildUpdateTxn(entry.key, entry.modRev, newVal, 0)
      );
      if (!res.ok) {
        checkRpcError("TxnUpdate", node.addr, res.err);
        entry.state = "uncertain";
        continue;
      }
      const rev = checkHeaderRevision("TxnUpdate", node.addr, res.resp?.header, revBefore);
      if (res.resp?.succeeded) {
        noteRevision(rev, true);
        entry.staleRev = entry.modRev;
        entry.modRev = rev;
        entry.value = newVal;
        entry.hasLease = false;
        sdk.reachable("update_succeeded");
      } else {
        if (!entry.hasLease) {
          const failRange = res.resp?.responses?.[0]?.response_range;
          sdk.always("owned_cas_update_succeeds_when_current", false, {
            key: entry.key,
            expectedModRev: entry.modRev,
            headerRev: rev,
            actualCount: failRange?.kvs?.length ?? 0,
            actualModRev: toNum(failRange?.kvs?.[0]?.mod_revision),
          });
        }
        entry.state = "uncertain";
      }
    } else if (action === "owned_delete") {
      const entry = sdk.drawChoice(ownedKeys);
      if (entry.state !== "present" && entry.state !== "deleted") {
        continue;
      }
      const useCas = entry.modRev > 0 && sdk.drawBool(0.65);
      const wasPresent = entry.state === "present" && !entry.hasLease;
      const wasDeleted = entry.state === "deleted";
      const revBefore = maxCommittedRev;
      const req = useCas
        ? buildCasDeleteTxn(entry.key, entry.modRev)
        : buildUnconditionalDeleteTxn(entry.key);
      const res = await unaryCall<any>(node.kv, "Txn", req);
      if (!res.ok) {
        checkRpcError("TxnDelete", node.addr, res.err);
        entry.state = "uncertain";
        continue;
      }
      const rev = checkHeaderRevision("TxnDelete", node.addr, res.resp?.header, revBefore);
      if (res.resp?.succeeded) {
        noteRevision(rev, true);
        if (wasDeleted && useCas) {
          sdk.always("cas_delete_rejects_already_deleted_key", false, {
            key: entry.key,
            attemptedModRev: entry.modRev,
            headerRev: rev,
            node: node.addr,
          });
        }
        const delResp = res.resp?.responses?.find((r: any) => r?.response_delete_range)
          ?.response_delete_range;
        if (wasPresent && delResp) {
          const deletedCount = toNum(delResp.deleted);
          sdk.always("delete_response_deleted_count", deletedCount === 1, {
            key: entry.key,
            deletedCount,
            useCas,
            headerRev: rev,
          });
        }
        entry.staleRev = entry.modRev;
        entry.modRev = rev;
        entry.state = "deleted";
        entry.value = "";
        entry.hasLease = false;
        sdk.reachable("delete_succeeded");
      } else {
        if (wasDeleted && useCas) {
          sdk.always("cas_delete_rejects_already_deleted_key", true);
          const failRange = res.resp?.responses?.[0]?.response_range;
          const failKvs = failRange?.kvs ?? [];
          sdk.always("failed_delete_on_deleted_key_has_no_kv", failKvs.length === 0, {
            key: entry.key,
            returnedKvs: failKvs.length,
            headerRev: rev,
          });
        }
      }
    } else if (action === "owned_stale_cas") {
      const entry = sdk.drawChoice(ownedKeys);
      if (entry.state === "uncertain") {
        continue;
      }
      const candidates: number[] = [];
      if (entry.staleRev > 0 && !(entry.state === "present" && entry.staleRev === entry.modRev)) {
        candidates.push(entry.staleRev);
      }
      if (entry.state === "deleted" && entry.modRev > 0) {
        candidates.push(entry.modRev);
      }
      if (candidates.length === 0) {
        continue;
      }
      const candidateRev = sdk.drawChoice(candidates);
      const newVal = nextValue(`stale${workerId}`);
      const res = await unaryCall<any>(
        node.kv,
        "Txn",
        buildUpdateTxn(entry.key, candidateRev, newVal, 0)
      );
      if (!res.ok) {
        checkRpcError("TxnStaleUpdate", node.addr, res.err);
        entry.state = "uncertain";
        continue;
      }
      const rev = checkHeaderRevision("TxnStaleUpdate", node.addr, res.resp?.header);
      if (res.resp?.succeeded) {
        noteRevision(rev, true);
        sdk.always("cas_update_rejects_stale_or_deleted_revision", false, {
          key: entry.key,
          keyState: entry.state,
          attemptedModRev: candidateRev,
          currentModRev: entry.modRev,
          newRev: rev,
          node: node.addr,
        });
        entry.state = "uncertain";
      } else {
        sdk.always("cas_update_rejects_stale_or_deleted_revision", true);
        sdk.reachable("stale_cas_rejected");
      }
    } else if (action === "shared_txn") {
      const key = sdk.drawChoice(SHARED_KEYS);
      const gres = await unaryCall<any>(node.kv, "Range", { key: Buffer.from(key) });
      if (!gres.ok) {
        checkRpcError("SharedGet", node.addr, gres.err);
        continue;
      }
      const grev = checkHeaderRevision("SharedGet", node.addr, gres.resp?.header);
      const kvs = gres.resp?.kvs ?? [];
      if (kvs.length === 0) {
        const val = nextValue(`sh${workerId}`);
        const cres = await unaryCall<any>(node.kv, "Txn", buildCreateTxn(key, val, 0));
        if (!cres.ok) {
          checkRpcError("SharedCreate", node.addr, cres.err);
          continue;
        }
        const crev = checkHeaderRevision("SharedCreate", node.addr, cres.resp?.header, grev);
        if (cres.resp?.succeeded) {
          noteRevision(crev, true);
          sdk.reachable("shared_create_ok");
        }
      } else {
        checkKvMetadata("SharedGet", node.addr, kvs[0], grev);
        const modRev = toNum(kvs[0].mod_revision);
        if (sdk.drawBool(0.65)) {
          const val = nextValue(`shu${workerId}`);
          const ures = await unaryCall<any>(node.kv, "Txn", buildUpdateTxn(key, modRev, val, 0));
          if (!ures.ok) {
            checkRpcError("SharedUpdate", node.addr, ures.err);
            continue;
          }
          const urev = checkHeaderRevision("SharedUpdate", node.addr, ures.resp?.header, grev);
          if (ures.resp?.succeeded) {
            noteRevision(urev, true);
            sdk.reachable("shared_update_ok");
          }
        } else {
          const dres = await unaryCall<any>(node.kv, "Txn", buildCasDeleteTxn(key, modRev));
          if (!dres.ok) {
            checkRpcError("SharedDelete", node.addr, dres.err);
            continue;
          }
          const drev = checkHeaderRevision("SharedDelete", node.addr, dres.resp?.header, grev);
          if (dres.resp?.succeeded) {
            noteRevision(drev, true);
            sdk.reachable("shared_delete_ok");
          }
        }
      }
    } else if (action === "prefix_list") {
      const prefix = sdk.drawChoice([...NAMESPACES, "/registry/pods/", "/registry/shared/"]);
      const keysOnly = sdk.drawBool(0.35);
      const countOnly = !keysOnly && sdk.drawBool(0.2);
      const revBefore = maxCommittedRev;
      const res = await unaryCall<any>(node.kv, "Range", {
        key: Buffer.from(prefix),
        range_end: prefixRangeEnd(prefix),
        keys_only: keysOnly,
        count_only: countOnly,
      });
      if (!res.ok) {
        // revision=0 list must NOT return ErrCompacted or ErrFutureRev
        checkRpcError("RangePrefixList", node.addr, res.err, { allowRevisionErrors: false });
        continue;
      }
      const rev = checkHeaderRevision("RangePrefixList", node.addr, res.resp?.header, revBefore);
      if (countOnly) {
        sdk.reachable("range_count_only_ok");
        continue;
      }
      const kvs = res.resp?.kvs ?? [];
      let prevKey = "";
      for (const kv of kvs) {
        checkKvMetadata("RangePrefixList", node.addr, kv, rev);
        const k = bufToStr(kv.key);
        sdk.always("range_prefix_match", k.startsWith(prefix), {
          prefix,
          returnedKey: k,
          keysOnly,
          node: node.addr,
        });
        if (keysOnly) {
          sdk.always("range_keys_only_empty_value", bufToStr(kv.value).length === 0, {
            key: k,
            valLen: bufToStr(kv.value).length,
          });
        }
        if (prevKey.length > 0) {
          sdk.always("range_keys_strictly_sorted", k > prevKey, {
            prefix,
            prevKey,
            key: k,
          });
        }
        prevKey = k;
      }
      sdk.reachable(keysOnly ? "range_list_keys_only_ok" : "range_list_ok");
    } else if (action === "paginated_list") {
      const prefix = "/registry/pods/";
      const limit = sdk.drawInt(1, 3);
      const revBefore = maxCommittedRev;
      const page1 = await unaryCall<any>(node.kv, "Range", {
        key: Buffer.from(prefix),
        range_end: prefixRangeEnd(prefix),
        limit: String(limit),
      });
      if (!page1.ok) {
        checkRpcError("PaginatedListPage1", node.addr, page1.err, { allowRevisionErrors: false });
        continue;
      }
      const p1Rev = checkHeaderRevision("PaginatedListPage1", node.addr, page1.resp?.header, revBefore);
      const p1Kvs = page1.resp?.kvs ?? [];
      sdk.always("range_limit_respected", p1Kvs.length <= limit, {
        limit,
        got: p1Kvs.length,
      });

      const seen = new Set<string>();
      let lastKey = "";
      for (const kv of p1Kvs) {
        checkKvMetadata("PaginatedListPage1", node.addr, kv, p1Rev);
        const k = bufToStr(kv.key);
        seen.add(k);
        lastKey = k;
      }

      if (page1.resp?.more && lastKey.length > 0) {
        sdk.reachable("paginated_list_more");
        // Standard inclusive continuation token probe (no trailing \x00 must include lastKey)
        if (sdk.drawBool(0.2)) {
          const incRes = await unaryCall<any>(node.kv, "Range", {
            key: Buffer.from(lastKey),
            range_end: prefixRangeEnd(prefix),
            limit: String(limit),
            revision: String(p1Rev),
          });
          if (incRes.ok) {
            const incKeys = (incRes.resp?.kvs ?? []).map((kv: any) => bufToStr(kv.key));
            sdk.always("range_inclusive_start_key", incKeys[0] === lastKey, {
              startKey: lastKey,
              firstReturned: incKeys[0] ?? "",
              pinnedRev: p1Rev,
              node: node.addr,
            });
          } else {
            checkRpcError("PaginatedListInclusive", node.addr, incRes.err, {
              allowRevisionErrors: true,
            });
          }
        }

        let cursor = lastKey + "\x00";
        let completedPagination = false;
        for (let pageIdx = 2; pageIdx <= 12; pageIdx++) {
          const nextRes = await unaryCall<any>(node.kv, "Range", {
            key: Buffer.from(cursor),
            range_end: prefixRangeEnd(prefix),
            limit: String(limit),
            revision: String(p1Rev),
          });
          if (!nextRes.ok) {
            checkRpcError("PaginatedListNext", node.addr, nextRes.err, {
              allowRevisionErrors: true,
            });
            break;
          }
          const nextKvs = nextRes.resp?.kvs ?? [];
          sdk.always("range_limit_respected", nextKvs.length <= limit, {
            limit,
            got: nextKvs.length,
            pageIdx,
          });
          for (const kv of nextKvs) {
            const k = bufToStr(kv.key);
            const modRev = toNum(kv.mod_revision);
            sdk.always("paginated_list_no_duplicates", !seen.has(k), {
              key: k,
              pageIdx,
              pinnedRev: p1Rev,
            });
            sdk.always("paginated_list_within_pinned_rev", modRev <= p1Rev, {
              key: k,
              modRev,
              pinnedRev: p1Rev,
            });
            seen.add(k);
            lastKey = k;
          }
          if (!nextRes.resp?.more || nextKvs.length === 0) {
            completedPagination = !nextRes.resp?.more;
            break;
          }
          cursor = lastKey + "\x00";
        }

        if (completedPagination) {
          for (const owned of ownedKeys) {
            if (
              owned.key.startsWith(prefix) &&
              owned.state === "present" &&
              !owned.hasLease &&
              owned.createRev > 0 &&
              owned.createRev <= revBefore
            ) {
              sdk.always("paginated_list_includes_preexisting_keys", seen.has(owned.key), {
                missingKey: owned.key,
                createRev: owned.createRev,
                revBefore,
                p1Rev,
                seenCount: seen.size,
              });
            }
          }
        }
      }
    } else if (action === "historical_range") {
      if (maxCommittedRev <= earliestObservedRev + 2) {
        continue;
      }
      const histRev = sdk.drawInt(
        Math.max(1, maxCommittedRev - 8),
        Math.max(1, maxCommittedRev - 1)
      );
      const prefix = sdk.drawChoice(NAMESPACES);
      const revBefore = maxCommittedRev;
      const res = await unaryCall<any>(node.kv, "Range", {
        key: Buffer.from(prefix),
        range_end: prefixRangeEnd(prefix),
        revision: String(histRev),
      });
      if (!res.ok) {
        checkRpcError("HistoricalRange", node.addr, res.err, { allowRevisionErrors: true });
        continue;
      }
      const hdrRev = checkHeaderRevision("HistoricalRange", node.addr, res.resp?.header);
      sdk.alwaysGte("historical_range_header_is_current_rev", hdrRev, revBefore, {
        requestedRev: histRev,
        headerRev: hdrRev,
        knownCurrentRev: revBefore,
        node: node.addr,
      });
      for (const kv of res.resp?.kvs ?? []) {
        const modRev = toNum(kv.mod_revision);
        sdk.always("historical_range_respects_rev_bound", modRev <= histRev, {
          key: bufToStr(kv.key),
          modRev,
          requestedRev: histRev,
        });
      }
      sdk.reachable("historical_range_ok");
    } else if (action === "compact") {
      if (maxCommittedRev < 15) {
        continue;
      }
      const targetRev = Math.max(1, maxCommittedRev - sdk.drawInt(6, 12));
      const res = await unaryCall<any>(node.kv, "Compact", {
        revision: String(targetRev),
        physical: false,
      });
      if (!res.ok) {
        checkRpcError("Compact", node.addr, res.err, { allowRevisionErrors: true });
        continue;
      }
      checkHeaderRevision("Compact", node.addr, res.resp?.header);
      if (targetRev > lastCompactRev) {
        lastCompactRev = targetRev;
      }
      sdk.reachable("compact_ok");
    }

    await sleep(sdk.drawInt(5, 25));
  }
}

async function watchWorker(watcherIdx: number): Promise<void> {
  if (!features.watch_stream) {
    return;
  }
  await sleep(100 + watcherIdx * 75);

  while (true) {
    const node = pickNode();
    const isQuietLivenessProbe = features.watch_liveness && sdk.drawBool(0.2);
    const prefix = isQuietLivenessProbe
      ? `/registry/quiet/w${watcherIdx}/`
      : sdk.drawChoice(["/registry/pods/", "/registry/shared/", ...NAMESPACES]);
    const startRev = isQuietLivenessProbe
      ? Math.max(1, maxCommittedRev + 1)
      : maxCommittedRev > 2 && sdk.drawBool(0.6)
        ? sdk.drawBoundaryInt(Math.max(1, maxCommittedRev - 5), maxCommittedRev, {
            outOfRangeValues: [-1, -5],
            outOfRangeProbability: 0.15,
          })
        : 0;
    const progressNotify = isQuietLivenessProbe || (features.watch_progress && sdk.drawBool(0.8));
    const prevKv = sdk.drawBool(0.7);

    let activeWatchId: number | null = null;
    let maxEventRev = 0;
    let maxProgressRev = 0;
    let progressCount = 0;
    let closed = false;
    let streamErrored = false;
    const cancelledIds = new Set<number>();

    const stream = node.watch.Watch();
    const donePromise = new Promise<void>((resolve) => {
      const finish = () => {
        if (!closed) {
          closed = true;
          resolve();
        }
      };

      stream.on("data", (resp: any) => {
        const wId = toNum(resp?.watch_id);
        const hdrRev = toNum(resp?.header?.revision);
        const created = Boolean(resp?.created);
        const canceled = Boolean(resp?.canceled);
        const events = resp?.events ?? [];

        if (created) {
          if (startRev < 0) {
            sdk.always("watch_rejects_negative_start_revision", canceled, {
              startRev,
              watchId: wId,
              canceled,
              cancelReason: String(resp?.cancel_reason ?? ""),
              node: node.addr,
            });
          }
          activeWatchId = wId;
          sdk.reachable("watch_created");
          if (canceled) {
            finish();
          }
          return;
        }

        if (canceled && cancelledIds.has(wId)) {
          sdk.always("watch_no_response_for_unknown_or_cancelled_id", false, {
            watchId: wId,
            cancelReason: String(resp?.cancel_reason ?? ""),
            node: node.addr,
          });
          return;
        }

        if (activeWatchId !== null) {
          sdk.always("watch_known_id", wId === activeWatchId || wId === -1, {
            gotWatchId: wId,
            activeWatchId,
            canceled,
            eventCount: events.length,
            node: node.addr,
          });
        }

        if (canceled) {
          cancelledIds.add(wId);
          sdk.reachable("watch_canceled");
          finish();
          return;
        }

        if (events.length === 0) {
          progressCount += 1;
          sdk.reachable("watch_progress_received");
          sdk.always("watch_progress_revision_positive", hdrRev > 0, {
            watchId: wId,
            headerRev: hdrRev,
            node: node.addr,
          });
          if (hdrRev > maxProgressRev) {
            maxProgressRev = hdrRev;
          }
          return;
        }

        sdk.reachable("watch_events_received");
        sdk.always("watch_event_header_revision_positive", hdrRev > 0, {
          watchId: wId,
          headerRev: hdrRev,
          node: node.addr,
        });
        for (const ev of events) {
          const kv = ev?.kv;
          if (!kv) continue;
          const modRev = toNum(kv.mod_revision);
          const createRev = toNum(kv.create_revision);
          const key = bufToStr(kv.key);

          const isDelete = ev.type === "DELETE" || ev.type === 1;
          const metaOk = isDelete ? modRev > 0 : modRev > 0 && createRev > 0 && modRev >= createRev;
          sdk.always("watch_kv_metadata_valid", metaOk, {
            key,
            createRev,
            modRev,
            evType: ev.type,
            node: node.addr,
          });

          if (startRev > 0) {
            sdk.always("watch_respects_start_revision", modRev >= startRev, {
              key,
              modRev,
              startRev,
              node: node.addr,
            });
          }

          if (maxEventRev > 0) {
            sdk.always("watch_events_monotonic", modRev >= maxEventRev, {
              key,
              modRev,
              prevMaxEventRev: maxEventRev,
              node: node.addr,
            });
          }

          if (maxProgressRev > 0) {
            sdk.always("watch_progress_barrier", modRev > maxProgressRev, {
              key,
              eventModRev: modRev,
              priorProgressRev: maxProgressRev,
              prefix,
              node: node.addr,
            });
          }

          if (modRev > maxEventRev) {
            maxEventRev = modRev;
          }
        }
      });

      stream.on("error", () => {
        streamErrored = true;
        finish();
      });
      stream.on("end", () => finish());
      stream.on("close", () => finish());
    });

    try {
      stream.write({
        create_request: {
          key: Buffer.from(prefix),
          range_end: prefixRangeEnd(prefix),
          start_revision: String(startRev),
          progress_notify: progressNotify,
          prev_kv: prevKv,
        },
      });
    } catch {
      closed = true;
    }

    if (isQuietLivenessProbe && !closed) {
      // Bounded liveness: an idle watch with progress_notify must emit a progress response within 1.8s
      await sdk.eventuallyWithin(
        "watch_idle_progress_liveness",
        1800,
        () => closed || streamErrored || progressCount > 0,
        { pollIntervalMs: 50, detail: { prefix, startRev, node: node.addr } }
      );
    } else {
      const lifetimeMs = sdk.drawInt(600, 2200);
      const stepMs = 250;
      let elapsed = 0;
      while (!closed && elapsed < lifetimeMs) {
        await sleep(stepMs);
        elapsed += stepMs;
        if (!closed && progressNotify && sdk.drawBool(0.5)) {
          try {
            stream.write({ progress_request: {} });
          } catch {
            break;
          }
        }
      }
    }

    if (!closed && activeWatchId !== null && sdk.drawBool(0.75)) {
      try {
        stream.write({ cancel_request: { watch_id: String(activeWatchId) } });
        // Occasionally test cancel idempotency with an unknown/duplicate watch ID
        if (sdk.drawBool(0.35)) {
          await sleep(20);
          stream.write({ cancel_request: { watch_id: String(activeWatchId + 9999) } });
        }
      } catch {
        // ignore
      }
      await sleep(50);
    }

    try {
      stream.cancel();
    } catch {
      // ignore
    }
    await Promise.race([donePromise, sleep(200)]);
    await sleep(sdk.drawInt(30, 120));
  }
}

await Promise.all([kvWorker(1), kvWorker(2), kvWorker(3), watchWorker(1), watchWorker(2)]);
