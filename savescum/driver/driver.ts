import * as path from "node:path";
import { fileURLToPath } from "node:url";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import * as sdk from "@jakubsokolowski/savescum";
import {
  BASE_TRANSIENT_GRPC_CODES,
  BASE_TRANSIENT_PATTERNS,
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
  serviceNameFromAddr,
  shouldPostponeWatchLiveness,
  type OwnedKey,
} from "./oracle.ts";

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

async function checkRpcError(
  op: string,
  nodeAddr: string,
  err: any,
  opts: { allowRevisionErrors?: boolean } = {}
): Promise<void> {
  // Fast path: check base transient errors without hitting the HTTP fault bridge.
  const fastTransient = sdk.isScopedTransientError(err, {
    baseCodes: BASE_TRANSIENT_GRPC_CODES,
    basePatterns: BASE_TRANSIENT_PATTERNS,
    scoped: [
      {
        when: Boolean(opts.allowRevisionErrors),
        patterns: ["compacted", "future revision"],
      },
    ],
  });
  if (fastTransient) {
    return;
  }

  const fs = await sdk.faultState();
  const verdict = classifyRpcError(op, err, {
    allowRevisionErrors: opts.allowRevisionErrors,
    nodeService: serviceNameFromAddr(nodeAddr),
    faultState: fs,
  });
  if (verdict.kind === "transient" || verdict.kind === "postponed") {
    return;
  }

  sdk.always(
    "server_no_internal_error",
    false,
    {
      op,
      node: nodeAddr,
      code: verdict.code,
      error: verdict.message,
    },
    { signature: verdict.signature }
  );
}

let maxCommittedRev = 0;
let earliestObservedRev = 0;
let lastCompactRev = 0;
let kvOpSeq = 0;
let quiesceWrites = false;
let inFlightWrites = 0;

function nextKvOpId(client: string): string {
  kvOpSeq += 1;
  return `${client}-${kvOpSeq}`;
}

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

// Clean namespaces without SQL LIKE wildcards (`%`, `_`) so owned-key CAS, durability,
// and pagination invariants are isolated from SQL LIKE wildcard escaping bugs.
const OWNED_NAMESPACES = [
  "/registry/pods/default/",
  "/registry/pods/app-1/",
  "/registry/pods/ns-a/",
];

const SHARED_KEYS = [
  "/registry/shared/lock-a",
  "/registry/shared/lock-b",
  "/registry/shared/counter-1",
  "/registry/shared/counter-2",
];

// Dedicated prefix for SQL LIKE metacharacter & trailing-slash isolation probes.
const META_WILDCARD_PROBES: ReadonlyArray<{
  cleanPrefix: string;
  wildcardPrefix: string;
  leaf: string;
}> = [
  {
    cleanPrefix: "/registry/meta/app-1/",
    wildcardPrefix: "/registry/meta/app_1/",
    leaf: "probe-0",
  },
  {
    cleanPrefix: "/registry/meta/app-1/",
    wildcardPrefix: "/registry/meta/a%pp-1/",
    leaf: "probe-0",
  },
  {
    cleanPrefix: "/registry/meta/ns-a/",
    wildcardPrefix: "/registry/meta/ns_a/",
    leaf: "probe-0",
  },
  {
    cleanPrefix: "/registry/meta/ns-a/",
    wildcardPrefix: "/registry/meta/n%s-a/",
    leaf: "probe-0",
  },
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
    "metachar_isolation",
    "watch_stream",
    "watch_progress",
    "watch_liveness",
    "leases",
    "compaction",
    "post_heal_convergence",
  ],
  { minActive: 4, defaultProbability: 0.8 }
);

function pickNode(): NodeClients {
  return sdk.drawChoice(nodes);
}

let valSeq = 0;
function nextValue(tag: string): string {
  valSeq += 1;
  return `${tag}-v${valSeq}-${sdk.randomU32().toString(16)}`;
}

type KvAction =
  | "owned_create"
  | "owned_get"
  | "owned_update"
  | "owned_delete"
  | "owned_stale_cas"
  | "shared_txn"
  | "prefix_list"
  | "paginated_list"
  | "historical_range"
  | "metachar_probe"
  | "compact";

async function kvWorker(workerId: number): Promise<void> {
  const clientName = `kv${workerId}`;
  const opGuide = sdk.createOpGuide();
  const ownedKeys: OwnedKey[] = [];
  for (const ns of OWNED_NAMESPACES) {
    for (let j = 0; j < 2; j++) {
      ownedKeys.push(createOwnedKey(`${ns}w${workerId}-k${j}`));
    }
  }

  await sleep(workerId * 30);

  while (true) {
    while (quiesceWrites) {
      await sleep(25);
    }
    const node = pickNode();
    const weightedOps: Array<readonly [number, KvAction]> = [];
    if (features.owned_crud) {
      weightedOps.push(
        [14, "owned_create"],
        [14, "owned_get"],
        [12, "owned_update"],
        [10, "owned_delete"],
        [10, "owned_stale_cas"]
      );
    }
    if (features.shared_contention) {
      weightedOps.push([14, "shared_txn"]);
    }
    if (features.range_list_variants) {
      weightedOps.push([10, "prefix_list"]);
    }
    if (features.pagination) {
      weightedOps.push([8, "paginated_list"]);
    }
    if (features.historical_reads) {
      weightedOps.push([8, "historical_range"]);
    }
    if (features.metachar_isolation) {
      weightedOps.push([6, "metachar_probe"]);
    }
    if (features.compaction) {
      weightedOps.push([4, "compact"]);
    }
    if (weightedOps.length === 0) {
      weightedOps.push([10, "owned_create"], [10, "owned_get"]);
    }

    const availableOps = weightedOps.map(([, opName]) => opName);
    const action: KvAction =
      opGuide.nextOp(availableOps) ?? sdk.drawWeighted(sdk.applyOpWeights(weightedOps));
    sdk.explore("driver_op", action);
    sdk.op(action, { worker: clientName, node: node.addr });

    if (action === "owned_create") {
      const entry = sdk.drawChoice(ownedKeys);
      let leaseId = 0;
      if (features.leases && sdk.drawBool(0.25)) {
        const ttl = sdk.drawInt(1, 4);
        const lres = await unaryCall<any>(
          node.lease,
          "LeaseGrant",
          { TTL: String(ttl), ID: "0" },
          1000
        );
        if (lres.ok) {
          leaseId = toNum(lres.resp?.ID);
          sdk.reachable("lease_granted");
        } else {
          await checkRpcError("LeaseGrant", node.addr, lres.err);
        }
      }

      const val = nextValue(`w${workerId}`);
      const revBefore = maxCommittedRev;
      const res = await unaryCall<any>(node.kv, "Txn", buildCreateTxn(entry.key, val, leaseId));
      if (!res.ok) {
        await checkRpcError("TxnCreate", node.addr, res.err);
        recordTimedOutCreate(entry, val);
        continue;
      }

      const rev = checkHeaderRevision("TxnCreate", node.addr, res.resp?.header, revBefore);
      if (res.resp?.succeeded) {
        noteRevision(rev, true);
        if (entry.state === "present" && !entry.hasLease) {
          if (consumePendingDelete(entry)) {
            // Earlier timed-out delete committed before this create ran.
            sdk.always("cas_create_exclusive", true);
          } else {
            sdk.always("cas_create_exclusive", false, {
              key: entry.key,
              prevModRev: entry.modRev,
              newRev: rev,
              node: node.addr,
            });
          }
        } else {
          sdk.always("cas_create_exclusive", true);
        }

        entry.staleRev = entry.modRev || rev;
        entry.state = "present";
        entry.value = val;
        entry.modRev = rev;
        entry.createRev = rev;
        entry.hasLease = leaseId > 0;
        pruneSupersededPendingOps(entry, rev);
        sdk.reachable("create_succeeded");

        if (!entry.hasLease) {
          const readNode = pickNode();
          const gres = await unaryCall<any>(readNode.kv, "Range", { key: Buffer.from(entry.key) });
          if (gres.ok) {
            const grev = checkHeaderRevision("GetAfterCreate", readNode.addr, gres.resp?.header, rev);
            const kvs = gres.resp?.kvs ?? [];
            if (kvs.length === 0 && entry.pendingUnconditionalDeletes > 0) {
              // Delayed unconditional delete committed between TxnCreate and GetAfterCreate.
              consumePendingDelete(entry);
              entry.state = "deleted";
              entry.value = "";
              entry.hasLease = false;
            } else {
              sdk.always("create_write_durable_readable", kvs.length === 1, {
                key: entry.key,
                createRev: rev,
                readHeaderRev: grev,
                foundCount: kvs.length,
                writeNode: node.addr,
                readNode: readNode.addr,
              });
            }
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
            await checkRpcError("GetAfterCreate", readNode.addr, gres.err);
          }
        }
      } else {
        sdk.reachable("create_rejected_exists");
      }
    } else if (action === "owned_get") {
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
        await checkRpcError("RangeGet", node.addr, res.err);
        continue;
      }
      const rev = checkHeaderRevision("RangeGet", node.addr, res.resp?.header, revBefore);
      const kvs = res.resp?.kvs ?? [];

      if (countOnly) {
        const count = toNum(res.resp?.count);
        if (entry.state === "present" && !entry.hasLease) {
          if (count === 0 && consumePendingDelete(entry)) {
            entry.state = "deleted";
            entry.value = "";
            entry.hasLease = false;
          } else {
            sdk.always("count_only_matches_present_key", count === 1, {
              key: entry.key,
              count,
              expectedModRev: entry.modRev,
            });
          }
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
            node: node.addr,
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
          const gotModRev = toNum(kvs[0].mod_revision);
          const gotCreateRev = toNum(kvs[0].create_revision);
          const gotHasLease = toNum(kvs[0].lease) > 0;
          if (entry.state === "present" && !entry.hasLease) {
            if (gotVal === entry.value) {
              sdk.always("owned_get_value_consistent", true, {
                key: entry.key,
                expected: entry.value,
                got: gotVal,
                modRev: gotModRev,
                expectedModRev: entry.modRev,
              });
            } else if (consumePendingUpdate(entry, gotVal, gotModRev)) {
              // Delayed in-flight CAS update from an earlier timed-out RPC committed after an intermediate read.
              entry.staleRev = entry.modRev;
              entry.value = gotVal;
              entry.modRev = gotModRev;
              entry.createRev = gotCreateRev;
              entry.hasLease = gotHasLease;
              pruneSupersededPendingOps(entry, gotModRev);
            } else if (hasPendingDeleteForCurrentRev(entry) && entry.pendingCreateValues.has(gotVal)) {
              // Delayed delete committed followed by a delayed create.
              consumePendingDelete(entry);
              entry.pendingCreateValues.delete(gotVal);
              entry.staleRev = entry.modRev;
              entry.value = gotVal;
              entry.modRev = gotModRev;
              entry.createRev = gotCreateRev;
              entry.hasLease = gotHasLease;
              pruneSupersededPendingOps(entry, gotModRev);
            } else {
              sdk.always("owned_get_value_consistent", false, {
                key: entry.key,
                expected: entry.value,
                got: gotVal,
                modRev: gotModRev,
                expectedModRev: entry.modRev,
              });
            }
          } else if (
            (entry.state === "absent" || entry.state === "deleted") &&
            entry.pendingCreateValues.has(gotVal)
          ) {
            // Delayed in-flight create from an earlier timed-out RPC committed after an intermediate empty read.
            entry.pendingCreateValues.delete(gotVal);
            entry.state = "present";
            entry.value = gotVal;
            entry.modRev = gotModRev;
            entry.createRev = gotCreateRev;
            entry.hasLease = gotHasLease;
            pruneSupersededPendingOps(entry, gotModRev);
          } else if (entry.state === "absent" || entry.state === "deleted") {
            sdk.always("deleted_or_absent_key_not_resurrected", false, {
              key: entry.key,
              expectedState: entry.state,
              gotModRev,
              gotVal,
            });
          }
          if (entry.state === "uncertain") {
            entry.pendingCreateValues.delete(gotVal);
            entry.state = "present";
            entry.value = gotVal;
            entry.modRev = gotModRev;
            entry.createRev = gotCreateRev;
            entry.hasLease = gotHasLease;
            pruneSupersededPendingOps(entry, gotModRev);
          }
        }
      } else if (kvs.length === 0) {
        if (entry.state === "present" && !entry.hasLease) {
          if (consumePendingDelete(entry)) {
            sdk.always("durable_key_not_lost", true);
            entry.state = "deleted";
            entry.value = "";
            entry.hasLease = false;
          } else {
            sdk.always("durable_key_not_lost", false, {
              key: entry.key,
              expectedModRev: entry.modRev,
              readHeaderRev: rev,
              node: node.addr,
            });
          }
        } else {
          sdk.always("durable_key_not_lost", true);
        }
        if (entry.state === "uncertain" || entry.hasLease) {
          if (entry.state === "uncertain") {
            consumePendingDelete(entry);
          }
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
      const expectedModRev = entry.modRev;
      const revBefore = maxCommittedRev;
      const res = await unaryCall<any>(
        node.kv,
        "Txn",
        buildUpdateTxn(entry.key, expectedModRev, newVal, 0)
      );
      if (!res.ok) {
        await checkRpcError("TxnUpdate", node.addr, res.err);
        recordTimedOutUpdate(entry, expectedModRev, newVal);
        continue;
      }
      const rev = checkHeaderRevision("TxnUpdate", node.addr, res.resp?.header, revBefore);
      if (res.resp?.succeeded) {
        noteRevision(rev, true);
        entry.staleRev = entry.modRev;
        entry.modRev = rev;
        entry.value = newVal;
        entry.hasLease = false;
        pruneSupersededPendingOps(entry, rev);
        sdk.reachable("update_succeeded");
      } else {
        if (!entry.hasLease) {
          const failRange = res.resp?.responses?.[0]?.response_range;
          const failKvs = failRange?.kvs ?? [];
          const actualCount = failKvs.length;
          const actualModRev = toNum(failKvs[0]?.mod_revision);
          const actualVal = actualCount > 0 ? bufToStr(failKvs[0]?.value) : "";
          if (actualCount === 0 && consumePendingDelete(entry)) {
            entry.state = "deleted";
            entry.value = "";
            entry.hasLease = false;
          } else if (actualCount === 1 && consumePendingUpdate(entry, actualVal, actualModRev)) {
            entry.staleRev = entry.modRev;
            entry.value = actualVal;
            entry.modRev = actualModRev;
            entry.createRev = toNum(failKvs[0]?.create_revision);
            entry.hasLease = toNum(failKvs[0]?.lease) > 0;
            pruneSupersededPendingOps(entry, actualModRev);
          } else {
            sdk.always("owned_cas_update_succeeds_when_current", false, {
              key: entry.key,
              expectedModRev: entry.modRev,
              headerRev: rev,
              actualCount,
              actualModRev,
            });
            entry.state = "uncertain";
          }
        } else {
          entry.state = "uncertain";
        }
      }
    } else if (action === "owned_delete") {
      const entry = sdk.drawChoice(ownedKeys);
      if (entry.state !== "present" && entry.state !== "deleted") {
        continue;
      }
      const useCas = entry.modRev > 0 && sdk.drawBool(0.65);
      const casModRev = useCas ? entry.modRev : null;
      const wasPresent = entry.state === "present" && !entry.hasLease;
      const wasDeleted = entry.state === "deleted";
      const revBefore = maxCommittedRev;
      const req = useCas
        ? buildCasDeleteTxn(entry.key, entry.modRev)
        : buildUnconditionalDeleteTxn(entry.key);
      const res = await unaryCall<any>(node.kv, "Txn", req);
      if (!res.ok) {
        await checkRpcError("TxnDelete", node.addr, res.err);
        recordTimedOutDelete(entry, casModRev);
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
          if (!reconcileDeleteCountZero(entry, useCas, deletedCount)) {
            sdk.always("delete_response_deleted_count", deletedCount === 1, {
              key: entry.key,
              deletedCount,
              useCas,
              headerRev: rev,
            });
          }
        }
        entry.staleRev = entry.modRev;
        entry.modRev = rev;
        entry.state = "deleted";
        entry.value = "";
        entry.hasLease = false;
        pruneSupersededPendingOps(entry, rev);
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
        } else if (wasPresent && useCas) {
          const failRange = res.resp?.responses?.[0]?.response_range;
          const failKvs = failRange?.kvs ?? [];
          if (failKvs.length === 0 && consumePendingDelete(entry)) {
            entry.state = "deleted";
            entry.value = "";
            entry.hasLease = false;
          } else {
            entry.state = "uncertain";
          }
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
        await checkRpcError("TxnStaleUpdate", node.addr, res.err);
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
      inFlightWrites += 1;
      try {
      const key = sdk.drawChoice(SHARED_KEYS);
      const getOpId = nextKvOpId(clientName);
      sdk.kvInvoke(clientName, getOpId, "get", key);
      const gres = await unaryCall<any>(node.kv, "Range", { key: Buffer.from(key) });
      if (!gres.ok) {
        sdk.kvComplete(clientName, getOpId, "fail");
        await checkRpcError("SharedGet", node.addr, gres.err);
        continue;
      }
      const grev = checkHeaderRevision("SharedGet", node.addr, gres.resp?.header);
      const kvs = gres.resp?.kvs ?? [];
      if (kvs.length === 0) {
        sdk.kvComplete(clientName, getOpId, "not_found");
        const val = nextValue(`sh${workerId}`);
        const createOpId = nextKvOpId(clientName);
        sdk.kvInvoke(clientName, createOpId, "cas", key, val, null);
        const cres = await unaryCall<any>(node.kv, "Txn", buildCreateTxn(key, val, 0));
        if (!cres.ok) {
          sdk.kvComplete(clientName, createOpId, "info");
          await checkRpcError("SharedCreate", node.addr, cres.err);
          continue;
        }
        const crev = checkHeaderRevision("SharedCreate", node.addr, cres.resp?.header, grev);
        if (cres.resp?.succeeded) {
          sdk.kvComplete(clientName, createOpId, "ok", { swapped: true });
          noteRevision(crev, true);
          sdk.reachable("shared_create_ok");
        } else {
          sdk.kvComplete(clientName, createOpId, "false", { swapped: false });
        }
      } else {
        checkKvMetadata("SharedGet", node.addr, kvs[0], grev);
        const prevVal = bufToStr(kvs[0].value);
        sdk.kvComplete(clientName, getOpId, "ok", { found: true, value: prevVal });
        const modRev = toNum(kvs[0].mod_revision);
        if (sdk.drawBool(0.65)) {
          const val = nextValue(`shu${workerId}`);
          const updOpId = nextKvOpId(clientName);
          sdk.kvInvoke(clientName, updOpId, "cas", key, val, prevVal);
          const ures = await unaryCall<any>(node.kv, "Txn", buildUpdateTxn(key, modRev, val, 0));
          if (!ures.ok) {
            sdk.kvComplete(clientName, updOpId, "info");
            await checkRpcError("SharedUpdate", node.addr, ures.err);
            continue;
          }
          const urev = checkHeaderRevision("SharedUpdate", node.addr, ures.resp?.header, grev);
          if (ures.resp?.succeeded) {
            sdk.kvComplete(clientName, updOpId, "ok", { swapped: true });
            noteRevision(urev, true);
            sdk.reachable("shared_update_ok");
          } else {
            sdk.kvComplete(clientName, updOpId, "false", { swapped: false });
          }
        } else {
          const delOpId = nextKvOpId(clientName);
          sdk.kvInvoke(clientName, delOpId, "delete", key);
          const dres = await unaryCall<any>(node.kv, "Txn", buildCasDeleteTxn(key, modRev));
          if (!dres.ok) {
            sdk.kvComplete(clientName, delOpId, "info");
            await checkRpcError("SharedDelete", node.addr, dres.err);
            continue;
          }
          const drev = checkHeaderRevision("SharedDelete", node.addr, dres.resp?.header, grev);
          if (dres.resp?.succeeded) {
            sdk.kvComplete(clientName, delOpId, "ok");
            noteRevision(drev, true);
            sdk.reachable("shared_delete_ok");
          } else {
            sdk.kvComplete(clientName, delOpId, "fail");
          }
        }
      }
      } finally {
        inFlightWrites -= 1;
      }
    } else if (action === "metachar_probe") {
      // Isolated SQL LIKE wildcard & trailing-slash probes under /registry/meta/.
      const probe = sdk.drawChoice(META_WILDCARD_PROBES);
      const cleanKey = `${probe.cleanPrefix}${probe.leaf}`;
      const wildcardKey = `${probe.wildcardPrefix}${probe.leaf}`;

      // Ensure the clean key exists (idempotent create)
      const cres = await unaryCall<any>(
        node.kv,
        "Txn",
        buildCreateTxn(cleanKey, nextValue(`meta${workerId}`), 0)
      );
      if (!cres.ok) {
        await checkRpcError("MetaProbeCreate", node.addr, cres.err);
        continue;
      }
      const crev = checkHeaderRevision("MetaProbeCreate", node.addr, cres.resp?.header);
      if (cres.resp?.succeeded) {
        noteRevision(crev, true);
      }

      // 1. Exact GET on wildcard key must never return cleanKey
      const mres = await unaryCall<any>(node.kv, "Range", { key: Buffer.from(wildcardKey) });
      if (mres.ok) {
        const mrev = checkHeaderRevision("MetaProbeExactGet", node.addr, mres.resp?.header);
        for (const kv of mres.resp?.kvs ?? []) {
          checkKvMetadata("MetaProbeExactGet", node.addr, kv, mrev);
          const gotKey = bufToStr(kv.key);
          sdk.always(
            "range_get_exact_key",
            gotKey === wildcardKey,
            { requested: wildcardKey, got: gotKey, node: node.addr },
            gotKey === wildcardKey
              ? undefined
              : { signature: classifyKeyMismatchSignature(wildcardKey, gotKey) }
          );
        }
      } else {
        await checkRpcError("MetaProbeExactGet", node.addr, mres.err);
      }

      // 2. Exact GET on trailing-slash prefix must never return child keys
      const slashRes = await unaryCall<any>(node.kv, "Range", {
        key: Buffer.from(probe.cleanPrefix),
      });
      if (slashRes.ok) {
        const srev = checkHeaderRevision("MetaProbeSlashGet", node.addr, slashRes.resp?.header);
        for (const kv of slashRes.resp?.kvs ?? []) {
          checkKvMetadata("MetaProbeSlashGet", node.addr, kv, srev);
          const gotKey = bufToStr(kv.key);
          sdk.always(
            "range_get_exact_key",
            gotKey === probe.cleanPrefix,
            { requested: probe.cleanPrefix, got: gotKey, node: node.addr },
            gotKey === probe.cleanPrefix
              ? undefined
              : { signature: classifyKeyMismatchSignature(probe.cleanPrefix, gotKey) }
          );
        }
      } else {
        await checkRpcError("MetaProbeSlashGet", node.addr, slashRes.err);
      }

      // 3. Prefix list on wildcardPrefix must only return keys starting with literal wildcardPrefix
      const lres = await unaryCall<any>(node.kv, "Range", {
        key: Buffer.from(probe.wildcardPrefix),
        range_end: prefixRangeEnd(probe.wildcardPrefix),
      });
      if (lres.ok) {
        checkHeaderRevision("MetaProbePrefixList", node.addr, lres.resp?.header);
        for (const kv of lres.resp?.kvs ?? []) {
          const gotKey = bufToStr(kv.key);
          sdk.always("range_prefix_match", gotKey.startsWith(probe.wildcardPrefix), {
            prefix: probe.wildcardPrefix,
            returnedKey: gotKey,
            keysOnly: false,
            node: node.addr,
          });
        }
      } else {
        await checkRpcError("MetaProbePrefixList", node.addr, lres.err);
      }

      // 4. Unconditional delete on absent wildcardKey must never delete cleanKey
      const dres = await unaryCall<any>(
        node.kv,
        "Txn",
        buildUnconditionalDeleteTxn(wildcardKey)
      );
      if (dres.ok) {
        const drev = checkHeaderRevision("MetaProbeDelete", node.addr, dres.resp?.header);
        if (dres.resp?.succeeded) {
          noteRevision(drev, true);
        }
        const verifyRes = await unaryCall<any>(node.kv, "Range", {
          key: Buffer.from(cleanKey),
        });
        if (verifyRes.ok) {
          const found = (verifyRes.resp?.kvs ?? []).length === 1;
          sdk.always("metachar_delete_isolation", found, {
            deletedWildcardKey: wildcardKey,
            protectedCleanKey: cleanKey,
            node: node.addr,
          });
        } else {
          await checkRpcError("MetaProbeVerify", node.addr, verifyRes.err);
        }
      } else {
        await checkRpcError("MetaProbeDelete", node.addr, dres.err);
      }
      sdk.reachable("metachar_probe_ok");
    } else if (action === "prefix_list") {
      const prefix = sdk.drawChoice([...OWNED_NAMESPACES, "/registry/pods/", "/registry/shared/"]);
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
        await checkRpcError("RangePrefixList", node.addr, res.err, { allowRevisionErrors: false });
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
        await checkRpcError("PaginatedListPage1", node.addr, page1.err, {
          allowRevisionErrors: false,
        });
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
            await checkRpcError("PaginatedListInclusive", node.addr, incRes.err, {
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
            await checkRpcError("PaginatedListNext", node.addr, nextRes.err, {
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
              !hasPendingDeleteForCurrentRev(owned) &&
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
      const prefix = sdk.drawChoice(OWNED_NAMESPACES);
      const revBefore = maxCommittedRev;
      const res = await unaryCall<any>(node.kv, "Range", {
        key: Buffer.from(prefix),
        range_end: prefixRangeEnd(prefix),
        revision: String(histRev),
      });
      if (!res.ok) {
        await checkRpcError("HistoricalRange", node.addr, res.err, { allowRevisionErrors: true });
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
        await checkRpcError("Compact", node.addr, res.err, { allowRevisionErrors: true });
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
    while (quiesceWrites) {
      await sleep(25);
    }
    const node = pickNode();
    const isQuietLivenessProbe = features.watch_liveness && sdk.drawBool(0.2);
    const prefix = isQuietLivenessProbe
      ? `/registry/quiet/w${watcherIdx}/`
      : sdk.drawChoice(["/registry/pods/", "/registry/shared/", ...OWNED_NAMESPACES]);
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

    sdk.op(
      isQuietLivenessProbe
        ? "watch_idle_liveness"
        : startRev < 0
          ? "watch_create_negative"
          : "watch_create",
      { watcher: watcherIdx, node: node.addr, startRev }
    );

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
      // of watch creation unless a disruptive fault affected the watched node or Postgres during the window.
      // Poll faultState on every 50ms tick so short kills/restarts (e.g. 90-108ms) cannot slip between polls.
      const probeStartMs = performance.now();
      let createdAtMs: number | null = activeWatchId !== null ? probeStartMs : null;
      const timeoutMs = 1800;
      let attempts = 0;
      let satisfied = false;
      let faultObservedDuringWindow = false;
      while (true) {
        const now = performance.now();
        if (createdAtMs === null && activeWatchId !== null) {
          createdAtMs = now;
        }
        const deadlineStartMs = createdAtMs ?? probeStartMs;
        if (now - deadlineStartMs >= timeoutMs) {
          break;
        }
        attempts += 1;
        if (closed || streamErrored || progressCount > 0) {
          satisfied = true;
          break;
        }
        if (!faultObservedDuringWindow) {
          const fs = await sdk.faultState();
          if (shouldPostponeWatchLiveness(node.addr, fs).postpone) {
            faultObservedDuringWindow = true;
          }
        }
        await sleep(50);
      }
      if (satisfied) {
        if (progressCount > 0) {
          sdk.always("watch_idle_progress_liveness", true);
        }
      } else if (!faultObservedDuringWindow) {
        const fs = await sdk.faultState();
        const decision = shouldPostponeWatchLiveness(node.addr, fs);
        if (!decision.postpone) {
          sdk.always("watch_idle_progress_liveness", false, {
            prefix,
            startRev,
            node: node.addr,
            timeoutMs,
            elapsedMs: Math.round(performance.now() - (createdAtMs ?? probeStartMs)),
            created: createdAtMs !== null,
            attempts,
          });
        }
      }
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
          sdk.op("watch_cancel_unknown", { watcher: watcherIdx, node: node.addr });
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

async function convergenceWorker(): Promise<void> {
  if (!features.post_heal_convergence || nodes.length < 2) {
    return;
  }
  await sleep(3200);

  while (true) {
    quiesceWrites = true;
    try {
      const waitDeadline = Date.now() + 600;
      while (inFlightWrites > 0 && Date.now() < waitDeadline) {
        await sleep(20);
      }
      if (inFlightWrites === 0) {
        await sdk.afterHealInvariant(
          "replicas_converged",
          async () => {
            const prefix = "/registry/shared/";
            const res = await sdk.checkConvergence(
              nodes.map((node) => ({
                replica: node.addr,
                probe: async () => {
                  const r = await unaryCall<any>(
                    node.kv,
                    "Range",
                    {
                      key: Buffer.from(prefix),
                      range_end: prefixRangeEnd(prefix),
                    },
                    1000
                  );
                  if (!r.ok) return null;
                  return (r.resp?.kvs ?? []).map((kv: any) => ({
                    key: bufToStr(kv.key),
                    value: bufToStr(kv.value),
                    modRev: toNum(kv.mod_revision),
                    createRev: toNum(kv.create_revision),
                  }));
                },
              })),
              { minAvailable: 2, timeoutMs: 2000, pollMs: 150 }
            );
            if (res.inconclusive) {
              return true;
            }
            if (res.converged) {
              sdk.reachable("post_heal_convergence_ok");
            }
            return res.converged;
          },
          { settleMs: 400 }
        );
      }
    } finally {
      quiesceWrites = false;
    }
    await sleep(sdk.drawInt(3000, 5000));
  }
}

await Promise.all([
  kvWorker(1),
  kvWorker(2),
  kvWorker(3),
  watchWorker(1),
  watchWorker(2),
  convergenceWorker(),
]);
