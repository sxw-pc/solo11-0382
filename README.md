# 快照祖先链保留与冻结裁决台

用 SQLite 离线复现快照登记、保留冻结、恢复资格三种独立存储业务。
每条命令读取一个 JSON 事件，`--db` 指向同一个数据库。事件 ID 幂等，
但同 ID 变更正文会拒绝。所有决定及证据都保存在 SQLite。

```bash
python -m snapshot_chain snapshot --fixture fixtures/snapshot-normal.json --db demo.sqlite
python -m snapshot_chain hold --fixture fixtures/hold-normal.json --db demo.sqlite
python -m snapshot_chain restore --fixture fixtures/restore-normal.json --db demo.sqlite
python -m unittest discover -s tests -v
```

`snapshot` 会核对父节点存在、代际和采集时间；`hold` 的覆盖范围沿后代传播；
`policy` 记录保留期限；`delete` 同时考虑冻结、保留期限、活动克隆和后代；
`restore` 会沿祖先链检查缺口、删除状态、采集时间及校验摘要。
真实集群、CSI 驱动和外部云服务均不在首版范围。

后续可扩展：跨区域成本、密钥失效预警、格式转换、租户迁出、
多卷一致性点、异地副本差异验证、读取配额、灾备演练证据归档。

## Independent physical provider primitives

snapshot_chain.provider provides a separate SQLite-backed Provider with real immutable blob bytes, copy effects, deletion jobs, advisory cancellation requests, terminal worker receipts, and live reads. A delete job always names one immutable blob identity. A cancelled terminal job never executes later, but a mere cancel_requested flag is not a terminal cancellation. Provider effects commit independently of controller database transactions. bind_snapshot can register a logical snapshot checksum against current real bytes.

These are low-level operations, not a physical-hold controller. Existing hold/policy/delete commands retain their original logical metadata contract; they do not claim to cancel physical work or protect provider bytes. Tests use independent temporary controller/provider files and deliberately exercise native interleavings without supplying a freeze coordinator.

Run python -B -m unittest discover -s tests -v to validate both the original workflows and these primitives. No provider database, payload export, execution log or reference solution is stored in this source tree.

## Physical freeze admission (physical-hold / physical-read / physical-delete)

A logical `hold` row only records metadata. The physical contract makes "protected"
mean that the bytes covered along the snapshot ancestry really exist in a readable
blob that no still-executable provider delete job can hit.

- `physical-hold` with `action=prepare` registers the freeze as a **pending intent**
  and returns `pending`; it never reports protection at preparation time. Pending and
  accepted intents both block new deletion authorizations — the ordinary logical
  `delete` entry point includes them in its blockers, so callers that only know the
  legacy mode cannot bypass a freeze in flight.
- `action=continue` drives admission against the real provider, per covered node.
  Two fulfillment routes are supported, both preserving the same snapshot content:
  wait until every old delete job has a terminal `cancelled` receipt and keep the
  original blob identity, or `copy` to a fresh independent identity first so a later
  `applied` deletion of the old blob cannot touch the promised copy. Missing
  mappings, unreadable bytes, checksum mismatches or non-terminal cancellation leave
  the hold `pending`; a gap is never counted as protected.
- `action=query` re-reads the current provider state of every bound blob; the result
  reflects real readability and live prepared jobs, not a stored certificate.
- `physical-read` follows the actual protection binding and returns the real bytes
  (base64). If the bound bytes are gone or corrupted the read is rejected.
- `physical-delete` is the single gated entry point for physical deletion: it passes
  the same freeze/policy/reference/descendant checks as a logical delete, and only
  then hands the provider one fixed-blob `prepare_delete` job. The provider never
  reads the controller's holds table; deletes created directly by a provider
  administrator without control-plane approval are outside this contract.

Provider `copy`, cancellation and worker receipts remain independent durable actions
in the provider's own database and are never folded into a rollbackable controller
transaction. Restarts resume from real receipts: copy effects are idempotent by
effect id (no duplicate object), applied deletions are not falsely undone, and both
the original freeze version and every source-to-copy binding change are retained in
`physical_binding_history`.

New snapshots under an active or pending physical freeze are admitted only after
registering an initial data binding whose current bytes are readable and that no
executable old delete job can hit (waiting route or independent copy). The freeze
still covers the new node through its original logical ancestry; verified fresh
bindings keep the tree growing instead of locking it forever, and an unprotected
descendant is never accepted first for an asynchronous repair afterwards.

Pure logical mode is unchanged: snapshots, holds, policies and deletes without any
physical binding keep their metadata-only behavior, and no real cloud storage is
involved.
