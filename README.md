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

These are low-level operations, not a physical-hold controller. Existing hold/policy/delete commands retain their original logical metadata contract; they do not claim to cancel physical work or protect provider bytes. No cross-database freeze admission, copy handoff, protected-child admission, or reference orchestration is implemented. Tests use independent temporary controller/provider files and deliberately exercise native interleavings without supplying a freeze coordinator.

Run python -B -m unittest discover -s tests -v to validate both the original workflows and these primitives. No provider database, payload export, execution log or reference solution is stored in this source tree.

## Snapshot byte streams (full / incremental)

`stream-export` reads the snapshot's real provider binding, verifies the live bytes against the
node digest, and emits a self-contained packet: a descriptor (target identity, capture time,
length, target digest, and for incremental packets the parent identity/digest fixed by the
source node's parent) plus a compact payload. Full payload = byte 0 + target bytes. Incremental
payload = byte 1 + instructions (LITERAL: 0, length, data bytes; COPY: 1, parent offset, length;
lengths positive; COPY reads only the immutable parent image, never the emitted output). The
incremental encoder computes the shortest legal payload over every COPY/LITERAL split by exact
dynamic programming — longest-match greedy is not a substitute — and reported sizes measure
truly emitted payload bytes only, so a smaller full image is honestly reported as smaller.
Root snapshots export full only.

`stream-restore` receives only the chosen packet, an independently supplied trusted descriptor,
and an allowed parent read entry; it never opens the sender's database and never falls back to
the original target blob. It checks the packet descriptor against the trusted one, verifies the
exact parent image before interpreting instructions, decodes strictly (rejecting truncation,
unknown opcodes, zero lengths, out-of-bounds copies and output-length mismatches), and only
persists the receiver-side materialized view and marks ready when the decoded bytes match the
trusted digest. A restore identity binds its exact packet and expected descriptor: identical
retries return the original receipt, packet or descriptor swaps are rejected, and failures leave
no ready record and no partial target. Every new incremental identity must re-satisfy the parent
condition — a past success elsewhere is not this stream's verification.

`stream-read` returns the materialized bytes of a ready identity from the receiver's own
database, even after the parent physical object is gone. Export never releases source lineage,
holds, or delete permission; the old single-point restore keeps its original meaning.
