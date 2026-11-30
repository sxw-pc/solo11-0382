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
