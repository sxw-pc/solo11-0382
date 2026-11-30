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

## 跨地域灾备演练

```bash
python -m snapshot_chain regional-plan --fixture fixtures/regional-plan.json --db demo.sqlite
python -m snapshot_chain copy-receipt --fixture fixtures/regional-receipt.json --db demo.sqlite
python -m snapshot_chain regional-restore --fixture fixtures/regional-restore.json --db demo.sqlite
```

`regional-plan` 以两个目标快照祖先链的并集为传输对象，共用祖先只记一次。
来源副本须与节点的身份、代际、采集时间和校验摘要一致；来源地域的启动费
只收一次，通道按对象串行累加，地域之间并行，总就绪时间取最晚通道结束。
计划返回非支配的 `(cost, ready_at)` 分配集合，`selection` 可指定其中一份
（也可用 `deadline` 选最省钱的按时方案，或用 `cost_budget` 选最快方案）。

`copy-receipt` 一次兑现一个对象：必须来自计划分配的来源地域、时间窗不重叠
且不短于传输时长，摘要与计划来源一致才登记为已复制。失败回执不会释放保护。
全部祖先齐备后 `regional-restore` 才返回 `ready`，并在同一事务登记活动克隆
引用；在此之前源对象删除会被 `regional_plan:<id>` 阻断。

后续可扩展：密钥失效预警、格式转换、租户迁出、多卷一致性点、
异地副本差异验证、读取配额、灾备演练证据归档。
