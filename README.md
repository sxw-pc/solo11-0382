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

## 跨窗口覆盖保留

`coverage-plan` / `coverage-apply` / `restore-window` 把“每窗口各留一个可恢复点”
从逐点保留提升为整组窗口的实际保留集合。

```bash
python -m snapshot_chain coverage-cost  --fixture fixtures/coverage-cost.json  --db demo.sqlite
python -m snapshot_chain coverage-plan  --fixture fixtures/coverage-plan.json  --db demo.sqlite
python -m snapshot_chain coverage-apply --fixture fixtures/coverage-apply.json --db demo.sqlite
python -m snapshot_chain restore-window --fixture fixtures/restore-window.json --db demo.sqlite
```

- `coverage-cost` 登记可信的整数对象成本（仅表示保留字节，不声称等于 SQLite 文件大小）。
- `coverage-plan` 接收闭区间窗口 `[left,right]`、最大滞后 `max_lag` 与合同版本。
  每个窗口至少保留一个完整祖先链仍可恢复的采集点；保留一个点就计入其全部祖先，
  多窗口共用的对象只计一次。输出 `(代价, 最大滞后)` 的非支配前沿，每种代价给出
  真实保留点及依赖闭包。逐窗口各选最便宜链再合并会被前沿中更便宜的点压过。
- `coverage-apply` 保存本次选择与覆盖见证，执行前重新核对冻结、保留期限版本、
  克隆引用与祖先状态；只按后代先行顺序实际删除未保留节点。任何新保护落在
  原方案准备释放的节点上时整单停止，不做部分释放。删除过的后代只保留元数据，
  不再以这条已删除记录阻止已无活动依赖的祖先回收。
- `restore-window` 从实际存活集合重新核链、采集时间与摘要，不读取上次 `ready` 缓存；
  返回每个窗口选中的保留点及滞后。

未启用的旧逐节点 `hold`/`policy`/`delete` 与单点 `restore` 行为保持不变。

后续可扩展：跨区域成本、密钥失效预警、格式转换、租户迁出、
多卷一致性点、异地副本差异验证、读取配额、灾备演练证据归档。
