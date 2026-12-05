# Batch Ledger（客服离线评分跑批底账与对账文书）

这个模块把“几十万条打分清单交给模型、服务中途停止、多服务并发、结果半收、
重号/报错/作废混杂、换机续跑抹账”的跑批问题，收敛成一个**持久化、幂等、
可恢复、有容量上限**的底账内核。它不依赖 OpenAI SDK 的网络层：模型投递由调用方
以 `BatchTransport` 注入，底账只负责“记什么、什么时候能递、结果怎么归号、何时算交齐”。

## 需求与机制对照

| 题面要求 | 实现位置与机制 |
| --- | --- |
| 递之前照输入摘要留带批号的底账 | `BatchLedger.prepare` 先对规范化清单算 SHA-256 `inputDigest`，批号显式传入或由摘要派生；事务内先落盘 `ledger.json` 再返回 |
| 只递没递过的，起来照底账接着核 | `claim` 只选 `pending` 与租约过期的 `claiming`；`prepare` 对同一摘要幂等返回已有批次（`resumed: true`） |
| 两个服务同时干活不重复递 | 进程内串行队列 + 跨进程 `ledger.lock`（`open('wx')` 排他锁、TTL 陈旧锁恢复）；行级 `claim` 状态保证同一固定号只被一个 worker 认领 |
| 结果按号归到文书，断了只补缺的几行 | `ingest` 按 `rowId` 归并到批次记录；`reconcile` 算出 `accepted/errors/missing`；`publishDocument/finalize` 写出 `documents/<batch>.json` |
| 每行拿固定号对回输入 | 结果 `rowId` 必须命中 `rowOrder`；未知号进 `unmatched` 隔离区，不混入清单 |
| 重号只认一回 | 已 `succeeded` 的行再次出现只计 `duplicateCount`/审计；同一次投递内的重复出现同样只入账一次，`acceptedCount` 按唯一固定号计 |
| 报错那行单独搁 | 错误结果把行置为 `failed` 并保存 `RowError`；文书 `errors` 单列、阻断交齐；`retryFailed` 只重置这些行 |
| 作废的批不算交齐 | `voidBatch` 置 `status: 'voided'`；`reconcile.complete` 恒为 `false`，`claim`/`retryFailed` 抛 `BatchVoidedError`，`finalize` 不会把它改成 complete |
| 账上条目数要有上限 | `maxEntries`（默认 1,000,000 行条目）；超限时先按最旧 `updatedAt` 驱逐已 `complete/voided` 的终态批；活跃批绝不丢弃，仍超限抛 `LedgerCapacityError` 且事务不写盘 |
| 换一台机器接着跑不抹账 | 底账是目录里的单一事实源（原子临时文件 + `rename`）；新进程/新机器用同一 `dir` `BatchLedger.open` 即续跑，记录 `createdBy` 与 `lastWriter`（machineId/workerId） |

## 目录布局

```
<ledgerDir>/
  ledger.json                 # 底账：所有批次、每行状态、计数、审计尾、驱逐计数
  ledger.lock                 # 跨进程排他锁（崩溃后按 TTL 判定陈旧）
  documents/<batchId>.json     # 对账文书：accepted/errors/missing/duplicates/unmatched
```

所有 JSON 写入都是“同目录临时文件 + fsync + 原子 rename”。文件名由 `safeFileName`
消毒（路径分隔符、`..`、控制字符、保留名回退为摘要名）；`__proto__/constructor/prototype`
不得作为批号或固定号，在 `prepare` 边界直接拒绝。

## 基本用法

```ts
import { BatchLedger, runScoringBatch } from 'openai/...'; // 本模块尚未挂到 SDK 桶导出

const ledger = await BatchLedger.open({ dir: '/var/lib/scoring-ledger', machineId: 'worker-1' });

const input = {
  batchId: 'BILL-2026-12', // 可省略，省略时由输入摘要派生
  rows: [
    { rowId: 'CS-1001', payload: { transcript: '...' } },
    { rowId: 'CS-1002', payload: { transcript: '...' } },
  ],
};

// 标准可恢复循环：prepare → claim → transport.submit → markSubmitted → collect/ingest → reconcile
const result = await runScoringBatch({
  ledger,
  input,
  workerId: 'scoring-worker-a',
  limit: 64,
  transport: {
    async submit(submission) {
      // 调用真实模型/批处理 API；submission.rows 只含本轮认领的行
      await modelBatchSubmit(submission);
    },
    async collect({ rowIds }) {
      return await modelBatchResults(rowIds); // 结果带固定 rowId
    },
  },
});

if (!result.complete) {
  const doc = result.document;
  // doc.missing：还没回来的行；doc.errors：报错隔离行（可 retryFailed 后再跑）
}
```

也可以分步驱动：`prepare` → `claim` → 自己投递 → `markSubmitted` → `ingest(results)`
→ `reconcile` → `finalize`/`publishDocument`；错误行用 `retryFailed` 后重新 `claim`。

## 并发与恢复语义

- **至少一次投递 + 幂等归号**：worker 在“已认领未确认”窗口崩溃时，行停留在
  `claiming` 且带 `expiresAt`；租约过期后可被重新认领（`attempt` 递增），因此同一行
  可能被投递多次，但结果按固定号去重，账单只认一回。
- **两个活服务**：文件锁 + 行状态使认领互不相交；即使两个进程同时跑 `runScoringBatch`，
  每个固定号的提交边界只发生一次（有真实多进程回归测试守护）。
- **半结果**：`ingest` 多少就归多少，`complete` 只由“每个输入行都有成功结果且批次未作废”
  决定，绝不把单次响应的行数当成整批。
- **取消**：`runScoringBatch` 每轮检查 `AbortSignal` 并透传给 transport；取消后底账已持久化，
  下次用同一目录重跑即可补缺。

## 自检与测试

```sh
# 单元/集成回归（临时目录、真实 fs；含 1 万行规模用例）
pnpm exec vitest run tests/batch-ledger/ledger.test.ts tests/batch-ledger/demo.test.ts

# 真实多进程边界：两个 node 子进程并发、崩溃后租约恢复、换机续跑
pnpm exec vitest run tests/batch-ledger/concurrency.test.ts

# 全部 batch-ledger 用例
pnpm exec vitest run tests/batch-ledger

# 端到端演示（12 项不变量自检，全部通过时退出码 0）
pnpm exec ts-node --transpile-only --swc src/batch-ledger/cli.ts demo --rows 20
pnpm exec ts-node --transpile-only --swc src/batch-ledger/cli.ts demo --json --dir ./ledger-demo
```

`demo` 场景在一个真实目录里依次演示：双服务并发零重复投递、半结果后换机续跑只补缺、
重号去重、报错隔离与重试、作废批不交齐、容量驱逐与超容拒绝。

## 设计边界

- 本模块是**手写的运行批处理内核**，不改动 OpenAI SDK 的生成文件与公开导出；
  因此没有从 `src/index.ts` 桶导出，测试与 CLI 直接引用 `src/batch-ledger`。
- 面向 Node.js 服务端/批处理进程（使用 `node:fs`、`node:crypto`）；浏览器场景不适用。
- 容量上限是“工作底账”的有界策略；已终结批次发布的 `documents/*.json` 作为对账文书归档，
  不随底账驱逐删除，归档轮转由运维按财务留存要求处理。
