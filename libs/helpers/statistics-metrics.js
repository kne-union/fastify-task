// @kne/fastify-statistics v2 指标契约（无兼容层）。
// v1 用一条 channel `type:runnerType:hour` 打包全部维度；v2 改为 metric + labels + 原子量。
// 集中在此定义，供采集侧（record/observe）与查询侧（query.total）共用，避免两处口径漂移。

const TASK_COMPLETED = 'task.completed';
const TASK_DURATION_WAITING = 'task.duration.waiting';
const TASK_DURATION_EXECUTION = 'task.duration.execution';
const TASK_DURATION_TOTAL = 'task.duration.total';

// 当前状态 Gauge：由 provider 从 TaskModel 实时聚合，不推入 set()。
// status_count 覆盖全部状态；waiting/running/pending 按 type+runnerType 维度，供看板直接 current()。
const TASK_STATUS_COUNT = 'task.status_count';
const TASK_WAITING = 'task.waiting';
const TASK_RUNNING = 'task.running';
const TASK_PENDING = 'task.pending';

const COMPLETED_STATUSES = ['success', 'failed', 'canceled'];

const METRIC_DEFS = [
  { name: TASK_COMPLETED, kind: 'counter', labelNames: ['type', 'runnerType', 'status'], unit: 'events' },
  { name: TASK_DURATION_WAITING, kind: 'histogram', labelNames: ['type', 'runnerType', 'status'], unit: 'ms' },
  { name: TASK_DURATION_EXECUTION, kind: 'histogram', labelNames: ['type', 'runnerType', 'status'], unit: 'ms' },
  { name: TASK_DURATION_TOTAL, kind: 'histogram', labelNames: ['type', 'runnerType', 'status'], unit: 'ms' },
  // provider 在下方 registerTaskMetrics 里注入。staleness 取 5s（与 SSE 默认轮询间隔一致）：
  // 每次 SSE tick 回源一次拿实时状态，同时合并同一秒内的高频调用，避免 0s 的重复回源；
  // 默认 5m 会让"当前状态"滞后最多 5 分钟，不可接受。
  { name: TASK_STATUS_COUNT, kind: 'gauge', labelNames: ['status'], unit: 'tasks', staleness: '5s' },
  { name: TASK_WAITING, kind: 'gauge', labelNames: ['type', 'runnerType'], unit: 'tasks', staleness: '5s' },
  { name: TASK_RUNNING, kind: 'gauge', labelNames: ['type', 'runnerType'], unit: 'tasks', staleness: '5s' },
  { name: TASK_PENDING, kind: 'gauge', labelNames: ['type', 'runnerType'], unit: 'tasks', staleness: '5s' }
];

const GAUGE_METRICS = [TASK_STATUS_COUNT, TASK_WAITING, TASK_RUNNING, TASK_PENDING];

// 一次注册全部指标契约，不重复注册同名 metric。
// providerFactory(metricName) 为每个 gauge 生成各自的
// async ({ signal }) => ({ snapshotAt, values: [{ labels, value }] })。
const registerTaskMetrics = (engine, providerFactory) => {
  const defs = METRIC_DEFS.map(def => {
    if (providerFactory && GAUGE_METRICS.includes(def.name)) {
      return { ...def, provider: providerFactory(def.name) };
    }
    return def;
  });
  for (const def of defs) engine.register(def);
  return defs;
};

module.exports = {
  TASK_COMPLETED,
  TASK_DURATION_WAITING,
  TASK_DURATION_EXECUTION,
  TASK_DURATION_TOTAL,
  TASK_STATUS_COUNT,
  TASK_WAITING,
  TASK_RUNNING,
  TASK_PENDING,
  COMPLETED_STATUSES,
  METRIC_DEFS,
  registerTaskMetrics
};
