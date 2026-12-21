// v1 → v2 数据访问适配层。
// 业务输出契约（parseStatList / buildSseData 的 20+ 字段）保持不变，
// 底层从 v1 的 channel 字符串查询换成 v2 的 metric + labels 语义查询。
//
// v2 门面 query.total({ metric, from, to, labels, groupBy }) 返回：
//   { data: <sum 或 {groupKey: sum}>, _count: <全局 count>, values, ... }
// groupBy key 由 groupBy.map(k => labels[k]).join('|') 拼成，如 'test-type|manual|success'。
//
// 本适配层把 v2 分组结果组装成 v1 parseStatList 期望的 list 条目：
//   { channel: 'type[:runnerType]', period, time, data: { sum: {...} } }
// 关键差异：v2 无「daily 聚合表 + 当前小时实时」双份存储，因此这里每个桶只查一次 query.total，
// 不再产生 daily+hourly 重复计数；hourly 趋势由单独的按小时查询提供。
//
// 多桶/多小时场景全部经 query.batch 一次性查询：批量校验、共享 series 匹配、
// 一次内存快照、每个 level 一次存储读取，避免 N 个窗口 × 4 指标调用量爆炸。

const dayjs = require('dayjs');
const utc = require('dayjs/plugin/utc');
const timezone = require('dayjs/plugin/timezone');
dayjs.extend(utc);
dayjs.extend(timezone);

const { TASK_COMPLETED, TASK_DURATION_WAITING, TASK_DURATION_EXECUTION, TASK_DURATION_TOTAL, COMPLETED_STATUSES } = require('./statistics-metrics');

const DURATIONS = [
  [TASK_DURATION_WAITING, 'waitingTime'],
  [TASK_DURATION_EXECUTION, 'executionTime'],
  [TASK_DURATION_TOTAL, 'totalTime']
];
const REQUESTS_PER_WINDOW = 1 + DURATIONS.length;

const safeNum = v => {
  const n = Number(v);
  return typeof n === 'number' && !isNaN(n) ? n : 0;
};

// groupBy=['type','runnerType','status'] 的 key 形如 'test-type|manual|success'
const parseGroupKey = key => {
  const parts = String(key).split('|');
  return { type: parts[0] || '', runnerType: parts[1] || '', status: parts[2] || '' };
};

const buildChannel = (type, runnerType) => (runnerType ? `${type}:${runnerType}` : type);

// 小时窗口数上限：1y 约需 8761 个窗口，留足余量；超出显式报错，避免静默截断丢数据。
const MAX_HOUR_WINDOWS = 24 * 400;

// 按客户端时区构造 [startTime, endTime] 覆盖的小时窗口（UTC 时间）。
// item.time 直接用窗口起点，date/hour 从窗口索引取，避免跨时区二次换算。
// 边界处理：
//   - 非整点 startTime（如 00:30）用 max(整点, startTime) 截断，保留首个不完整小时窗；
//   - cursor < endMs，避免 endTime 恰好整点时产生零长度窗口（会让 batch 校验 fail-fast）；
//   - 超限抛错而非静默截断。
const buildHourWindowSpecs = ({ startTime, endTime, timezone: tz }) => {
  if (!(endTime > startTime)) return [];
  const startD = tz ? dayjs(startTime).tz(tz) : dayjs(startTime);
  const endMs = new Date(endTime).getTime();
  const startMs = new Date(startTime).getTime();
  const specs = [];
  let cursor = startD.startOf('hour');
  let guard = 0;
  while (cursor.valueOf() < endMs) {
    if (guard >= MAX_HOUR_WINDOWS) {
      throw new Error(`小时窗口数超过上限 ${MAX_HOUR_WINDOWS}，请缩小查询范围`);
    }
    const ws = cursor.valueOf();
    const fromMs = Math.max(ws, startMs);
    const toMs = Math.min(dayjs(ws).add(1, 'hour').valueOf(), endMs);
    if (toMs > fromMs) {
      const local = tz ? dayjs(ws).tz(tz) : dayjs(ws);
      specs.push({
        ws,
        date: local.format('YYYY-MM-DD'),
        hour: local.hour(),
        from: new Date(fromMs),
        to: new Date(toMs)
      });
    }
    cursor = cursor.add(1, 'hour');
    guard += 1;
  }
  return specs;
};

// v2 query.total 会返回 completeness / incompleteWindows / unrecoverableWindows，
// 表示窗口数据是否完整。过去适配层直接丢弃，导致不完整数据被当成完整结果展示。
// 这里提供聚合器，把一次业务查询涉及的多次 query.total 信号合并后透传给上层。
const createCompletenessCollector = () => ({
  completeness: 'complete',
  incompleteWindows: new Set(),
  unrecoverableWindows: new Set()
});

const aggregateCompleteness = (collector, ...results) => {
  if (!collector) return collector;
  for (const res of results) {
    if (!res) continue;
    if (res.completeness === 'unrecoverable') collector.completeness = 'unrecoverable';
    else if (res.completeness === 'incomplete' && collector.completeness !== 'unrecoverable') collector.completeness = 'incomplete';
    for (const w of res.incompleteWindows || []) collector.incompleteWindows.add(w);
    for (const w of res.unrecoverableWindows || []) collector.unrecoverableWindows.add(w);
  }
  return collector;
};

const completenessSummary = collector => {
  if (!collector) return { completeness: 'complete', incompleteWindows: [], unrecoverableWindows: [] };
  return {
    completeness: collector.completeness,
    incompleteWindows: [...collector.incompleteWindows],
    unrecoverableWindows: [...collector.unrecoverableWindows]
  };
};

const toGroups = res => (res && res.data && typeof res.data === 'object' && !Array.isArray(res.data) ? res.data : {});

// 一个时间窗口所需的一批查询：完成计数分组 + 3 个时长分组。
const buildWindowRequests = ({ from, to, type, runnerType }) => {
  const baseLabels = {};
  if (type) baseLabels.type = type;
  if (runnerType) baseLabels.runnerType = runnerType;
  return [
    { type: 'total', metric: TASK_COMPLETED, from, to, labels: baseLabels, groupBy: ['type', 'runnerType', 'status'] },
    ...DURATIONS.map(([metric]) => ({
      type: 'total',
      metric,
      from,
      to,
      labels: baseLabels,
      groupBy: ['type', 'runnerType']
    }))
  ];
};

// 把单个窗口的 4 个 query.total 结果组装为 v1 风格 list：
//   - 1 段 channel（type）：所有 runnerType 合计 → 全局汇总 / byType / duration
//   - 2 段 channel（type:runnerType）：按执行方式 → byRunnerType / byTypeByRunnerType
const assembleCompletedList = ({ results, from, type, runnerType, period = 'd', time, collector }) => {
  const [completedRaw, ...durationRaws] = results;
  if (collector) aggregateCompleteness(collector, ...results);
  const completedGroups = toGroups(completedRaw);

  // acc key = channel 字符串；value 含 type/runnerType 与 sum
  const acc = new Map();
  const ensure = (t, rt) => {
    const key = buildChannel(t, rt);
    if (!acc.has(key)) {
      acc.set(key, { type: t, runnerType: rt, sum: { total: 0, success: 0, failed: 0, canceled: 0 } });
    }
    return acc.get(key);
  };

  const addCount = (t, rt, status, n) => {
    const item = ensure(t, rt);
    item.sum[status] += n;
    item.sum.total += n;
  };

  // runnerType 过滤时，1 段条目只由匹配的 2 段数据反向汇总；v1 parseStatList 在
  // runnerTypeFilter 下会跳过 1 段条目，因此这里直接生成 2 段即可。
  for (const [gkey, sum] of Object.entries(completedGroups)) {
    const { type: t, runnerType: rt, status } = parseGroupKey(gkey);
    if (!COMPLETED_STATUSES.includes(status)) continue;
    const n = safeNum(sum);
    if (n <= 0) continue;
    // 1 段：忽略 runnerType 维度横向合并
    if (!runnerType) addCount(t, '', status, n);
    // 2 段：保留 runnerType（无 runnerType 过滤时才生成，避免与 1 段重复计入 byRunnerType）
    if (!runnerType && rt) addCount(t, rt, status, n);
    if (runnerType) addCount(t, rt, status, n);
  }

  // 时长 sum 按 (type|runnerType) 分组，填入对应条目供业务算 avg
  DURATIONS.forEach(([, field], i) => {
    const groups = toGroups(durationRaws[i]);
    for (const [gkey, sum] of Object.entries(groups)) {
      const { type: t, runnerType: rt } = parseGroupKey(gkey);
      const n = safeNum(sum);
      if (n <= 0) continue;
      const key1 = buildChannel(t, '');
      if (!runnerType && acc.has(key1)) acc.get(key1).sum[field] = (acc.get(key1).sum[field] || 0) + n;
      const key2 = buildChannel(t, rt);
      if (rt && acc.has(key2)) acc.get(key2).sum[field] = (acc.get(key2).sum[field] || 0) + n;
    }
  });

  const list = [];
  for (const item of acc.values()) {
    list.push({
      channel: buildChannel(item.type, item.runnerType),
      period,
      time: time || from,
      data: { sum: item.sum }
    });
  }
  return list;
};

// 批量查询多个时间窗口：一次 query.batch 返回与 windows 等长的 list 数组。
const queryCompletedListBatch = async (engine, windows) => {
  if (!windows || !windows.length) return [];
  const requests = [];
  for (const w of windows) requests.push(...buildWindowRequests(w));
  const results = await engine.query.batch(requests);
  return windows.map((w, index) =>
    assembleCompletedList({
      results: results.slice(index * REQUESTS_PER_WINDOW, (index + 1) * REQUESTS_PER_WINDOW),
      ...w
    })
  );
};

// 小时分布：读引擎预聚合的 1h 单位桶，一次读回全部小时数据，再按 windowStart
// 对齐到各 hourSpec，组装成 v1 风格 list。避免把长区间拆成上千个窗口逐个查询
// （1y 约 8761 窗 × 4 指标 = 3.5 万个请求对象）。
const queryCompletedListBuckets = async (engine, { hourSpecs, type, runnerType, collector }) => {
  if (!hourSpecs || !hourSpecs.length) return [];
  const from = hourSpecs[0].from;
  const to = hourSpecs[hourSpecs.length - 1].to;
  const baseLabels = {};
  if (type) baseLabels.type = type;
  if (runnerType) baseLabels.runnerType = runnerType;

  const [completedBuckets, ...durationBuckets] = await Promise.all([
    engine.query.buckets({ metric: TASK_COMPLETED, from, to, level: '1h', labels: baseLabels, groupBy: ['type', 'runnerType', 'status'] }),
    ...DURATIONS.map(([metric]) =>
      engine.query.buckets({ metric, from, to, level: '1h', labels: baseLabels, groupBy: ['type', 'runnerType'] })
    )
  ]);

  // 按 windowStart 对齐 4 个指标的桶；缺桶用空响应补齐，保持与 hourSpecs 等长。
  const byStart = new Map();
  const ensureRow = ws => {
    if (!byStart.has(ws)) byStart.set(ws, [null, null, null, null]);
    return byStart.get(ws);
  };
  for (const bucket of completedBuckets || []) ensureRow(bucket.windowStart)[0] = bucket;
  durationBuckets.forEach((buckets, i) => {
    for (const bucket of buckets || []) ensureRow(bucket.windowStart)[i + 1] = bucket;
  });

  return hourSpecs.map(spec => {
    const row = byStart.get(spec.ws) || [null, null, null, null];
    return assembleCompletedList({
      results: row,
      from: spec.from,
      type,
      runnerType,
      period: 'h',
      time: spec.from,
      collector
    });
  });
};

// 查某个区间的「已完成」数据，组装为 v1 风格 list（单窗口，走批量通道）。
const queryCompletedList = async (engine, params) => {
  const [list] = await queryCompletedListBatch(engine, [params]);
  return list;
};

module.exports = {
  buildHourWindowSpecs,
  MAX_HOUR_WINDOWS,
  queryCompletedList,
  queryCompletedListBatch,
  queryCompletedListBuckets,
  assembleCompletedList,
  parseGroupKey,
  buildChannel,
  createCompletenessCollector,
  aggregateCompleteness,
  completenessSummary
};
