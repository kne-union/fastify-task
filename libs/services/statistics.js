const fp = require('fastify-plugin');
const dayjs = require('dayjs');
const utc = require('dayjs/plugin/utc');
const timezone = require('dayjs/plugin/timezone');

const { buildHourWindowSpecs, createCompletenessCollector, completenessSummary } = require('../helpers/statistics-v2-adapter');
const { TASK_STATUS_COUNT, TASK_WAITING, TASK_RUNNING, TASK_PENDING, registerTaskMetrics } = require('../helpers/statistics-metrics');
const { buildRangeBuckets, parseStatList, queryWindowsAndHourly, buildDailyTrendArrays, buildHourlyTrendArrays, buildDurationResult } = require('../helpers/statistics-parser');

dayjs.extend(utc);
dayjs.extend(timezone);

module.exports = fp(async (fastify, options) => {
  const engine = fastify[`${options.name}Statistics`];
  const { task: TaskModel } = fastify[options.name].models;
  const { Op, fn, col } = fastify.sequelize.Sequelize;

  // ─── 当前状态 Gauge provider ───
  // 一次回源从 TaskModel 当前 status 聚合全部维度（type/runnerType/status），
  // 供 query.current 统一入口使用；buildSseData 的复合字段另查同一来源，口径一致。
  // 严禁从 task.completed 累计倒推当前状态（经验卡《待人工处理对不上》）。
  // 4 个 gauge 的 provider 在同一 staleness 刷新窗口内会并发回源；这里合并
  // TTL(500ms) 内的重复调用为一次 DB 查询，避免 4 次相同的 group-by。
  // TTL 远小于 staleness(5s)，不会让当前状态滞后到影响实时性。
  const PROVIDER_STATE_TTL = 500;
  let stateInflight = null;
  let stateCache = null;
  const fetchCurrentState = async () => {
    const now = Date.now();
    if (stateInflight) return stateInflight;
    if (stateCache && now - stateCache.at < PROVIDER_STATE_TTL) return stateCache.value;
    stateInflight = (async () => {
      const rows = await TaskModel.findAll({
        attributes: ['type', 'runnerType', 'status', [fn('COUNT', col('id')), 'count']],
        group: ['type', 'runnerType', 'status'],
        raw: true
      });
      const value = { rows: rows || [], snapshotAt: Date.now() };
      stateCache = { at: Date.now(), value };
      return value;
    })();
    try {
      return await stateInflight;
    } finally {
      stateInflight = null;
    }
  };

  // provider 必须是 async ({ signal }) => ({ snapshotAt, values: [{ labels, value }] })。
  // 两个关键约束：
  // 1. 先按 metricName 分派再判 status，避免 if/else 链把 pending 吞进 waiting 分支
  //    （旧实现里 pending 永远命中 waiting 分支，task.pending 拿不到任何值）。
  // 2. fetchCurrentState 按 (type,runnerType,status) 分组，而各 gauge 的 labelNames
  //    粒度更粗：status_count 只有 status，waiting 把 waiting+pending 两类 status 合并。
  //    必须按目标 metric 的 labelNames 聚合求和，保证输出的 labels 组合唯一——
  //    v2 的 _refreshFromProvider 用 ensureSeries(labels) 定位 series，同 labels 多次
  //    set 会互相覆盖，逐行 push 会丢数（3 个 running 分组只剩最后 1 个）。
  const PROVIDER_LABELS = {
    [TASK_STATUS_COUNT]: ['status'],
    [TASK_WAITING]: ['type', 'runnerType'],
    [TASK_RUNNING]: ['type', 'runnerType'],
    [TASK_PENDING]: ['type', 'runnerType']
  };
  const makeProvider =
    metricName =>
    async ({ signal } = {}) => {
      const state = await fetchCurrentState();
      const labelNames = PROVIDER_LABELS[metricName] || ['type', 'runnerType'];
      const acc = new Map();
      const add = (labels, value) => {
        const key = labelNames.map(k => labels[k]).join('|');
        const prev = acc.get(key);
        if (prev) prev.value += value;
        else acc.set(key, { labels, value });
      };
      for (const row of state.rows) {
        const type = row.type || 'unknown';
        const runnerType = row.runnerType || 'manual';
        const status = row.status || 'unknown';
        const count = Number(row.count) || 0;
        if (metricName === TASK_STATUS_COUNT) {
          add({ status }, count);
        } else if (metricName === TASK_WAITING && (status === 'waiting' || status === 'pending')) {
          add({ type, runnerType }, count);
        } else if (metricName === TASK_RUNNING && status === 'running') {
          add({ type, runnerType }, count);
        } else if (metricName === TASK_PENDING && status === 'pending') {
          add({ type, runnerType }, count);
        }
      }
      return { snapshotAt: state.snapshotAt, values: [...acc.values()] };
    };

  // 一次性注册全部指标（含带 provider 的 4 个 gauge），不再分两步覆盖注册。
  registerTaskMetrics(engine, makeProvider);

  // ─── queryStatistics (history 接口) ───
  const queryStatistics = async ({ range = '7d', timezone, type, runnerType }) => {
    // 查询用客户端时间：桶边界按 timezone 计算
    const { startTime, endTime, label, range: rangeKey, granularity, buckets } = buildRangeBuckets(range, timezone);
    const bucketKeys = buckets.map(b => b.key);
    const rangeMeta = {
      range: rangeKey,
      rangeLabel: label,
      granularity,
      startTime,
      endTime,
      buckets: buckets.map(({ key, start, end }) => ({ key, start, end }))
    };
    const emptyResult = {
      ...rangeMeta,
      totalTasks: 0,
      byStatus: {},
      byType: {},
      byRunnerType: {},
      ...buildDailyTrendArrays({ dailyMap: {} }, bucketKeys),
      durationTrend: [],
      duration: null,
      hourlyCompletionTrend: [],
      // v2 完整性信号：默认完整；查询失败时显式标注 unrecoverable，
      // 避免把异常当成"完整且为 0"的统计结果（统计准确性的核心契约）。
      ...completenessSummary(createCompletenessCollector())
    };
    const collector = createCompletenessCollector();
    try {
      const hourSpecs = buildHourWindowSpecs({ startTime, endTime, timezone });
      // 日/周/月桶 + 小时窗口合并为单次 query.batch，一次返回全部所需数据
      const { summaryLists, hourly } = await queryWindowsAndHourly(engine, {
        summaryWindows: buckets.map(bucket => ({ from: bucket.start, to: bucket.end, period: 'd', time: bucket.start })),
        hourSpecs,
        type,
        runnerType,
        collector
      });
      const flat = [];
      summaryLists.forEach((list, index) => {
        const bucketKey = buckets[index].key;
        for (const item of list) flat.push({ ...item, bucketKey });
      });
      const parsed = parseStatList(flat, { timezone, runnerType, resolveDate: item => item.bucketKey });
      if (!parsed) return { ...emptyResult, ...completenessSummary(collector) };

      const { recentTrend, recentTrendByStatus, recentTrendByType } = buildDailyTrendArrays(parsed, bucketKeys);
      const { hourlyTrend, hourlyCompletionTrend } = buildHourlyTrendArrays(hourly);

      return {
        ...rangeMeta,
        totalTasks: parsed.totalTasks,
        byStatus: parsed.byStatus,
        byType: parsed.byType,
        byRunnerType: parsed.byRunnerType,
        recentTrend,
        recentTrendByStatus,
        recentTrendByType,
        durationTrend: parsed.durationTrend,
        duration: buildDurationResult(parsed.duration),
        hourlyTrend,
        hourlyCompletionTrend,
        ...completenessSummary(collector)
      };
    } catch (e) {
      fastify.log.error(`查询统计数据失败: ${e.message}`);
      collector.completeness = 'unrecoverable';
      return { ...emptyResult, ...completenessSummary(collector) };
    }
  };

  // ─── buildSseData (SSE 接口) ───
  const buildSseData = async ({ timezone: tz, type, runnerType }) => {
    // 查询用客户端时间："今天"的边界使用客户端时区
    const now = tz ? dayjs().tz(tz) : dayjs();
    const todayStart = now.startOf('day').toDate();
    const todayEnd = now.endOf('day').toDate();
    const todayStr = now.format('YYYY-MM-DD');

    // 统计查询：正在执行和等待执行的数量 + DB 查询
    const [runnerTypeStatusRows, waitingTasks] = await Promise.all([
      TaskModel.findAll({
        attributes: ['runnerType', 'status', [fn('COUNT', col('id')), 'count']],
        where: { ...(runnerType ? { runnerType } : {}) },
        group: ['runnerType', 'status'],
        raw: true
      }),
      TaskModel.findAll({
        attributes: ['runnerType', 'createdAt'],
        where: { status: { [Op.in]: ['pending', 'waiting'] }, ...(runnerType ? { runnerType } : {}) },
        raw: true
      })
    ]);

    const pendingByRunnerType = {};
    const waitingByRunnerType = {};
    const runningByRunnerType = {};

    const nowMs = Date.now();
    const waitingQueueMaxWaitMsByRunnerType = {};
    waitingTasks.forEach(r => {
      const rt = r.runnerType || 'manual';
      const waitMs = nowMs - new Date(r.createdAt).getTime();
      if (!waitingQueueMaxWaitMsByRunnerType[rt] || waitMs > waitingQueueMaxWaitMsByRunnerType[rt]) {
        waitingQueueMaxWaitMsByRunnerType[rt] = waitMs;
      }
    });

    const runnerTypeStats = {};
    const dbStatusCount = { pending: 0, waiting: 0, running: 0, success: 0, failed: 0, canceled: 0 };
    runnerTypeStatusRows.forEach(r => {
      if (!runnerTypeStats[r.runnerType]) runnerTypeStats[r.runnerType] = { total: 0, pending: 0, waiting: 0, waitingCount: 0, executed: 0 };
      const count = Number(r.count);
      const rt = r.runnerType || 'manual';
      runnerTypeStats[r.runnerType].total += count;
      if (r.status === 'pending') runnerTypeStats[r.runnerType].pending += count;
      if (['success', 'failed', 'canceled', 'running'].includes(r.status)) runnerTypeStats[r.runnerType].executed += count;
      // dbStatusCount 的权威来源改为 query.current（见下方）；这里仅作为 provider 失败时的兜底
      if (dbStatusCount[r.status] !== undefined) dbStatusCount[r.status] += count;
      // 按 runnerType 汇总 running/waiting/pending（复合字段需要事实源明细，gauge 无法表达 waitingQueueMaxWait 等）
      if (r.status === 'running') runningByRunnerType[rt] = (runningByRunnerType[rt] || 0) + count;
      if (r.status === 'waiting') waitingByRunnerType[rt] = (waitingByRunnerType[rt] || 0) + count;
      if (r.status === 'pending') pendingByRunnerType[rt] = (pendingByRunnerType[rt] || 0) + count;
      // pending 状态等同于"等待操作"，计入 waitingByRunnerType 和 runnerTypeStats.waiting/waitingCount
      if (r.status === 'pending') {
        waitingByRunnerType[rt] = (waitingByRunnerType[rt] || 0) + count;
        runnerTypeStats[r.runnerType].waiting += count;
        runnerTypeStats[r.runnerType].waitingCount += count;
      }
      if (r.status === 'waiting') {
        runnerTypeStats[r.runnerType].waiting += count;
        runnerTypeStats[r.runnerType].waitingCount += count;
      }
    });

    // 当前状态计数优先走 Gauge 统一入口 query.current（一次拿到全部 status 计数）。
    // 但必须满足两个前提，否则保留上面 freshly 查到的 DB 事实源值（dbStatusCount）：
    //   1. 无 type/runnerType 过滤：task.status_count 的 labelNames 只有 ['status']，
    //      无法表达维度过滤；带过滤时 gauge 返回的是全量，会污染过滤后的计数。
    //   2. 结果非 stale：v2 provider gate 在 circuit open / timeout 时不抛错，而是返回
    //      { stale:true, values:[旧快照] }；直接采用会把过期值覆盖新鲜 DB 值（实测确认）。
    const hasDimensionFilter = Boolean(type || runnerType);
    if (!hasDimensionFilter) {
      try {
        const currentResult = await engine.query.current({ metric: TASK_STATUS_COUNT });
        const currentValues = (currentResult && currentResult.values) || [];
        if (currentResult && !currentResult.stale && currentValues.length) {
          const fromGauge = { pending: 0, waiting: 0, running: 0, success: 0, failed: 0, canceled: 0 };
          for (const item of currentValues) {
            const status = item && item.labels && item.labels.status;
            if (status && fromGauge[status] !== undefined) fromGauge[status] = Number(item.value) || 0;
          }
          Object.assign(dbStatusCount, fromGauge);
        }
      } catch (e) {
        fastify.log.error(`读取当前状态 Gauge 失败，回退事实源: ${e.message}`);
      }
    }

    // Statistics 查询：已完成数据
    // 默认值：DB 实时数据（即使 statistics 服务不可用也能展示 running/waiting/pending）
    // pending 全部合并到 waiting：前端"等待操作"只有 waiting 类别，不展示独立的 pending
    const dbWaitingTotal = dbStatusCount.waiting + dbStatusCount.pending;
    let totalTasks = dbStatusCount.running + dbWaitingTotal;
    let byStatus = { success: 0, failed: 0, canceled: 0, running: dbStatusCount.running, waiting: dbWaitingTotal, pending: 0 };
    let byType = {};
    let byRunnerType = {};
    let completedToday = {};
    let completedTodayTotalDurationMsByRunnerType = {};
    let hourlyTrend = [];
    let hourlyTrendByStatus = [];
    let hourlyTrendByType = [];
    let intervalTrend = [];
    let todayDuration = {
      completedCount: 0,
      successCount: 0,
      failedCount: 0,
      canceledCount: 0,
      avgWaitingTime: 0,
      avgExecutionTime: 0,
      avgTotalTime: 0,
      byType: {},
      byRunnerType: {},
      byTypeByRunnerType: {}
    };

    const collector = createCompletenessCollector();
    try {
      const hourSpecs = buildHourWindowSpecs({ startTime: todayStart, endTime: todayEnd, timezone: tz });
      // 今日全量汇总 + 24 个小时窗口合并为单次 query.batch
      const { summaryLists, hourly } = await queryWindowsAndHourly(engine, {
        summaryWindows: [{ from: todayStart, to: todayEnd, period: 'd', time: todayStart }],
        hourSpecs,
        type,
        runnerType,
        collector
      });
      const parsed = parseStatList(summaryLists[0], { timezone: tz, runnerType });
      if (parsed) {
        totalTasks = parsed.totalTasks + dbStatusCount.running + dbWaitingTotal;
        byStatus = { ...parsed.byStatus, running: dbStatusCount.running, waiting: dbWaitingTotal, pending: 0 };
        byType = parsed.byType;
        byRunnerType = parsed.byRunnerType;
        completedToday = { ...parsed.byRunnerType };
        todayDuration = buildDurationResult(parsed.duration);

        const hourlyArrays = buildHourlyTrendArrays(hourly);

        // SSE 格式：简化为 {hour, count}，只取当天
        hourlyTrend = hourlyArrays.hourlyTrend.filter(h => h.date === todayStr).map(({ hour, total }) => ({ hour, count: total }));

        hourlyTrendByStatus = hourlyArrays.hourlyTrendByStatus.filter(h => h.date === todayStr).map(({ hour, status, count }) => ({ hour, status, count }));

        hourlyTrendByType = hourlyArrays.hourlyTrendByType.filter(h => h.date === todayStr).map(({ hour, type, count }) => ({ hour, type, count }));

        intervalTrend = hourlyTrend.map(({ hour, count }) => ({
          interval: `${String(hour).padStart(2, '0')}:00`,
          count
        }));

        for (const [rtName, rt] of Object.entries(parsed.duration.byRunnerType)) {
          completedTodayTotalDurationMsByRunnerType[rtName] = rt.sumTotal;
        }
      }
    } catch (e) {
      fastify.log.error(`SSE统计查询失败: ${e.message}`);
      collector.completeness = 'unrecoverable';
    }

    // 补充当前小时的 running/waiting 瞬时状态（来自 DB 实时查询，不受 statistics 服务影响）
    // 查询用客户端时间：当前小时使用客户端时区
    const currentHour = now.hour();
    if (dbStatusCount.running > 0) hourlyTrendByStatus.push({ hour: currentHour, status: 'running', count: dbStatusCount.running });
    if (dbWaitingTotal > 0) hourlyTrendByStatus.push({ hour: currentHour, status: 'waiting', count: dbWaitingTotal });

    return {
      date: todayStr,
      totalTasks,
      byStatus,
      byType,
      byRunnerType,
      pendingByRunnerType,
      waitingByRunnerType,
      runningByRunnerType,
      completedToday,
      waitingQueueMaxWaitMsByRunnerType,
      completedTodayTotalDurationMsByRunnerType,
      runnerTypeStats,
      hourlyTrend,
      hourlyTrendByStatus,
      hourlyTrendByType,
      intervalTrend,
      todayDuration,
      ...completenessSummary(collector)
    };
  };

  // ─── sseStatistics ───
  const sseStatistics = async ({ range = '7d', timezone, type, runnerType, interval }, reply) => {
    await engine.sse.send(reply, {
      name: 'taskStatistics',
      params: { type, runnerType, timezone },
      fetchData: async ({ type, runnerType, timezone } = {}) => {
        try {
          return await buildSseData({ timezone, type, runnerType });
        } catch (e) {
          fastify.log.error(`SSE获取数据失败: ${e.message}`);
          return {};
        }
      },
      interval: interval || 5
    });
  };

  Object.assign(fastify[options.name].services, {
    queryStatistics,
    sseStatistics
  });
});
