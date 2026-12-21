// statistics 服务的数据解析与趋势组装纯函数。
// 从 services/statistics.js 抽出：这些函数不持有 fastify/DB 状态，输入 list/bucket 输出展示结构，
// 便于独立测试，也让 statistics.js 回归「插件装配 + 查询编排」单一职责。
const dayjs = require('dayjs');
const utc = require('dayjs/plugin/utc');
const timezone = require('dayjs/plugin/timezone');
const { queryCompletedListBatch, queryCompletedListBuckets } = require('./statistics-v2-adapter');
const { COMPLETED_STATUSES } = require('./statistics-metrics');

dayjs.extend(utc);
dayjs.extend(timezone);

// granularity × count 决定趋势桶：v2 由 query.total 内部 pickLevelForRange 自动选粒度，
// 这里仍按业务时区构造桶，供 recentTrend / 趋势图使用。
const RANGE_MAP = {
  '7d': { granularity: 'day', count: 7, label: '近7天' },
  '1m': { granularity: 'day', count: 30, label: '近1个月' },
  '3m': { granularity: 'week', count: 13, label: '近3个月' },
  '1y': { granularity: 'month', count: 12, label: '近1年' }
};

const BUCKET_KEY_FORMAT = { day: 'YYYY-MM-DD', week: 'YYYY-MM-DD', month: 'YYYY-MM' };

// 周以周一为起点，与 fastify-statistics 的 w 周期对齐
const startOfBucket = (d, granularity) => {
  if (granularity === 'month') return d.startOf('month');
  if (granularity === 'week') return d.subtract((d.day() + 6) % 7, 'day').startOf('day');
  return d.startOf('day');
};

// 查询用客户端时间：桶边界按客户端时区计算，最后一个桶截止到当前时间
const buildRangeBuckets = (range = '7d', tz) => {
  const config = RANGE_MAP[range];
  if (!config) {
    throw new Error(`不支持的时间范围: ${range}, 支持: ${Object.keys(RANGE_MAP).join(',')}`);
  }
  const { granularity, count, label } = config;
  const now = tz ? dayjs().tz(tz) : dayjs();
  const first = startOfBucket(now, granularity).subtract(count - 1, granularity);
  const buckets = Array.from({ length: count }, (_, i) => {
    const start = first.add(i, granularity);
    const end = i === count - 1 ? now : start.add(1, granularity);
    return { key: start.format(BUCKET_KEY_FORMAT[granularity]), start: start.toDate(), end: end.toDate() };
  });
  return { range, label, granularity, buckets, startTime: buckets[0].start, endTime: now.toDate() };
};

// 查询用客户端时间：formatDate 使用客户端时区格式化日期
const formatDate = (date, tz) => {
  const d = tz ? dayjs(date).tz(tz) : dayjs(date);
  return d.format('YYYY-MM-DD');
};

// 查询用客户端时间：提取客户端时区下的小时
const getHour = (date, tz) => {
  const d = tz ? dayjs(date).tz(tz) : dayjs(date);
  return d.hour();
};

const safeNum = v => {
  const n = Number(v);
  return typeof n === 'number' && !isNaN(n) ? n : 0;
};

const getSumData = item => (item.data || {}).sum || item.data || {};

const computeAvg = (sum, count) => (count > 0 ? Math.round(sum / count) : 0);

// 将原始时长累加器 {count, sum*} 转为输出格式 {count, avg*}
const toAvgDuration = ({ count, sumWaiting, sumExecution, sumTotal }) => ({
  count,
  avgWaitingTime: computeAvg(sumWaiting, count),
  avgExecutionTime: computeAvg(sumExecution, count),
  avgTotalTime: computeAvg(sumTotal, count)
});

// v2 适配层产出的 channel 仍为 'type[:runnerType]' 格式（无 hour 段）。
// hour 改由按小时窗口查询时把窗口起点放进 item.time，经客户端时区换算取得。
const parseChannel = channel => {
  const parts = String(channel || '').split(':');
  return { type: parts[0], runnerType: parts.length >= 2 ? parts[1] : null };
};

// 确保时长累加器存在于 map 中
const ensureDurationAcc = (map, key) => {
  if (!map[key]) map[key] = { count: 0, sumWaiting: 0, sumExecution: 0, sumTotal: 0 };
  return map[key];
};

// 累加时长到累加器
const accumDuration = (acc, count, sum) => {
  acc.count += count;
  acc.sumWaiting += safeNum(sum.waitingTime);
  acc.sumExecution += safeNum(sum.executionTime);
  acc.sumTotal += safeNum(sum.totalTime);
};

// 创建空的 dailyMap 条目
const createDailyMapEntry = () => ({ total: 0, byStatus: { success: 0, failed: 0, canceled: 0 }, byType: {} });

// 创建空的 dailyDurationMap 条目
const createDailyDurationEntry = () => ({
  completedCount: 0,
  successCount: 0,
  failedCount: 0,
  canceledCount: 0,
  sumWaiting: 0,
  sumExecution: 0,
  sumTotal: 0,
  countWithTiming: 0,
  byType: {},
  byRunnerType: {},
  byTypeByRunnerType: {}
});

const createHourlyAccumulator = () => ({
  hourlyMap: {},
  hourlyStatusMap: {},
  hourlyTypeMap: {},
  hourlyDetailMap: {}
});

const mergeHourlyItem = (result, { date, hour, typeName, runnerTypeName, count, sum, includeSummary = true }) => {
  if (includeSummary) {
    if (!result.hourlyMap[date]) result.hourlyMap[date] = {};
    result.hourlyMap[date][hour] = (result.hourlyMap[date][hour] || 0) + count;

    if (!result.hourlyStatusMap[date]) result.hourlyStatusMap[date] = {};
    if (!result.hourlyStatusMap[date][hour]) result.hourlyStatusMap[date][hour] = {};
    for (const status of ['success', 'failed', 'canceled']) {
      const sc = safeNum(sum[status]);
      if (sc > 0) result.hourlyStatusMap[date][hour][status] = (result.hourlyStatusMap[date][hour][status] || 0) + sc;
    }

    if (!result.hourlyTypeMap[date]) result.hourlyTypeMap[date] = {};
    if (!result.hourlyTypeMap[date][hour]) result.hourlyTypeMap[date][hour] = {};
    if (count > 0) result.hourlyTypeMap[date][hour][typeName] = (result.hourlyTypeMap[date][hour][typeName] || 0) + count;
  }

  if (runnerTypeName) {
    if (!result.hourlyDetailMap[date]) result.hourlyDetailMap[date] = {};
    if (!result.hourlyDetailMap[date][hour]) result.hourlyDetailMap[date][hour] = {};
    if (!result.hourlyDetailMap[date][hour][typeName]) result.hourlyDetailMap[date][hour][typeName] = {};
    if (!result.hourlyDetailMap[date][hour][typeName][runnerTypeName]) {
      result.hourlyDetailMap[date][hour][typeName][runnerTypeName] = { total: 0, success: 0, failed: 0, canceled: 0 };
    }
    const detail = result.hourlyDetailMap[date][hour][typeName][runnerTypeName];
    detail.total += count;
    detail.success += safeNum(sum.success);
    detail.failed += safeNum(sum.failed);
    detail.canceled += safeNum(sum.canceled);
  }
};

// 解析 statistics 结果；resolveDate 决定条目归入哪个日期/桶，默认按客户端时区取条目日期
// 写入数据全使用服务器时间（DB 中存储的是服务器时间），查询用客户端时间转换展示
const parseStatList = (list, { timezone: tz, runnerType: runnerTypeFilter, resolveDate }) => {
  const result = {
    totalTasks: 0,
    byStatus: { success: 0, failed: 0, canceled: 0 },
    byType: {},
    byRunnerType: {},
    dailyMap: {},
    hourlyMap: {},
    hourlyStatusMap: {},
    hourlyTypeMap: {},
    hourlyDetailMap: {},
    duration: {
      completedCount: 0,
      successCount: 0,
      failedCount: 0,
      canceledCount: 0,
      sumWaiting: 0,
      sumExecution: 0,
      sumTotal: 0,
      countWithTiming: 0,
      byType: {},
      byRunnerType: {},
      byTypeByRunnerType: {}
    },
    durationTrend: []
  };
  const dailyDurationMap = {};

  for (const item of list || []) {
    const { type: typeName, runnerType: runnerTypeName } = parseChannel(item.channel);
    if (runnerTypeFilter && runnerTypeName !== runnerTypeFilter) continue;

    const sum = getSumData(item);
    // 任务数只认终态：旧版本在失败重试（任务回到 pending）时也会采集一条，total 里混有这类非终态记录
    const count = COMPLETED_STATUSES.reduce((n, status) => n + safeNum(sum[status]), 0);
    // 耗时累计值包含上述记录，均值分母须用同口径的 total
    const timingCount = safeNum(sum.total);
    const isHourly = item.period === 'h';
    // 查询用客户端时间：日期和小时使用客户端时区转换
    const date = resolveDate ? resolveDate(item) : formatDate(item.time, tz);
    const hour = isHourly ? getHour(item.time, tz) : null;

    // ─── 1-segment channel: 全局 + 按日 + 时长 聚合 ───
    // 按 runnerType 筛选时只查询了 2 段 channel，汇总改由匹配的 2 段 channel 提供
    if (runnerTypeFilter || !runnerTypeName) {
      // 全局汇总
      result.totalTasks += count;
      result.byStatus.success += safeNum(sum.success);
      result.byStatus.failed += safeNum(sum.failed);
      result.byStatus.canceled += safeNum(sum.canceled);
      result.byType[typeName] = (result.byType[typeName] || 0) + count;

      // 全局时长
      result.duration.completedCount += count;
      result.duration.successCount += safeNum(sum.success);
      result.duration.failedCount += safeNum(sum.failed);
      result.duration.canceledCount += safeNum(sum.canceled);
      result.duration.sumWaiting += safeNum(sum.waitingTime);
      result.duration.sumExecution += safeNum(sum.executionTime);
      result.duration.sumTotal += safeNum(sum.totalTime);
      result.duration.countWithTiming += timingCount;
      if (timingCount > 0) accumDuration(ensureDurationAcc(result.duration.byType, typeName), timingCount, sum);

      // 按日汇总
      if (!result.dailyMap[date]) result.dailyMap[date] = createDailyMapEntry();
      const dm = result.dailyMap[date];
      dm.total += count;
      dm.byStatus.success += safeNum(sum.success);
      dm.byStatus.failed += safeNum(sum.failed);
      dm.byStatus.canceled += safeNum(sum.canceled);
      dm.byType[typeName] = (dm.byType[typeName] || 0) + count;

      // 按日时长
      if (!dailyDurationMap[date]) dailyDurationMap[date] = createDailyDurationEntry();
      const dd = dailyDurationMap[date];
      dd.completedCount += count;
      dd.successCount += safeNum(sum.success);
      dd.failedCount += safeNum(sum.failed);
      dd.canceledCount += safeNum(sum.canceled);
      dd.sumWaiting += safeNum(sum.waitingTime);
      dd.sumExecution += safeNum(sum.executionTime);
      dd.sumTotal += safeNum(sum.totalTime);
      dd.countWithTiming += timingCount;
      if (timingCount > 0) accumDuration(ensureDurationAcc(dd.byType, typeName), timingCount, sum);

      // 小时级趋势（仅 period='h'）
      if (isHourly) {
        mergeHourlyItem(result, { date, hour, typeName, runnerTypeName: null, count, sum });
      }
    }

    // ─── 2-segment channel: byRunnerType 聚合 ───
    if (runnerTypeName) {
      result.byRunnerType[runnerTypeName] = (result.byRunnerType[runnerTypeName] || 0) + count;

      if (timingCount > 0) {
        accumDuration(ensureDurationAcc(result.duration.byRunnerType, runnerTypeName), timingCount, sum);

        if (!result.duration.byTypeByRunnerType[runnerTypeName]) result.duration.byTypeByRunnerType[runnerTypeName] = {};
        accumDuration(ensureDurationAcc(result.duration.byTypeByRunnerType[runnerTypeName], typeName), timingCount, sum);

        // 按日 byRunnerType 时长（同一时间点的 1 段 / 2 段 channel 顺序不固定，不能依赖前者先建条目）
        if (!dailyDurationMap[date]) dailyDurationMap[date] = createDailyDurationEntry();
        {
          accumDuration(ensureDurationAcc(dailyDurationMap[date].byRunnerType, runnerTypeName), timingCount, sum);
          if (!dailyDurationMap[date].byTypeByRunnerType[runnerTypeName]) {
            dailyDurationMap[date].byTypeByRunnerType[runnerTypeName] = {};
          }
          accumDuration(ensureDurationAcc(dailyDurationMap[date].byTypeByRunnerType[runnerTypeName], typeName), timingCount, sum);
        }
      }

      // hourlyDetailMap（仅 period='h'）
      if (isHourly) {
        mergeHourlyItem(result, { date, hour, typeName, runnerTypeName, count, sum, includeSummary: false });
      }
    }
  }

  // 构建按日时长趋势
  result.durationTrend = Object.entries(dailyDurationMap)
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([date, dd]) => ({
      date,
      completedCount: dd.completedCount,
      successCount: dd.successCount,
      failedCount: dd.failedCount,
      canceledCount: dd.canceledCount,
      avgWaitingTime: computeAvg(dd.sumWaiting, dd.countWithTiming),
      avgExecutionTime: computeAvg(dd.sumExecution, dd.countWithTiming),
      avgTotalTime: computeAvg(dd.sumTotal, dd.countWithTiming),
      byType: Object.fromEntries(Object.entries(dd.byType).map(([n, td]) => [n, toAvgDuration(td)])),
      byRunnerType: Object.fromEntries(Object.entries(dd.byRunnerType).map(([n, rt]) => [n, toAvgDuration(rt)])),
      byTypeByRunnerType: Object.fromEntries(Object.entries(dd.byTypeByRunnerType).map(([rtName, types]) => [rtName, Object.fromEntries(Object.entries(types).map(([typeName, td]) => [typeName, toAvgDuration(td)]))]))
    }));

  return result;
};

const accumulateHourlyWindows = (result, hourSpecs, hourLists, runnerTypeFilter) => {
  hourSpecs.forEach((spec, index) => {
    for (const item of hourLists[index]) {
      const { type: typeName, runnerType: runnerTypeName } = parseChannel(item.channel);
      if (runnerTypeFilter && runnerTypeName !== runnerTypeFilter) continue;
      const sum = getSumData(item);
      const count = safeNum(sum.total);
      // 汇总（hourlyMap/statusMap/typeMap）来源与 parseStatList 保持一致：
      // 无过滤时由 1 段（全量）channel 提供，2 段只进 detailMap，避免双计；
      // 带 runnerType 过滤时 adapter 只产出 2 段 channel，此时这些明细就是过滤后的
      // 全量，必须同时进汇总 map，否则 hourlyTrend 全空（与 parseStatList:227 同口径）。
      const includeSummary = Boolean(runnerTypeFilter) || !runnerTypeName;
      mergeHourlyItem(result, { date: spec.date, hour: spec.hour, typeName, runnerTypeName, count, sum, includeSummary });
    }
  });
  return result;
};

// 汇总窗口（日/周/月桶）走 query.batch（数量少）；小时分布走引擎预聚合的 1h 单位桶
// query.buckets 一次读回，避免把长区间拆成上千个窗口逐个查询。
// 返回 summaryLists（与 summaryWindows 对齐）和累加后的小时分布。
const queryWindowsAndHourly = async (statisticsEngine, { summaryWindows, hourSpecs, type, runnerType, collector }) => {
  const summaryLists = await queryCompletedListBatch(
    statisticsEngine,
    summaryWindows.map(w => ({
      from: w.from,
      to: w.to,
      type,
      runnerType,
      period: w.period || 'd',
      time: w.time,
      collector
    }))
  );
  const hourLists = await queryCompletedListBuckets(statisticsEngine, { hourSpecs, type, runnerType, collector });
  const hourly = accumulateHourlyWindows(createHourlyAccumulator(), hourSpecs, hourLists, runnerType);
  return { summaryLists, hourly };
};

// 构建 todayDuration 结果
const buildDurationResult = d => ({
  completedCount: d.completedCount,
  successCount: d.successCount,
  failedCount: d.failedCount,
  canceledCount: d.canceledCount,
  avgWaitingTime: computeAvg(d.sumWaiting, d.countWithTiming),
  avgExecutionTime: computeAvg(d.sumExecution, d.countWithTiming),
  avgTotalTime: computeAvg(d.sumTotal, d.countWithTiming),
  byType: Object.fromEntries(Object.entries(d.byType).map(([n, td]) => [n, toAvgDuration(td)])),
  byRunnerType: Object.fromEntries(Object.entries(d.byRunnerType).map(([n, rt]) => [n, toAvgDuration(rt)])),
  byTypeByRunnerType: Object.fromEntries(Object.entries(d.byTypeByRunnerType).map(([rtName, types]) => [rtName, Object.fromEntries(Object.entries(types).map(([typeName, td]) => [typeName, toAvgDuration(td)]))]))
});

// 构建小时趋势数组（完整格式，供 history 接口使用）
const buildHourlyTrendArrays = parsed => {
  const hourlyTrend = [];
  const hourlyTrendByStatus = [];
  const hourlyTrendByType = [];
  const hourlyCompletionTrend = [];

  const dates = Object.keys(parsed.hourlyMap).sort();
  for (const date of dates) {
    const hoursMap = parsed.hourlyMap[date] || {};
    const statusMap = parsed.hourlyStatusMap[date] || {};
    const typeMap = parsed.hourlyTypeMap[date] || {};
    const detailMap = parsed.hourlyDetailMap[date] || {};

    const allHours = [...new Set([...Object.keys(hoursMap).map(Number), ...Object.keys(statusMap).map(Number), ...Object.keys(typeMap).map(Number), ...Object.keys(detailMap).map(Number)])].sort((a, b) => a - b);

    for (const hour of allHours) {
      const statuses = statusMap[hour] || {};
      hourlyTrend.push({
        date,
        hour,
        total: hoursMap[hour] || 0,
        success: statuses.success || 0,
        failed: statuses.failed || 0,
        canceled: statuses.canceled || 0
      });
      for (const [status, count] of Object.entries(statuses)) {
        if (count > 0) hourlyTrendByStatus.push({ date, hour, status, count });
      }
      const types = typeMap[hour] || {};
      for (const [typeName, count] of Object.entries(types)) {
        if (count > 0) hourlyTrendByType.push({ date, hour, type: typeName, count });
      }
    }

    for (const hour of Object.keys(detailMap)
      .map(Number)
      .sort((a, b) => a - b)) {
      const types = detailMap[hour] || {};
      for (const [typeName, runnerTypes] of Object.entries(types)) {
        for (const [runnerTypeName, detail] of Object.entries(runnerTypes)) {
          if (detail.total > 0) {
            hourlyCompletionTrend.push({
              date,
              hour,
              type: typeName,
              runnerType: runnerTypeName,
              totalCompleted: detail.total,
              successCount: detail.success,
              failedCount: detail.failed,
              canceledCount: detail.canceled
            });
          }
        }
      }
    }
  }

  return { hourlyTrend, hourlyTrendByStatus, hourlyTrendByType, hourlyCompletionTrend };
};

// 构建历史趋势数组：按桶 key 输出，无数据的桶补 0，保证时间轴连续
const buildDailyTrendArrays = (parsed, bucketKeys) => {
  const keys = bucketKeys || Object.keys(parsed.dailyMap).sort();
  const recentTrend = [];
  const recentTrendByStatus = [];
  const recentTrendByType = [];
  keys.forEach(date => {
    const d = parsed.dailyMap[date] || createDailyMapEntry();
    recentTrend.push({ date, count: d.total });
    COMPLETED_STATUSES.forEach(status => recentTrendByStatus.push({ date, status, count: d.byStatus[status] || 0 }));
    Object.entries(d.byType).forEach(([type, count]) => recentTrendByType.push({ date, type, count }));
  });
  return { recentTrend, recentTrendByStatus, recentTrendByType };
};

module.exports = {
  RANGE_MAP,
  BUCKET_KEY_FORMAT,
  COMPLETED_STATUSES,
  startOfBucket,
  buildRangeBuckets,
  formatDate,
  getHour,
  safeNum,
  getSumData,
  computeAvg,
  toAvgDuration,
  ensureDurationAcc,
  accumDuration,
  createDailyMapEntry,
  createDailyDurationEntry,
  createHourlyAccumulator,
  mergeHourlyItem,
  parseStatList,
  parseChannel,
  accumulateHourlyWindows,
  queryWindowsAndHourly,
  buildDailyTrendArrays,
  buildHourlyTrendArrays,
  buildDurationResult
};
