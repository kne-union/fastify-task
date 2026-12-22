const dayjs = require('dayjs');
const utc = require('dayjs/plugin/utc');
const timezonePlugin = require('dayjs/plugin/timezone');
const { CronExpressionParser } = require('cron-parser');

dayjs.extend(utc);
dayjs.extend(timezonePlugin);

/** schedule.unit → [dayjs 单位, 倍数]；天及以上按日历加减，月末自动落到当月最后一天 */
const SCHEDULE_UNITS = {
  minute: ['minute', 1],
  hour: ['hour', 1],
  day: ['day', 1],
  week: ['day', 7],
  month: ['month', 1],
  quarter: ['month', 3],
  year: ['year', 1]
};

/** 未指定 anchorAt 时的节拍起点（所在时区 1970-01-01 00:00），保证多实例、重启后节拍一致 */
const DEFAULT_ANCHOR = '1970-01-01T00:00:00';

/** 字符串末尾带 Z 或 ±HH:mm 偏移 */
const OFFSET_REG = /(Z|[+-]\d{2}:?\d{2})$/i;

/** 不带偏移的 anchorAt 字符串按 timezone 解析，避免随宿主时区漂移；带偏移、Date、时间戳按绝对时间解析 */
const parseAnchorAt = (anchorAt, timezone) => {
  if (typeof anchorAt === 'string' && timezone && !OFFSET_REG.test(anchorAt.trim())) {
    try {
      const time = dayjs.tz(anchorAt.trim(), timezone);
      return time.isValid() ? time.valueOf() : NaN;
    } catch (e) {
      return NaN;
    }
  }
  return new Date(anchorAt).getTime();
};

const assertTimezone = (timezone, label) => {
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: timezone });
  } catch (e) {
    throw new Error(`${label}.timezone 无效:${timezone}`);
  }
};

const cronIterator = (schedule, from) =>
  CronExpressionParser.parse(schedule.cron, Object.assign({ currentDate: new Date(from) }, schedule.timezone ? { tz: schedule.timezone } : {}));

/**
 * 周期配置，两种模式二选一：
 * - 间隔：{ every, unit, anchorAt? }，节拍 = anchorAt + k × every × unit
 * - cron：{ cron }
 * timezone 可选（cron 解析、默认 anchorAt 与天以上的日历加减都按它计算）。
 */
const normalizeSchedule = (schedule, label = 'schedule') => {
  if (typeof schedule !== 'object' || Array.isArray(schedule) || schedule === null) {
    throw new Error(`${label} 必须是对象`);
  }
  const { every, unit, cron, timezone, anchorAt } = schedule;
  const result = {};
  if (timezone != null) {
    assertTimezone(timezone, label);
    result.timezone = timezone;
  }
  if (cron != null) {
    if (every != null || unit != null || anchorAt != null) {
      throw new Error(`${label}.cron 与 every/unit/anchorAt 不能同时设置`);
    }
    if (typeof cron !== 'string' || !cron.trim()) {
      throw new Error(`${label}.cron 必须是非空字符串`);
    }
    result.cron = cron.trim();
    try {
      cronIterator(result, Date.now()).next();
    } catch (e) {
      throw new Error(`${label}.cron 无效:${e.message}`);
    }
    return result;
  }
  if (!Number.isInteger(every) || every < 1) {
    throw new Error(`${label}.every 必须为正整数`);
  }
  if (!SCHEDULE_UNITS[unit]) {
    throw new Error(`${label}.unit 只能是 ${Object.keys(SCHEDULE_UNITS).join(' / ')}`);
  }
  Object.assign(result, { every, unit });
  if (anchorAt != null) {
    const time = parseAnchorAt(anchorAt, result.timezone);
    if (anchorAt === '' || !Number.isFinite(time)) {
      throw new Error(`${label}.anchorAt 必须是有效时间`);
    }
    result.anchorAt = new Date(time).toISOString();
  }
  return result;
};

const getAnchor = schedule => {
  if (schedule.anchorAt) {
    return schedule.timezone ? dayjs(schedule.anchorAt).tz(schedule.timezone) : dayjs(schedule.anchorAt);
  }
  return schedule.timezone ? dayjs.tz(DEFAULT_ANCHOR, schedule.timezone) : dayjs(DEFAULT_ANCHOR);
};

/** 间隔模式：返回第一个满足 test(time) 的节拍下标（从 anchor 推算，不逐轮累加，避免月末漂移） */
const WALL_FORMAT = 'YYYY-MM-DDTHH:mm:ss.SSS';
const UNIT_MS = { minute: 60 * 1000, hour: 60 * 60 * 1000 };

/**
 * 第 index 个节拍的绝对时间：分钟/小时按绝对时长；天及以上在 timezone 的墙上时间做日历加减再换回绝对时间
 * （dayjs tz 实例直接 add 会受宿主时区夏令时影响）。
 */
const createTimeAt = (schedule, anchor, unit, step) => {
  if (UNIT_MS[unit]) {
    const base = anchor.valueOf();
    return index => base + index * step * UNIT_MS[unit];
  }
  if (schedule.timezone) {
    const wall = dayjs.utc(anchor.format(WALL_FORMAT));
    return index => dayjs.tz(wall.add(index * step, unit).format(WALL_FORMAT), schedule.timezone).valueOf();
  }
  return index => anchor.add(index * step, unit).valueOf();
};

const findIntervalIndex = (schedule, at) => {
  const [unit, factor] = SCHEDULE_UNITS[schedule.unit];
  const step = schedule.every * factor;
  const anchor = getAnchor(schedule);
  const timeAt = createTimeAt(schedule, anchor, unit, step);
  let index = Math.floor(dayjs(at).diff(dayjs(anchor.valueOf()), unit) / step);
  while (timeAt(index - 1) > at) index -= 1;
  while (timeAt(index) <= at) index += 1;
  return { index, timeAt };
};

/** 严格晚于 from 的下一个节拍（毫秒） */
const getNextScheduleTime = (schedule, from = Date.now()) => {
  if (schedule.cron) {
    return cronIterator(schedule, from).next().getTime();
  }
  const { index, timeAt } = findIntervalIndex(schedule, from);
  return timeAt(index);
};

/** 严格早于 at 的上一个节拍（毫秒） */
const getPrevScheduleTime = (schedule, at) => {
  if (schedule.cron) {
    return cronIterator(schedule, at).prev().getTime();
  }
  const { index, timeAt } = findIntervalIndex(schedule, at - 1);
  return timeAt(index - 1);
};

module.exports = {
  SCHEDULE_UNITS,
  normalizeSchedule,
  getNextScheduleTime,
  getPrevScheduleTime
};
