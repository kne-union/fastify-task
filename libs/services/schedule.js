const fp = require('fastify-plugin');
const { randomUUID } = require('node:crypto');
const getTaskServiceContext = require('../helpers/task-service-context');
const { getNextScheduleTime, getPrevScheduleTime } = require('../helpers/schedule');
const { normalizeListQuery, normalizeSortDirection } = require('../helpers/list-query');

/** setTimeout 最大延迟约 24.8 天，更远的节拍分段等待 */
const MAX_TIMEOUT = 2 ** 31 - 1;

/** 周期计划列表可排序字段：值为取排序时间的方法 */
const SCHEDULE_SORT_FIELDS = {
  nextRunAt: item => item.nextRunAt,
  lastRunAt: item => item.lastRun?.completedAt,
  endAt: item => item.endAt
};

const toTime = value => (value == null || value === '' ? null : new Date(value).getTime());

const inTimeRange = (value, range) => {
  if (!range || (!range.startTime && !range.endTime)) return true;
  const time = toTime(value);
  if (time == null) return false;
  return (!range.startTime || time >= toTime(range.startTime)) && (!range.endTime || time <= toTime(range.endTime));
};

/** filter：type、targetName（目标名称模糊匹配）、status（running / paused / ended / stopped）、lastRunStatus（success / failed / none 未执行过）、nextRunAt 时间区间 */
const filterSchedules = (list, filter = {}) => {
  const keyword = filter.targetName ? String(filter.targetName).toLowerCase() : null;
  return list.filter(
    item =>
      (!filter.type || item.type === filter.type) &&
      (!keyword ||
        String(item.name || '')
          .toLowerCase()
          .includes(keyword)) &&
      (!filter.status || item.status === filter.status) &&
      (!filter.lastRunStatus || (filter.lastRunStatus === 'none' ? !item.lastRun : item.lastRun?.status === filter.lastRunStatus)) &&
      inTimeRange(item.nextRunAt, filter.nextRunAt)
  );
};

/** 按 sort 依次比较，空值始终排在最后；未传 sort 时按下次执行时间升序 */
const sortSchedules = (list, sort) => {
  const entries = Object.entries(sort && Object.keys(sort).length > 0 ? sort : { nextRunAt: 'ASC' }).map(([key, direction]) => {
    if (!SCHEDULE_SORT_FIELDS[key]) {
      throw new Error(`不支持的排序字段:${key}`);
    }
    return [SCHEDULE_SORT_FIELDS[key], normalizeSortDirection(direction) === 'ASC' ? 1 : -1];
  });
  return [...list].sort((x, y) => {
    for (const [getValue, factor] of entries) {
      const a = toTime(getValue(x));
      const b = toTime(getValue(y));
      if (a === b) continue;
      if (a == null) return 1;
      if (b == null) return -1;
      return (a - b) * factor;
    }
    return 0;
  });
};

module.exports = fp(async (fastify, options) => {
  const context = getTaskServiceContext(fastify, options);
  const { models, Op } = context;
  const timers = new Map();
  let started = false;
  const memoryCache = new Map();
  const locks = new Map();

  /** 同一类型的节拍与刷新串行执行，避免「先查后建」的去重在并发时建出重复任务 */
  const withLock = (type, fn) => {
    const run = (locks.get(type) || Promise.resolve()).then(fn);
    const tail = run.catch(() => {});
    locks.set(type, tail);
    tail.then(() => {
      if (locks.get(type) === tail) locks.delete(type);
    });
    return run;
  };

  /**
   * 回源数据缓存：使用全局唯一的 fastify.KVCache（业务提前注册或由 options.kvCache 注册，可多实例共享）；
   * 都没有时退回进程内存（仅适用单实例）。读写都做 JSON 序列化，两种存储行为一致。
   */
  const cache = {
    get: async key => {
      if (fastify.KVCache) return fastify.KVCache.get(key);
      return memoryCache.has(key) ? JSON.parse(memoryCache.get(key)) : null;
    },
    set: async (key, value) => {
      if (fastify.KVCache) return fastify.KVCache.set(key, value);
      memoryCache.set(key, JSON.stringify(value));
    },
    del: async key => {
      if (fastify.KVCache) return fastify.KVCache.del(key);
      memoryCache.delete(key);
    }
  };

  const getCacheKey = type => `fastify-task:${options.name}:schedule:${type}`;

  const instanceId = randomUUID();
  let lockWarned = false;

  const canAcquire = () => typeof fastify.KVCache?.acquire === 'function';

  /**
   * 定时巡检前抢锁，多实例同一节拍只有抢到的实例执行。锁 key 不含节拍时间，ttl 取到下一节拍间隔的一半后自动失效，
   * 可容忍实例间不超过半个间隔的时钟偏差。没有 KVCache.acquire 时每个实例都执行；抢锁出错时跳过本轮，宁可少一轮也不重复建任务。
   */
  const acquireTick = async ({ type, tickAt, nextTickAt }) => {
    if (!canAcquire()) return true;
    const ttl = Math.max(1, Math.floor((nextTickAt - tickAt) / 2000));
    try {
      return await fastify.KVCache.acquire(`fastify-task:${options.name}:schedule-lock:${type}`, { instanceId, tickAt: new Date(tickAt).toISOString() }, ttl);
    } catch (e) {
      fastify.log.error({ err: e, type }, '周期任务巡检抢锁失败，跳过本轮');
      return false;
    }
  };

  const getScheduledDeclarations = () => Object.values(context.options.taskRegistry || {}).filter(declaration => declaration.schedule && typeof declaration.query === 'function');

  const buildScheduleKey = ({ type, targetType, targetId, tickAt }) => [type, targetType == null ? '' : targetType, targetId == null ? '' : targetId, new Date(tickAt).toISOString()].join('|');

  /** 按 options.scheduleKey 精确去重（数据库侧 JSON 路径查询）；已取消的任务不参与去重，便于业务取消后按同一节拍重建 */
  const findScheduledTask = async ({ type, targetType, targetId, scheduleKey }) => {
    const [task] = await models.task.findAll({
      where: {
        type,
        targetType: targetType == null ? null : targetType,
        targetId: targetId == null ? null : targetId,
        status: { [Op.ne]: 'canceled' },
        'options.scheduleKey': scheduleKey
      },
      limit: 1
    });
    return task || null;
  };

  const matchTarget = (item, { targetType, targetId }) => (targetType == null || item.targetType === targetType) && (targetId == null || String(item.targetId) === String(targetId));

  const isBlank = value => value == null || value === '';

  const toTarget = ({ targetType, targetId } = {}) => ({
    targetType: isBlank(targetType) ? null : targetType,
    targetId: isBlank(targetId) ? null : String(targetId)
  });

  /** 目标为空的计划代表任务声明自身（整个任务类型） */
  const isTypeTarget = target => {
    const { targetType, targetId } = toTarget(target);
    return targetType == null && targetId == null;
  };

  const planKey = target => {
    const { targetType, targetId } = toTarget(target);
    return `${targetType ?? ''}|${targetId ?? ''}`;
  };

  const toDate = value => {
    if (isBlank(value)) return null;
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? null : date;
  };

  /** 条目的结束时间：优先 item.endAt，否则取 item.schedule.endAt */
  const getItemEndAt = item => toDate(item.endAt !== undefined ? item.endAt : item.schedule?.endAt);

  const findPlans = async (type, target = {}) => {
    const { targetType, targetId } = toTarget(target);
    return models.schedulePlan.findAll({
      where: Object.assign({ type }, targetType == null ? {} : { targetType }, targetId == null ? {} : { targetId })
    });
  };

  const findPlan = async (type, target) => {
    const [plan] = await models.schedulePlan.findAll({ where: Object.assign({ type }, toTarget(target)), limit: 1 });
    return plan || null;
  };

  /**
   * 按本轮 query 结果同步周期计划表（只同步 target 范围内的计划）：
   * 返回的目标创建或更新计划，过了结束时间的标为已结束，已暂停的保持暂停只更新数据；
   * 本轮没有返回的目标（项目结束、关闭或关掉提醒）标为已结束，仍保留在列表里。任务声明自身那一行不会被标为已结束。
   */
  const syncPlans = async ({ declaration, list, target, now }) => {
    const plans = await findPlans(declaration.type, target);
    const byKey = new Map(plans.map(plan => [planKey(plan), plan]));
    const seen = new Set();
    for (const item of list) {
      const key = planKey(item);
      if (seen.has(key)) continue;
      seen.add(key);
      const plan = byKey.get(key);
      const endAt = getItemEndAt(item);
      const runAt = toDate(item.runAt);
      const ended = endAt != null && endAt.getTime() <= now;
      const status = ended ? 'ended' : plan?.status === 'paused' ? 'paused' : 'running';
      const values = {
        name: item.name ?? plan?.name ?? null,
        schedule: item.schedule === undefined ? declaration.schedule : item.schedule,
        endAt,
        nextRunAt: status === 'running' ? runAt : null,
        status,
        endedAt: status === 'ended' ? plan?.endedAt || new Date(now) : null
      };
      if (status !== 'paused') Object.assign(values, { pausedAt: null, pausedUserId: null });
      if (plan) {
        await plan.update(values);
      } else {
        byKey.set(key, await models.schedulePlan.create(Object.assign({ type: declaration.type }, toTarget(item), values)));
      }
    }
    for (const plan of plans) {
      if (seen.has(planKey(plan)) || plan.status === 'ended' || isTypeTarget(plan)) continue;
      await plan.update({ status: 'ended', nextRunAt: null, endedAt: new Date(now), pausedAt: null, pausedUserId: null });
    }
    return byKey;
  };

  const resolveScheduledDeclaration = type => {
    const declaration = context.resolveTaskDeclaration(type);
    if (!declaration?.schedule || typeof declaration.query !== 'function') {
      throw new Error(`任务 ${type} 未配置 schedule/query`);
    }
    return declaration;
  };

  const loadScheduleData = async declaration => {
    const data = await declaration.source({ fastify, type: declaration.type });
    const value = JSON.parse(JSON.stringify({ loadedAt: new Date().toISOString(), data: data === undefined ? null : data }));
    await cache.set(getCacheKey(declaration.type), value);
    return value.data;
  };

  /** 读取声明 source 的回源数据：命中且未超过 sourceTtl 时直接返回，否则（首次、缓存被清或已过期）回源并写缓存；未声明 source 返回 undefined */
  const getScheduleData = async ({ type } = {}) => {
    const declaration = resolveScheduledDeclaration(type);
    if (typeof declaration.source !== 'function') return undefined;
    const cached = await cache.get(getCacheKey(declaration.type));
    const expired = cached && declaration.sourceTtl != null && Date.now() - new Date(cached.loadedAt).getTime() >= declaration.sourceTtl * 1000;
    return cached && !expired ? cached.data : loadScheduleData(declaration);
  };

  /**
   * 业务数据变化后调用：回源刷新缓存，取消（指定目标或全部）尚未到期的周期任务，再立即扫描一次按最新数据创建任务；
   * 指定目标时只重建该目标的任务，其他目标的任务保持不动。
   * 已到期等待执行的任务不取消，照常执行；回源失败时清掉缓存并直接返回，不取消任何任务。
   * 运行期错误只记日志并写入结果的 error，不抛出；type 未配置 schedule/query 属于配置错误，会抛出。
   */
  const refreshSchedule = async ({ type, targetType, targetId } = {}) => {
    const declaration = resolveScheduledDeclaration(type);
    return withLock(declaration.type, async () => {
      const result = { type: declaration.type, refreshed: false, canceled: 0, tick: null, error: null };
      if (typeof declaration.source === 'function') {
        try {
          await loadScheduleData(declaration);
          result.refreshed = true;
        } catch (e) {
          result.error = e.message;
          fastify.log.error({ err: e, type: declaration.type }, '周期任务回源失败');
          await cache.del(getCacheKey(declaration.type)).catch(() => {});
          return result;
        }
      }
      try {
        const pending = await models.task.findAll({
          where: Object.assign({ type: declaration.type, status: 'pending', startTime: { [Op.gt]: new Date() } }, targetType == null ? {} : { targetType }, targetId == null ? {} : { targetId })
        });
        for (const task of pending.filter(item => item.options?.scheduleKey)) {
          await fastify[options.name].services.cancel({ id: task.id });
          result.canceled += 1;
        }
        result.tick = await runTick({ declaration, target: { targetType, targetId } });
      } catch (e) {
        result.error = e.message;
        fastify.log.error({ err: e, type: declaration.type, targetId }, '周期任务刷新失败');
      }
      return result;
    });
  };

  /**
   * 执行一个节拍：调用声明的 query（声明了 source 时 data 为缓存的回源数据），按返回条目逐个创建 system 任务。
   * 条目带 runAt 时任务在 runAt 执行，并按 runAt 去重（可提前预建下一次执行的任务）；否则立即执行，按本节拍去重。
   * 同一时间同一 targetType+targetId 只创建一次（options.scheduleKey 去重）。
   * 每轮先同步周期计划表（见 syncPlans）；已暂停的计划（或整个类型已暂停）跳过计入 paused，已结束的跳过计入 ended。
   * 传入 target 时 query 可据 targetType/targetId 只查该目标，返回的其他目标条目也会被忽略。
   */
  const runTick = async ({ declaration, tickAt = Date.now(), prevTickAt, target = {} }) => {
    const tickTime = new Date(tickAt).getTime();
    const prevTime = prevTickAt != null ? new Date(prevTickAt).getTime() : getPrevScheduleTime(declaration.schedule, tickTime);
    const items = await declaration.query({
      fastify,
      type: declaration.type,
      tickAt: new Date(tickTime),
      prevTickAt: new Date(prevTime),
      schedule: declaration.schedule,
      targetType: target.targetType,
      targetId: target.targetId,
      data: await getScheduleData({ type: declaration.type })
    });
    const list = Array.isArray(items) ? items.filter(item => item && typeof item === 'object' && matchTarget(item, target)) : [];
    const plans = await syncPlans({ declaration, list, target, now: Date.now() });
    const typePlan = isTypeTarget(target) ? plans.get(planKey({})) : await findPlan(declaration.type, {});
    const result = { type: declaration.type, tickAt: new Date(tickTime), prevTickAt: new Date(prevTime), total: list.length, created: [], skipped: 0, paused: 0, ended: 0, failed: 0 };
    for (const item of list) {
      const plan = plans.get(planKey(item));
      if (plan?.status === 'ended') {
        result.ended += 1;
        continue;
      }
      if (plan?.status === 'paused' || typePlan?.status === 'paused') {
        result.paused += 1;
        continue;
      }
      try {
        const runAt = item.runAt == null ? null : new Date(item.runAt).getTime();
        if (runAt != null && Number.isNaN(runAt)) {
          throw new Error('runAt 必须是有效时间');
        }
        const scheduledTime = runAt == null ? tickTime : runAt;
        const scheduleKey = buildScheduleKey({ type: declaration.type, targetType: item.targetType, targetId: item.targetId, tickAt: scheduledTime });
        if (
          await findScheduledTask({
            type: declaration.type,
            targetType: item.targetType,
            targetId: item.targetId,
            scheduleKey
          })
        ) {
          result.skipped += 1;
          continue;
        }
        const task = await context.create({
          runnerType: 'system',
          type: declaration.type,
          scriptName: item.scriptName,
          targetType: item.targetType,
          targetId: item.targetId,
          userId: item.userId,
          priority: item.priority,
          maxRetries: item.maxRetries,
          timeout: item.timeout,
          delay: runAt == null ? 0 : Math.max(0, Math.ceil((runAt - Date.now()) / 1000)),
          input: Object.assign({}, item.input, item.name != null ? { name: item.name } : {}),
          options: Object.assign({}, item.options, {
            schedule: item.schedule === undefined ? declaration.schedule : item.schedule,
            scheduleKey,
            scheduledAt: new Date(scheduledTime).toISOString()
          })
        });
        result.created.push(task.id);
      } catch (e) {
        result.failed += 1;
        fastify.log.error({ err: e, type: declaration.type, targetId: item.targetId }, '周期任务创建失败');
      }
    }
    return result;
  };

  const scheduleTick = async ({ type, tickAt, prevTickAt } = {}) => {
    const declaration = resolveScheduledDeclaration(type);
    return withLock(declaration.type, () => runTick({ declaration, tickAt, prevTickAt }));
  };

  const startSchedule = ({ type }) => {
    if (timers.has(type)) return;
    const state = { timer: null };
    timers.set(type, state);
    const wait = (at, onTime) => {
      const delay = at - Date.now();
      state.timer = setTimeout(() => (delay > MAX_TIMEOUT ? wait(at, onTime) : onTime()), Math.max(0, Math.min(delay, MAX_TIMEOUT)));
      if (typeof state.timer.unref === 'function') state.timer.unref();
    };
    // 每次排期都读取最新声明，append override 后按新的 schedule 计算节拍
    const plan = from => {
      const declaration = context.resolveTaskDeclaration(type);
      if (!declaration?.schedule || typeof declaration.query !== 'function') {
        timers.delete(type);
        return;
      }
      const next = getNextScheduleTime(declaration.schedule, from);
      wait(next, async () => {
        try {
          if (await acquireTick({ type, tickAt: next, nextTickAt: getNextScheduleTime(declaration.schedule, next) })) {
            await scheduleTick({ type, tickAt: next });
          }
        } catch (e) {
          fastify.log.error({ err: e, type }, '周期任务查询失败');
        }
        // 执行超过一个节拍时跳过错过的节拍
        if (timers.get(type) === state) plan(Math.max(next, Date.now()));
      });
    };
    plan(Date.now());
  };

  /** ifStarted 为 true 时只在已启动过的情况下补启新声明的定时器（append 注册后调用） */
  const startSchedules = ({ ifStarted = false } = {}) => {
    if (ifStarted && !started) return [...timers.keys()];
    started = true;
    getScheduledDeclarations().forEach(startSchedule);
    if (!lockWarned && timers.size > 0 && !canAcquire()) {
      lockWarned = true;
      fastify.log.warn('fastify.KVCache 未注册或不支持 acquire（需 @kne/fastify-kv-cache >= 0.1.2），多实例部署时每个实例都会执行周期巡检，可能重复巡检');
    }
    return [...timers.keys()];
  };

  const stopSchedules = () => {
    started = false;
    timers.forEach(state => clearTimeout(state.timer));
    timers.clear();
  };

  /** 最近一次执行结束的周期任务；不传目标时取该类型任意目标 */
  const findLastRun = async ({ type, targetType, targetId }) => {
    const [task] = await models.task.findAll({
      where: Object.assign({ type, status: { [Op.in]: ['success', 'failed'] }, 'options.scheduleKey': { [Op.ne]: null } }, targetType == null ? {} : { targetType }, targetId == null ? {} : { targetId }),
      order: [['completedAt', 'DESC']],
      limit: 1
    });
    return task ? { taskId: task.id, status: task.status, completedAt: task.completedAt } : null;
  };

  /** 已暂停的计划不再生成新任务，下次执行只看已建好、尚未执行的周期任务 */
  const findPendingRunAt = async ({ type, targetType, targetId }) => {
    const [task] = await models.task.findAll({
      where: Object.assign({ type, status: 'pending', 'options.scheduleKey': { [Op.ne]: null } }, targetType == null ? {} : { targetType }, targetId == null ? {} : { targetId }),
      order: [['startTime', 'ASC']],
      limit: 1
    });
    return task?.startTime ? new Date(task.startTime).toISOString() : null;
  };

  /**
   * 暂停周期计划：之后的节拍不再为该目标生成新任务，已生成的任务不受影响、照常执行；不传目标时暂停整个任务类型。
   * 已结束的计划不能暂停；重复暂停不报错。
   */
  const pauseSchedule = async ({ type, targetType, targetId, userId } = {}) => {
    const declaration = resolveScheduledDeclaration(type);
    const target = toTarget({ targetType, targetId });
    return withLock(declaration.type, async () => {
      const plan = await findPlan(declaration.type, target);
      const values = { status: 'paused', pausedAt: new Date(), pausedUserId: userId ?? null, nextRunAt: null };
      if (!plan) {
        if (!isTypeTarget(target)) throw new Error('周期计划不存在');
        await models.schedulePlan.create(Object.assign({ type: declaration.type, schedule: declaration.schedule }, target, values));
      } else if (plan.status === 'ended') {
        throw new Error('已结束的周期计划不能暂停');
      } else if (plan.status !== 'paused') {
        await plan.update(values);
      }
      return Object.assign({ type: declaration.type, status: 'paused' }, target);
    });
  };

  /**
   * 启动已暂停的周期计划：恢复为运行中并立即为该目标扫描一次，补建下一次任务（已存在的任务按 scheduleKey 去重，不会重复创建）。
   * 已结束的计划不能启动；扫描出错只记日志并写入结果的 error，不抛出。
   */
  const resumeSchedule = async ({ type, targetType, targetId } = {}) => {
    const declaration = resolveScheduledDeclaration(type);
    const target = toTarget({ targetType, targetId });
    return withLock(declaration.type, async () => {
      const plan = await findPlan(declaration.type, target);
      if (!plan) throw new Error('周期计划不存在');
      if (plan.status === 'ended') throw new Error('已结束的周期计划不能启动');
      if (plan.status === 'paused') await plan.update({ status: 'running', pausedAt: null, pausedUserId: null });
      const result = Object.assign({ type: declaration.type, status: 'running', tick: null, error: null }, target);
      try {
        result.tick = await runTick({ declaration, target });
      } catch (e) {
        result.error = e.message;
        fastify.log.error({ err: e, type: declaration.type, targetId: target.targetId }, '周期计划启动后扫描失败');
      }
      return result;
    });
  };

  /**
   * 周期计划列表：读取周期计划表（由周期扫描同步），不调用 query、不创建任务；只列出各目标的计划，
   * 周期扫描本身只是保底机制不单独成行，仅在整个任务类型被暂停时列出类型那一行（便于启动）。
   * status：running 运行中 / paused 已暂停 / ended 已结束 / stopped 当前进程定时器未启动。
   * 已暂停时下次执行为已生成、尚未执行的任务时间（没有则为空），已结束为空。
   * 支持 filter / sort（同 list 的结构与扁平 query 参数），见 filterSchedules / sortSchedules。
   */
  const listSchedules = async (query = {}) => {
    const { filter, sort } = normalizeListQuery(query);
    const toIso = value => (value ? new Date(value).toISOString() : null);
    const groups = await Promise.all(
      getScheduledDeclarations().map(async declaration => {
        const { type, namespace, taskName, schedule } = declaration;
        const running = timers.has(type);
        const base = { type, namespace, taskName, running };
        const plans = await findPlans(type);
        const typePaused = plans.some(plan => isTypeTarget(plan) && plan.status === 'paused');
        return Promise.all(
          plans
            .filter(plan => !isTypeTarget(plan) || plan.status === 'paused')
            .map(async plan => {
              const target = toTarget(plan);
              const isType = isTypeTarget(target);
              const selfPaused = plan.status === 'paused';
              const status = plan.status === 'ended' ? 'ended' : selfPaused || typePaused ? 'paused' : running ? 'running' : 'stopped';
              let nextRunAt = null;
              if (status === 'running') nextRunAt = toIso(plan.nextRunAt);
              if (status === 'paused') nextRunAt = await findPendingRunAt(Object.assign({ type }, target));
              return Object.assign({}, base, target, {
                id: [type, target.targetType ?? '', target.targetId ?? ''].join('|'),
                name: plan.name ?? null,
                schedule: plan.schedule || schedule,
                endAt: toIso(plan.endAt),
                status,
                pauseScope: status !== 'paused' ? null : selfPaused && !isType ? 'target' : 'type',
                pausedAt: toIso(selfPaused ? plan.pausedAt : null),
                endedAt: toIso(plan.endedAt),
                nextRunAt,
                lastRun: await findLastRun(Object.assign({ type }, target))
              });
            })
        );
      })
    );
    return sortSchedules(filterSchedules(groups.flat(), filter), sort);
  };

  fastify.addHook('onReady', async () => {
    if (!fastify.KVCache && getScheduledDeclarations().some(declaration => typeof declaration.source === 'function')) {
      fastify.log.warn('未注册 fastify.KVCache，周期任务回源缓存使用进程内存，仅适用于单实例部署');
    }
  });

  fastify.addHook('onClose', async () => {
    stopSchedules();
  });

  Object.assign(fastify[options.name].services, {
    scheduleTick,
    getScheduleData,
    refreshSchedule,
    startSchedules,
    stopSchedules,
    listSchedules,
    pauseSchedule,
    resumeSchedule
  });
});
