const path = require('node:path');
const fs = require('fs-extra');
const crypto = require('node:crypto');
const { normalizeSchedule } = require('./schedule');

const CONTEXT_KEY = Symbol.for('@kne/fastify-task.serviceContext');
const TERMINAL_STATUSES = ['success', 'failed', 'canceled'];
const ACTIVE_STATUSES = ['pending', 'running', 'waiting'];
const SCRIPT_NAME_REG = /^[A-Za-z0-9_-]+$/;
const DEFAULT_SOURCE_TTL = 3600;

const createContext = (fastify, options) => {
  const { models } = fastify[options.name];
  const { Op } = fastify.sequelize.Sequelize;
  const mainNamespace = options.name;
  options.taskRegistry = options.taskRegistry || {};

  const collectTaskStatistics = async task => {
    if (task.reload && typeof task.reload === 'function') {
      await task.reload();
    }
    // errorHandler 重试会把任务改回 pending，此时任务未结束，等最终结束时再采集
    if (!TERMINAL_STATUSES.includes(task.status)) return;
    const completedAt = task.completedAt || new Date();
    const createdAt = task.createdAt;
    const startedAt = task.startedAt;
    let waitingTime = 0;
    let executionTime = 0;
    let totalTime = 0;
    let hasTiming = false;

    if (createdAt && completedAt) {
      totalTime = new Date(completedAt).getTime() - new Date(createdAt).getTime();
      if (startedAt) {
        waitingTime = new Date(startedAt).getTime() - new Date(createdAt).getTime();
        executionTime = new Date(completedAt).getTime() - new Date(startedAt).getTime();
      } else {
        executionTime = totalTime;
      }
      hasTiming = totalTime > 0;
    }

    const completedHour = new Date(completedAt).getHours();
    const channel = `${task.type}:${task.runnerType || 'manual'}:${completedHour}`;
    const status = task.status || 'unknown';

    const data = { total: 1, [status]: 1 };
    const unit = { total: 'count', [status]: 'count' };
    if (hasTiming) {
      Object.assign(data, { waitingTime, executionTime, totalTime });
      Object.assign(unit, { waitingTime: 'ms', executionTime: 'ms', totalTime: 'ms' });
    }
    fastify[`${options.name}Statistics`].services
      .collect({
        channel,
        data,
        unit,
        time: completedAt
      })
      .catch(e => {
        fastify.log.error(`采集任务统计数据失败: ${e.message}`);
      });
  };

  const generateSignature = ({ secret, id, data }) => {
    const dataToSign = `${id}|${typeof data === 'string' ? data : JSON.stringify(data)}`;
    const hmac = crypto.createHmac('sha256', secret);
    hmac.update(dataToSign);
    return hmac.digest('hex');
  };

  const verifySignature = ({ secret, id, data, signature }) => {
    if (!secret) return true;
    const expectedSignature = generateSignature({ secret, id, data });
    if (typeof signature !== 'string' || signature.length !== expectedSignature.length) {
      return false;
    }
    return crypto.timingSafeEqual(Buffer.from(signature), Buffer.from(expectedSignature));
  };

  const validateScriptName = scriptName => {
    if (scriptName == null) return;
    if (typeof scriptName !== 'string' || !SCRIPT_NAME_REG.test(scriptName)) {
      throw new Error('scriptName 只能包含字母、数字、下划线或中划线');
    }
  };

  const normalizeDirs = ({ dir, dirs } = {}) => {
    const list = [];
    if (dir) list.push(dir);
    if (Array.isArray(dirs)) list.push(...dirs);
    return [...new Set(list.filter(Boolean))];
  };

  const splitTaskName = type => {
    const index = String(type || '').indexOf('.');
    if (index === -1) {
      return { namespace: null, taskName: type };
    }
    return {
      namespace: String(type).slice(0, index),
      taskName: String(type).slice(index + 1)
    };
  };

  const getRegistryKey = ({ namespace, taskName }) => {
    return namespace === mainNamespace ? taskName : `${namespace}.${taskName}`;
  };

  const assertNonNegativeInteger = (taskName, field, value) => {
    if (value != null && (!Number.isInteger(value) || value < 0)) {
      throw new Error(`任务 ${taskName} 的 ${field} 必须是非负整数`);
    }
  };

  const normalizeTaskConfig = (taskName, config) => {
    if (typeof config === 'function') {
      return { handler: config };
    }
    if (config && typeof config === 'object' && !Array.isArray(config)) {
      const { handler, errorHandler, cancelHandler, next, recoverRunningTaskAfter, recoverRunningMaxRetries, schedule, query, source, sourceTtl } = config;
      if (handler != null && typeof handler !== 'function') {
        throw new Error(`任务 ${taskName} 的 handler 必须是一个函数`);
      }
      if (errorHandler != null && typeof errorHandler !== 'function') {
        throw new Error(`任务 ${taskName} 的 errorHandler 必须是一个函数`);
      }
      if (cancelHandler != null && typeof cancelHandler !== 'function') {
        throw new Error(`任务 ${taskName} 的 cancelHandler 必须是一个函数`);
      }
      assertNonNegativeInteger(taskName, 'recoverRunningTaskAfter', recoverRunningTaskAfter);
      assertNonNegativeInteger(taskName, 'recoverRunningMaxRetries', recoverRunningMaxRetries);
      if (schedule != null && typeof query !== 'function') {
        throw new Error(`任务 ${taskName} 配置了 schedule 时 query 必须是一个函数`);
      }
      if (query != null && schedule == null) {
        throw new Error(`任务 ${taskName} 配置了 query 时必须同时配置 schedule`);
      }
      if (source != null && (typeof source !== 'function' || schedule == null)) {
        throw new Error(`任务 ${taskName} 的 source 必须是函数且需同时配置 schedule`);
      }
      assertNonNegativeInteger(taskName, 'sourceTtl', sourceTtl);
      if (sourceTtl != null && source == null) {
        throw new Error(`任务 ${taskName} 配置了 sourceTtl 时必须同时配置 source`);
      }
      return {
        handler,
        errorHandler,
        cancelHandler,
        next,
        recoverRunningTaskAfter,
        recoverRunningMaxRetries,
        schedule: schedule == null ? null : normalizeSchedule(schedule, `任务 ${taskName} 的 schedule`),
        query,
        source,
        sourceTtl: source == null ? sourceTtl : (sourceTtl ?? DEFAULT_SOURCE_TTL)
      };
    }
    throw new Error(`任务 ${taskName} 的 handler 必须是一个函数`);
  };

  const registerTaskDeclaration = ({ namespace = mainNamespace, taskName, dirs, scriptName, config, override = false, syncLegacyTask = true, useGlobalDirs = false }) => {
    const normalizedConfig = normalizeTaskConfig(taskName, config);
    const registryKey = getRegistryKey({ namespace, taskName });
    if (!override && options.taskRegistry[registryKey]) {
      return { skipped: true, declaration: options.taskRegistry[registryKey] };
    }
    const declaration = {
      namespace,
      taskName,
      type: registryKey,
      dirs: dirs && dirs.length > 0 ? dirs : options.dirs,
      useGlobalDirs,
      scriptName: scriptName || (namespace === mainNamespace ? options.scriptName : 'index'),
      handler: normalizedConfig.handler,
      errorHandler: normalizedConfig.errorHandler,
      cancelHandler: normalizedConfig.cancelHandler,
      next: normalizedConfig.next,
      recoverRunningTaskAfter: normalizedConfig.recoverRunningTaskAfter,
      recoverRunningMaxRetries: normalizedConfig.recoverRunningMaxRetries,
      schedule: normalizedConfig.schedule || null,
      query: normalizedConfig.query,
      source: normalizedConfig.source,
      sourceTtl: normalizedConfig.sourceTtl
    };
    options.taskRegistry[registryKey] = declaration;
    if (syncLegacyTask && declaration.handler) {
      options.task[registryKey] = declaration.handler;
      if (namespace === mainNamespace) {
        options.task[taskName] = declaration.handler;
      }
    }
    return { skipped: false, declaration };
  };

  const getLegacyDeclaration = type => {
    const config = options.task[type];
    if (typeof config !== 'function' && !(config && typeof config === 'object' && !Array.isArray(config))) {
      return null;
    }
    const { taskName } = splitTaskName(type);
    return registerTaskDeclaration({
      namespace: mainNamespace,
      taskName,
      dirs: options.dirs,
      scriptName: options.scriptName,
      config,
      override: true,
      syncLegacyTask: false,
      useGlobalDirs: true
    }).declaration;
  };

  Object.entries(options.task || {}).forEach(([type, config]) => {
    if (typeof config === 'function' || (config && typeof config === 'object' && !Array.isArray(config))) {
      const { taskName } = splitTaskName(type);
      registerTaskDeclaration({
        namespace: mainNamespace,
        taskName,
        dirs: options.dirs,
        scriptName: options.scriptName,
        config,
        override: true,
        syncLegacyTask: false,
        useGlobalDirs: true
      });
    }
  });

  const resolveDeclarationByNamespace = ({ namespace, taskName }) => {
    const registryKey = getRegistryKey({ namespace, taskName });
    return options.taskRegistry[registryKey] || (namespace === mainNamespace ? getLegacyDeclaration(taskName) : null);
  };

  const resolveTaskDeclaration = (type, { currentDeclaration, forNext = false } = {}) => {
    const { namespace, taskName } = splitTaskName(type);
    if (namespace) {
      if (forNext && currentDeclaration?.namespace !== mainNamespace && namespace === mainNamespace) {
        throw new Error(`任务 ${currentDeclaration.type} 不允许访问主项目任务:${type}`);
      }
      return resolveDeclarationByNamespace({ namespace, taskName });
    }

    if (forNext && currentDeclaration) {
      return resolveDeclarationByNamespace({ namespace: currentDeclaration.namespace, taskName });
    }

    const mainDeclaration = resolveDeclarationByNamespace({ namespace: mainNamespace, taskName });
    if (mainDeclaration) return mainDeclaration;

    const matchedDeclarations = Object.values(options.taskRegistry).filter(declaration => declaration.taskName === taskName);
    if (matchedDeclarations.length === 1) {
      return matchedDeclarations[0];
    }
    return options.taskRegistry[taskName] || getLegacyDeclaration(taskName);
  };

  const getTaskDeclaration = type => {
    const declaration = resolveTaskDeclaration(type);
    if (!declaration) {
      const { taskName } = splitTaskName(type);
      return registerTaskDeclaration({
        namespace: mainNamespace,
        taskName,
        dirs: options.dirs,
        scriptName: options.scriptName,
        config: {},
        override: false,
        syncLegacyTask: false,
        useGlobalDirs: true
      }).declaration;
    }
    return declaration;
  };

  const getTaskHandler = declaration => {
    const legacyConfig = options.task[declaration.type] || (declaration.namespace === mainNamespace ? options.task[declaration.taskName] : null);
    if (typeof legacyConfig === 'function') return legacyConfig;
    if (legacyConfig && typeof legacyConfig === 'object' && typeof legacyConfig.handler === 'function') return legacyConfig.handler;
    return declaration.handler;
  };

  const getTaskErrorHandler = declaration => {
    const legacyConfig = options.task[declaration.type] || (declaration.namespace === mainNamespace ? options.task[declaration.taskName] : null);
    if (legacyConfig && typeof legacyConfig === 'object' && typeof legacyConfig.errorHandler === 'function') return legacyConfig.errorHandler;
    return declaration.errorHandler;
  };

  const getTaskCancelHandler = declaration => {
    const legacyConfig = options.task[declaration.type] || (declaration.namespace === mainNamespace ? options.task[declaration.taskName] : null);
    if (legacyConfig && typeof legacyConfig === 'object' && typeof legacyConfig.cancelHandler === 'function') return legacyConfig.cancelHandler;
    return declaration.cancelHandler;
  };

  const getTaskNext = declaration => {
    const legacyConfig = options.task[declaration.type] || (declaration.namespace === mainNamespace ? options.task[declaration.taskName] : null);
    if (legacyConfig && typeof legacyConfig === 'object' && Object.prototype.hasOwnProperty.call(legacyConfig, 'next')) return legacyConfig.next;
    return declaration.next;
  };

  const getLegacyTaskObjectConfig = declaration => {
    if (!declaration) return null;
    const legacyConfig = options.task[declaration.type] || (declaration.namespace === mainNamespace ? options.task[declaration.taskName] : null);
    return legacyConfig && typeof legacyConfig === 'object' && !Array.isArray(legacyConfig) ? legacyConfig : null;
  };

  const pickNonNegativeInteger = (...candidates) => {
    for (const value of candidates) {
      if (Number.isInteger(value) && value >= 0) return value;
    }
    return null;
  };

  /** 僵死回收策略：类型声明优先，否则全局，再否则内置默认。退避起点即 after，无时间封顶（靠 maxRetries） */
  const resolveRecoverRunningPolicy = task => {
    const declaration = resolveTaskDeclaration(task.type);
    const legacy = getLegacyTaskObjectConfig(declaration);
    const after = pickNonNegativeInteger(legacy?.recoverRunningTaskAfter, declaration?.recoverRunningTaskAfter, options.recoverRunningTaskAfter, 60 * 60 * 1000);
    return {
      after,
      maxRetries: pickNonNegativeInteger(legacy?.recoverRunningMaxRetries, declaration?.recoverRunningMaxRetries, options.recoverRunningMaxRetries, 0),
      baseDelay: after
    };
  };

  const resolveRecoverRunningTaskAfter = task => resolveRecoverRunningPolicy(task).after;

  const cloneJsonValue = value => {
    if (value == null) return value;
    return JSON.parse(JSON.stringify(value));
  };

  const normalizeError = error => {
    if (error instanceof Error) {
      return (error.stack || error.message || '').replaceAll(process.cwd(), '/server');
    }
    if (typeof error === 'string') {
      return error.replaceAll(process.cwd(), '/server');
    }
    return error;
  };

  const detail = async ({ id }) => {
    const task = await models.task.findByPk(id);
    if (!task) {
      throw new Error('任务不存在');
    }
    return task;
  };

  const isTerminalStatus = status => TERMINAL_STATUSES.includes(status);

  const updateTaskByStatus = async ({ task, allowedStatuses = ACTIVE_STATUSES, where = {}, updateData }) => {
    const [affectedCount] = await models.task.update(updateData, {
      where: Object.assign({}, where, {
        id: task.id,
        status: {
          [Op.in]: allowedStatuses
        }
      })
    });
    if (affectedCount !== 1) {
      if (task.reload && typeof task.reload === 'function') {
        await task.reload();
      }
      return false;
    }
    if (task.reload && typeof task.reload === 'function') {
      await task.reload();
    }
    return true;
  };

  // 任务被取消后的通知：任务级 cancelHandler 优先，未配置时调用全局 options.cancelHandler；
  // 取消已经生效，处理器抛错只记录日志，不影响取消结果
  const handleTaskCancel = async ({ task }) => {
    const declaration = resolveTaskDeclaration(task.type);
    const taskCancelHandler = declaration && getTaskCancelHandler(declaration);
    const cancelHandler = typeof taskCancelHandler === 'function' ? taskCancelHandler : options.cancelHandler;
    if (typeof cancelHandler !== 'function') {
      return;
    }
    try {
      await cancelHandler({ task, context: task.context });
    } catch (e) {
      fastify.log.error(e);
    }
  };

  const handleTaskError = async ({ task, error }) => {
    const declaration = resolveTaskDeclaration(task.type);
    let currentError = error;
    const taskErrorHandler = declaration && getTaskErrorHandler(declaration);
    if (typeof taskErrorHandler === 'function') {
      try {
        await taskErrorHandler({ task, error: currentError, context: task.context });
        return;
      } catch (e) {
        currentError = e;
      }
    }

    if (typeof options.errorHandler === 'function') {
      try {
        await options.errorHandler({ task, error: currentError, context: task.context });
      } catch (e) {
        fastify.log.error(e);
      }
    }
  };

  const failTask = async ({ task, error, updateData = {}, collect = true, allowedStatuses = ACTIVE_STATUSES, where }) => {
    const transitioned = await updateTaskByStatus({
      task,
      allowedStatuses,
      where,
      updateData: Object.assign({}, updateData, {
        status: 'failed',
        error: normalizeError(error),
        completedAt: new Date(),
        startedAt: task.startedAt || task.createdAt
      })
    });
    if (!transitioned) {
      return false;
    }
    await handleTaskError({ task, error });
    if (collect) collectTaskStatistics(task);
    return true;
  };

  const create = async ({ userId, input, type, targetId, targetType, runnerType, delay = 0, scriptName, priority = 0, parentTaskId, maxRetries = 0, timeout = 60 * 60 * 1000, context, options: currentOptions }) => {
    if (typeof delay !== 'number' || delay < 0) {
      throw new Error('delay 必须为非负数');
    }
    if (typeof priority !== 'number' || !Number.isInteger(priority)) {
      throw new Error('priority 必须为整数');
    }
    if (typeof maxRetries !== 'number' || !Number.isInteger(maxRetries) || maxRetries < 0) {
      throw new Error('maxRetries 必须为非负整数');
    }
    if (typeof timeout !== 'number' || !Number.isInteger(timeout) || timeout < 0) {
      throw new Error('timeout 必须为非负整数');
    }
    validateScriptName(scriptName);
    const declaration = getTaskDeclaration(type);
    return await models.task.create({
      userId,
      input,
      type: declaration.type,
      targetId,
      targetType,
      runnerType,
      priority,
      parentTaskId,
      maxRetries,
      timeout,
      startTime: delay > 0 ? new Date(Date.now() + 1000 * delay) : new Date(),
      scriptName,
      context,
      options: currentOptions
    });
  };

  const executor = async ({ type, scriptName, ...props }) => {
    const declaration = getTaskDeclaration(type);
    const currentScriptName = scriptName || declaration.scriptName || 'index';
    validateScriptName(currentScriptName);
    const scriptFile = `${currentScriptName}.js`;
    let taskModulePath = null;
    const dirs = declaration.useGlobalDirs ? options.dirs : declaration.dirs && declaration.dirs.length > 0 ? declaration.dirs : options.dirs;
    for (const dir of dirs) {
      const candidate = path.resolve(dir, declaration.taskName, scriptFile);
      if (await fs.exists(candidate)) {
        taskModulePath = candidate;
        break;
      }
    }
    if (!taskModulePath) {
      throw new Error(`未匹配到任务执行器:${declaration.taskName}/${scriptFile}，已搜索目录:${dirs.join(',')}`);
    }
    delete require.cache[taskModulePath];
    return await require(taskModulePath)(fastify, options, {
      ...props,
      updateProgress: async progress => {
        if (typeof props?.task?.update === 'function') {
          await props.task.reload();
          if (isTerminalStatus(props.task.status)) return;
          await props.task.update({
            progress: progress
          });
        }
      },
      polling: async (callback, currentOptions) => {
        let pollCount = 0;
        const maxPollTimes = currentOptions?.maxPollTimes || options.maxPollTimes;
        const pollInterval = currentOptions?.pollInterval || options.pollInterval;
        return await new Promise((resolve, reject) => {
          const executePolling = async () => {
            try {
              pollCount++;
              if (pollCount > maxPollTimes) {
                reject(new Error(`轮询超时（${maxPollTimes}次），任务未完成`));
                return;
              }

              const pollingResult = Object.assign({}, await callback());
              const { result, data, message, progress } = pollingResult;

              if (typeof props?.task?.update === 'function') {
                await props.task.reload();
                if (isTerminalStatus(props.task.status)) {
                  reject(new Error(`任务已结束:${props.task.status}`));
                  return;
                }
                await props.task.update(
                  Object.assign(
                    {},
                    {
                      pollCount: props.task.pollCount + 1,
                      pollResults: [...props.task.pollResults, Object.assign({}, pollingResult, { time: new Date() })]
                    },
                    Number.isInteger(progress) ? { progress } : {}
                  )
                );
              }

              if (result === 'failed') {
                reject(new Error(`任务处理失败:${message}`));
                return;
              }

              if (result === 'success') {
                resolve(data);
                return;
              }

              setTimeout(executePolling, pollInterval);
            } catch (e) {
              reject(e);
            }
          };
          // 立刻执行第一次轮询（写 pollResults / 刷新 updatedAt），后续再按 pollInterval 间隔；避免空等且进程重启前至少有一次心跳
          executePolling();
        });
      },
      next: async currentContext => {
        if (typeof props?.task?.update === 'function') {
          await props.task.reload();
          if (isTerminalStatus(props.task.status)) return false;
          await props.task.update({ context: currentContext, status: 'waiting' });
        }
        return false;
      }
    });
  };

  const resolveNextDeclaration = ({ declaration, output }) => {
    const next = getTaskNext(declaration);
    if (!next) return null;
    let nextType;
    if (typeof next === 'string') {
      nextType = next;
    } else if (Array.isArray(next)) {
      nextType = output?.next;
      if (!nextType) {
        throw new Error(`任务 ${declaration.type} 未指定下一个任务`);
      }
      if (!next.includes(nextType)) {
        throw new Error(`任务 ${declaration.type} 指定的下一个任务 ${nextType} 不在允许列表中`);
      }
    } else {
      throw new Error(`任务 ${declaration.type} 的 next 配置必须是字符串或数组`);
    }
    const nextDeclaration = resolveTaskDeclaration(nextType, { currentDeclaration: declaration, forNext: true });
    if (!nextDeclaration) {
      throw new Error(`未找到下一个任务声明:${nextType}`);
    }
    return nextDeclaration;
  };

  const createNextTask = async ({ task, declaration, output }) => {
    const nextDeclaration = resolveNextDeclaration({ declaration, output });
    if (!nextDeclaration) return;
    const input = output && typeof output === 'object' && !Array.isArray(output) ? cloneJsonValue(output) : { data: output };
    if (task.input?.name != null) {
      input.name = task.input.name;
    }
    await create({
      userId: task.userId,
      type: nextDeclaration.type,
      targetId: task.id,
      targetType: 'task',
      runnerType: task.runnerType,
      input,
      context: cloneJsonValue(task.context || {}),
      parentTaskId: task.id
    });
  };

  const finalizeSuccess = async ({ task, output, handlerResult, userId, updateData = {} }) => {
    const declaration = getTaskDeclaration(task.type);
    const transitioned = await updateTaskByStatus({
      task,
      updateData: Object.assign({ error: null }, updateData, {
        status: 'success',
        output,
        progress: 100,
        completedAt: new Date(),
        startedAt: task.startedAt || task.createdAt,
        completedUserId: userId
      })
    });
    if (!transitioned) {
      return false;
    }
    const handler = getTaskHandler(declaration);
    try {
      if (typeof handler === 'function') {
        await handler({ task, result: handlerResult === undefined ? output : handlerResult, context: task.context });
      }
      await createNextTask({ task, declaration, output });
    } catch (e) {
      await failTask({ task, error: e, updateData: { output, completedUserId: userId }, allowedStatuses: ['success'] });
      throw e;
    }
    collectTaskStatistics(task);
    await fastify[options.name].services.triggerChildTasks(task);
    return true;
  };

  return {
    fastify,
    options,
    models,
    Op,
    mainNamespace,
    collectTaskStatistics,
    verifySignature,
    validateScriptName,
    isTerminalStatus,
    updateTaskByStatus,
    normalizeDirs,
    registerTaskDeclaration,
    getTaskDeclaration,
    resolveTaskDeclaration,
    resolveRecoverRunningTaskAfter,
    resolveRecoverRunningPolicy,
    detail,
    failTask,
    handleTaskCancel,
    create,
    executor,
    finalizeSuccess
  };
};

const getTaskServiceContext = (fastify, options) => {
  const namespace = fastify[options.name];
  if (!namespace[CONTEXT_KEY]) {
    namespace[CONTEXT_KEY] = createContext(fastify, options);
  }
  return namespace[CONTEXT_KEY];
};

module.exports = getTaskServiceContext;
