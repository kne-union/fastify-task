const fp = require('fastify-plugin');
const getTaskServiceContext = require('../helpers/task-service-context');

module.exports = fp(async (fastify, options) => {
  const context = getTaskServiceContext(fastify, options);
  const { models, Op } = context;

  const getRunningResetWhere = () => ({ status: 'running' });

  const isStaleRunningTask = (task, now = Date.now()) => {
    if (!task || task.status !== 'running') return false;
    if (task.startedAt == null) return true;
    const recoverAfter = context.resolveRecoverRunningTaskAfter(task);
    if (recoverAfter === 0) return true;
    const updatedAt = task.updatedAt ? new Date(task.updatedAt).getTime() : 0;
    return now - updatedAt >= recoverAfter;
  };

  /** 全量重置：running → pending。僵死回收：无心跳超时 → 指数退避重试，超限则 failed（超时） */
  const resetAll = async (props = {}) => {
    if (!props.staleOnly) {
      const [affectedCount] = await models.task.update({ status: 'pending' }, { where: getRunningResetWhere(props) });
      return affectedCount;
    }

    const candidates = await models.task.findAll({ where: getRunningResetWhere(props) });
    const now = Date.now();
    let affectedCount = 0;

    for (const task of candidates) {
      if (!isStaleRunningTask(task, now)) continue;

      const policy = context.resolveRecoverRunningPolicy(task);
      const currentRetryCount = (task.retryCount || 0) + 1;
      const elapsed = task.updatedAt ? now - new Date(task.updatedAt).getTime() : null;
      const timeoutHint = `无心跳已超过 ${policy.after}ms${elapsed != null ? `（实际 ${elapsed}ms）` : ''}`;

      if (currentRetryCount <= policy.maxRetries) {
        const backoffDelay = policy.baseDelay * Math.pow(2, currentRetryCount - 1);
        const scheduled = await context.updateTaskByStatus({
          task,
          allowedStatuses: ['running'],
          updateData: {
            status: 'pending',
            retryCount: currentRetryCount,
            error: `任务超时：${timeoutHint}，第 ${currentRetryCount}/${policy.maxRetries} 次重试，${backoffDelay}ms 后执行`,
            startTime: new Date(now + backoffDelay),
            completedAt: null
          }
        });
        if (scheduled) {
          affectedCount += 1;
          fastify.log.info(`任务 ${task.id} 无心跳超时回收，第 ${currentRetryCount} 次重试，${backoffDelay}ms 后执行`);
        }
        continue;
      }

      const failed = await context.failTask({
        task,
        error: `任务超时：${timeoutHint}，已超过最大重试次数(${policy.maxRetries})`,
        updateData: { retryCount: currentRetryCount, completedAt: new Date(now) }
      });
      if (failed) {
        affectedCount += 1;
        fastify.log.warn(`任务 ${task.id} 无心跳超时且重试耗尽（窗口 ${policy.after}ms），标记 failed`);
      }
    }

    return affectedCount;
  };

  const claimTask = async (task, { allowChild = false } = {}) => {
    const now = new Date();
    const [affectedCount] = await models.task.update(
      {
        status: 'running',
        startedAt: now,
        progress: 0,
        error: null,
        output: null,
        pollCount: 0,
        pollResults: [],
        completedAt: null
      },
      {
        where: Object.assign(
          {
            id: task.id,
            runnerType: 'system',
            status: 'pending',
            startTime: {
              [Op.lte]: now
            }
          },
          allowChild ? {} : { parentTaskId: null }
        )
      }
    );
    if (affectedCount !== 1) return null;
    return await models.task.findByPk(task.id);
  };

  const processSystemTask = async (task, { claimed = false } = {}) => {
    if (!claimed) {
      task = await claimTask(task, { allowChild: true });
      if (!task) return false;
    }
    const addLog = props => {
      return fastify[options.name].services.log(Object.assign({}, props, { taskId: task.id }));
    };

    let timeoutTimer;
    const createTimeout = ms =>
      new Promise((_, reject) => {
        timeoutTimer = setTimeout(() => reject(new Error(`任务执行超时(${ms}ms)`)), ms);
      });

    // 执行中定期刷新 updatedAt 作心跳。注意：Sequelize Model.update({ updatedAt }) 会被忽略（affected=0），须实例 changed+save
    const heartbeatMs = Math.min(Math.max(options.pollInterval || 10000, 5000), 30000);
    const touchHeartbeat = async () => {
      const row = await models.task.findByPk(task.id);
      if (!row || row.status !== 'running') return;
      const now = new Date();
      if (typeof row.changed === 'function' && typeof row.save === 'function') {
        row.set('updatedAt', now);
        row.changed('updatedAt', true);
        await row.save();
        return;
      }
      await row.update({ updatedAt: now });
    };
    const heartbeatTimer = setInterval(() => {
      touchHeartbeat().catch(err => {
        fastify.log.warn({ err, taskId: task.id }, 'task heartbeat failed');
      });
    }, heartbeatMs);
    if (typeof heartbeatTimer.unref === 'function') {
      heartbeatTimer.unref();
    }

    const executorPromise = context.executor({ type: task.type, scriptName: task.scriptName, task, log: addLog });
    const racePromise = options.taskTimeout > 0 ? Promise.race([executorPromise, createTimeout(options.taskTimeout)]) : executorPromise;

    return racePromise
      .finally(() => {
        clearTimeout(timeoutTimer);
        clearInterval(heartbeatTimer);
      })
      .then(async result => {
        if (result === false) {
          // next() 已置 waiting；裸 return false 时补成 waiting，避免卡在 running 被无心跳超时误杀
          const row = await models.task.findByPk(task.id);
          if (row && row.status === 'running') {
            await context.updateTaskByStatus({
              task: row,
              allowedStatuses: ['running'],
              updateData: { status: 'waiting' }
            });
          }
          return;
        }
        await context.finalizeSuccess({ task, output: result });
      })
      .catch(async e => {
        const currentRetryCount = (task.retryCount || 0) + 1;
        const maxRetries = task.maxRetries || 0;
        if (currentRetryCount <= maxRetries) {
          const baseDelay = options.retryBaseDelay || 5000;
          const backoffDelay = baseDelay * Math.pow(2, currentRetryCount - 1);
          const retryScheduled = await context.updateTaskByStatus({
            task,
            allowedStatuses: ['running'],
            updateData: {
              status: 'pending',
              retryCount: currentRetryCount,
              error: (e.stack || '').replaceAll(process.cwd(), '/server'),
              startTime: new Date(Date.now() + backoffDelay),
              completedAt: null
            }
          });
          if (retryScheduled) {
            fastify.log.info(`任务 ${task.id} 第 ${currentRetryCount} 次重试，${backoffDelay}ms 后执行`);
          }
        } else {
          await context.failTask({ task, error: e, updateData: { retryCount: currentRetryCount } });
        }
      });
  };

  const triggerChildTasks = async parentTask => {
    const childTasks = await models.task.findAll({
      where: {
        parentTaskId: parentTask.id,
        status: 'pending'
      }
    });
    if (childTasks.length === 0) return;

    fastify.log.info(`父任务 ${parentTask.id} 完成，激活 ${childTasks.length} 个子任务`);
    for (const child of childTasks) {
      if (child.runnerType === 'system') {
        await processSystemTask(child);
      }
    }
  };

  const checkTimeout = async () => {
    const now = new Date();
    const timedOutTasks = await models.task.findAll({
      where: {
        status: { [Op.in]: ['running', 'waiting'] },
        timeout: { [Op.gt]: 0 },
        startedAt: { [Op.ne]: null }
      }
    });

    const tasksToFail = timedOutTasks.filter(task => {
      const elapsed = now.getTime() - new Date(task.startedAt).getTime();
      return elapsed > task.timeout;
    });

    if (tasksToFail.length === 0) return;

    fastify.log.info(`检测到 ${tasksToFail.length} 个超时任务`);

    for (const task of tasksToFail) {
      const elapsed = now.getTime() - new Date(task.startedAt).getTime();
      await context.failTask({ task, error: `任务超时：已执行 ${elapsed}ms，超过设定的 ${task.timeout}ms 超时时间`, updateData: { completedAt: now } });
    }
  };

  const claimPendingTasks = async limit => {
    if (limit <= 0) return [];
    const now = new Date();
    const pendingTasks = await models.task.findAll({
      where: {
        runnerType: 'system',
        status: 'pending',
        parentTaskId: null,
        startTime: {
          [Op.lte]: now
        }
      },
      order: [
        ['priority', 'DESC'],
        ['startTime', 'ASC']
      ],
      limit: limit
    });

    const claimedTasks = [];
    for (const task of pendingTasks) {
      const [affectedCount] = await models.task.update(
        {
          status: 'running',
          startedAt: now,
          progress: 0,
          error: null,
          output: null,
          pollCount: 0,
          pollResults: [],
          completedAt: null
        },
        {
          where: {
            id: task.id,
            runnerType: 'system',
            status: 'pending',
            parentTaskId: null,
            startTime: {
              [Op.lte]: now
            }
          }
        }
      );
      if (affectedCount === 1) {
        const claimedTask = await models.task.findByPk(task.id);
        if (claimedTask) {
          claimedTasks.push(claimedTask);
        }
      }
    }
    return claimedTasks;
  };

  const runner = async () => {
    await checkTimeout();

    // 周期回收无心跳僵死 running（仅 onReady 不够：进程中途挂掉后不会再等下次启动）
    const recoveredCount = await resetAll({ staleOnly: true });
    if (recoveredCount > 0) {
      fastify.log.info(`本轮回收 ${recoveredCount} 个无心跳 running 任务为 pending`);
    }

    const runningTaskCount = await models.task.count({
      where: {
        runnerType: 'system',
        status: 'running'
      }
    });
    const limit = options.limit - runningTaskCount;
    if (limit <= 0) {
      fastify.log.info(`当前运行中的系统任务数(${runningTaskCount})已达上限(${options.limit})，暂不执行新任务`);
      return;
    }
    const pendingTasks = await claimPendingTasks(limit);

    if (pendingTasks.length > 0) {
      fastify.log.info(`本轮执行 ${pendingTasks.length} 个待处理的系统任务`);
      await Promise.all(pendingTasks.map(async task => processSystemTask(task, { claimed: true })));
    }
  };

  Object.assign(fastify[options.name].services, {
    runner,
    resetAll,
    claimPendingTasks,
    claimTask,
    triggerChildTasks,
    processSystemTask
  });
});
