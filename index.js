const fp = require('fastify-plugin');
const path = require('node:path');

module.exports = fp(
  async (fastify, options) => {
    options = Object.assign(
      {},
      {
        dbTableNamePrefix: 't_',
        prefix: '/api/task',
        name: 'task',
        limit: 10,
        dir: path.resolve(process.cwd(), 'libs', 'tasks'),
        /** 任务目录列表，运行时可通过 addDir 动态添加 */
        dirs: null,
        cronTime: '*/1 * * * *',
        scriptName: 'index',
        maxPollTimes: 20,
        pollInterval: 10000,
        /** 任务执行超时时间（毫秒），0 表示不超时，默认 1800000ms */
        taskTimeout: 30 * 60 * 1000,
        /** 按 updatedAt 心跳判定僵死 running；勿与 startedAt / 任务 timeout 混淆。类型声明可覆盖。同时作为僵死重试退避起点 */
        recoverRunningTaskAfter: null,
        /** 无心跳僵死回收最大重试次数（与 error 重试共用 retryCount）；全局默认 0=不重试直接 failed。类型可覆盖 */
        recoverRunningMaxRetries: 0,
        /** 是否在启动/周期 runner 中处理陈旧 running 任务 */
        recoverRunningTasksOnStart: true,
        /** 执行异常重试基础延迟（毫秒），实际延迟 = retryBaseDelay * 2^(retryCount-1) */
        retryBaseDelay: 5000,
        /** 启动后按任务声明里的 schedule 周期调用 query 创建任务；关闭后可手动调用 services.scheduleTick */
        scheduleOnStart: true,
        /** 周期任务回源缓存：已注册 fastify.KVCache 时直接复用；否则传入时按 @kne/fastify-kv-cache 参数注册（全局唯一） */
        kvCache: null,
        getUserModel: () => {
          return fastify.account.models.user;
        },
        getAuthenticate: () => {
          return [fastify.account.authenticate.user, fastify.account.authenticate.admin];
        },
        task: {}
      },
      options
    );

    if (options.recoverRunningTaskAfter == null) {
      // 默认 1 小时：活任务轮询/心跳会刷新 updatedAt；超时无心跳则进入僵死回收（以该窗口为退避起点指数重试，超限 failed）
      options.recoverRunningTaskAfter = 60 * 60 * 1000;
    }
    if (!Number.isInteger(options.recoverRunningMaxRetries) || options.recoverRunningMaxRetries < 0) {
      options.recoverRunningMaxRetries = 0;
    }

    // 初始化 dirs：优先使用用户传入的 dirs，否则以 dir 为默认值，保证向后兼容
    if (!options.dirs) {
      options.dirs = [options.dir];
    } else if (!options.dirs.includes(options.dir)) {
      options.dirs = [options.dir, ...options.dirs];
    }

    if (!fastify.hasDecorator('KVCache') && options.kvCache) {
      await fastify.register(require('@kne/fastify-kv-cache'), options.kvCache);
    }

    fastify.register(require('@kne/fastify-statistics'), {
      dbTableNamePrefix: options.dbTableNamePrefix,
      name: `${options.name}Statistics`
    });

    fastify.register(require('@kne/fastify-namespace'), {
      options,
      name: options.name,
      modules: [
        ['controllers', path.resolve(__dirname, './libs/controllers')],
        [
          'models',
          await fastify.sequelize.addModels(path.resolve(__dirname, './libs/models'), {
            prefix: options.dbTableNamePrefix,
            getUserModel: options.getUserModel,
            modelPrefix: options.name
          })
        ],
        ['services', path.resolve(__dirname, './libs/services')]
      ]
    });

    fastify.register(
      require('fastify-plugin')(async fastify => {
        if (options.scheduleOnStart) {
          fastify.addHook('onReady', async () => {
            fastify[options.name].services.startSchedules();
          });
        }
        if (options.cronTime) {
          fastify.cron.createJob({
            cronTime: options.cronTime,
            onTick: async () => {
              const { runner } = fastify[options.name].services;
              await runner();
            },
            start: true
          });
          // 启动时只恢复陈旧 running 任务，避免多实例部署时重置其他实例正在执行的任务
          fastify.addHook('onReady', async () => {
            if (options.recoverRunningTasksOnStart) {
              await fastify[options.name].services.resetAll({ staleOnly: true });
            }
          });
        }
      })
    );
  },
  {
    name: 'fastify-task',
    dependencies: ['fastify-cron']
  }
);
