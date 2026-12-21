const { expect } = require('chai');
const sinon = require('sinon');
const os = require('node:os');
const path = require('node:path');
const fs = require('node:fs');
const Fastify = require('fastify');
const fp = require('fastify-plugin');

// 真实引擎冒烟：确保迁移分支调用的 query.batch 在真实 @kne/fastify-statistics 上存在并可用。
// 之前的 mock 自造了 query.batch，会掩盖「依赖版本过低无 batch」的致命问题。
describe('@kne/fastify-task - statistics 真实引擎冒烟', function () {
  this.timeout(15000);

  const walDir = path.join(os.tmpdir(), `fastify-task-real-engine-${process.pid}`);
  let fastify;

  const createApp = async () => {
    const app = Fastify({ logger: false });
    await app.register(require('@kne/fastify-sequelize'), {
      db: { dialect: 'sqlite', storage: ':memory:', logging: false }
    });
    await app.register(
      fp(
        async instance => {
          instance.decorate('cron', { createJob: sinon.stub() });
        },
        { name: 'fastify-cron' }
      )
    );
    let userModel;
    await app.register(
      fp(async instance => {
        userModel = instance.sequelize.instance.define('realEngineUser', {});
      })
    );
    await app.register(require('../index'), {
      cronTime: null,
      dir: path.resolve(__dirname, './tasks'),
      getUserModel: () => userModel,
      getAuthenticate: () => [],
      statisticsWalDir: walDir,
      statisticsInstanceId: `smoke-${process.pid}`
    });
    await app.ready();
    return app;
  };

  beforeEach(() => {
    fs.rmSync(walDir, { recursive: true, force: true });
  });

  afterEach(async () => {
    if (fastify) {
      await fastify.close();
      fastify = null;
    }
    fs.rmSync(walDir, { recursive: true, force: true });
  });

  it('真实引擎存在 query.batch 且采集后 queryStatistics 能返回数据', async () => {
    fastify = await createApp();
    const engine = fastify.taskStatistics;
    expect(engine.query.batch).to.be.a('function');

    // 使用真实时间：v2 引擎的内存窗口与 WAL 基于真实时钟，fakeTimer 会让数据落不到查询窗口。
    const taskContext = require('../libs/helpers/task-service-context')(fastify, fastify.task.options);
    const now = new Date();
    await taskContext.collectTaskStatistics({
      type: 'real-type',
      runnerType: 'manual',
      status: 'success',
      createdAt: new Date(now.getTime() - 600000),
      completedAt: now
    });

    const result = await fastify.task.services.queryStatistics({ range: '7d' });
    expect(result).to.exist;
    expect(result.completeness).to.equal('complete');
    expect(result.totalTasks).to.be.greaterThan(0);
  });
});
