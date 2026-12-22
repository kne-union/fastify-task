const { expect } = require('chai');
const sinon = require('sinon');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const Fastify = require('fastify');
const fp = require('fastify-plugin');

const TASK_CRON_TIME = '*/7 * * * *';

const createApp = async ({ storage = ':memory:', taskOptions = {}, beforeTask } = {}) => {
  const fastify = Fastify({ logger: false });
  const createJob = sinon.stub();
  await fastify.register(require('@kne/fastify-sequelize'), { db: { dialect: 'sqlite', storage, logging: false } });
  await fastify.register(
    fp(
      async instance => {
        instance.decorate('cron', { createJob });
      },
      { name: 'fastify-cron' }
    )
  );
  let userModel;
  await fastify.register(
    fp(async instance => {
      userModel = instance.sequelize.instance.define('startupUser', {});
    })
  );
  if (beforeTask) {
    await fastify.register(fp(beforeTask));
  }
  await fastify.register(
    require('../index'),
    Object.assign(
      {
        cronTime: null,
        dir: path.resolve(__dirname, './tasks'),
        getUserModel: () => userModel,
        getAuthenticate: () => []
      },
      taskOptions
    )
  );
  const getTaskJobs = () =>
    createJob
      .getCalls()
      .map(call => call.args[0])
      .filter(job => job.cronTime === (taskOptions.cronTime || TASK_CRON_TIME));
  return { fastify, getTaskJobs };
};

describe('@kne/fastify-task - 插件启动与真实数据库', function () {
  this.timeout(10000);

  describe('定时任务注册测试', () => {
    it('should not create cron job when cronTime is empty', async () => {
      const { fastify, getTaskJobs } = await createApp();
      await fastify.ready();
      await fastify.close();

      expect(getTaskJobs()).to.have.length(0);
    });

    it('should create cron job whose tick runs pending system tasks', async () => {
      const { fastify, getTaskJobs } = await createApp({ taskOptions: { cronTime: TASK_CRON_TIME, recoverRunningTasksOnStart: false } });
      await fastify.ready();
      await fastify.sequelize.instance.sync();

      const jobs = getTaskJobs();
      expect(jobs).to.have.length(1);
      const { start, onTick } = jobs[0];
      expect(start).to.be.true;

      const task = await fastify.task.services.create({ type: 'test-type', targetId: '1', targetType: 'document', runnerType: 'system' });
      await onTick();
      await task.reload();
      await fastify.close();

      expect(task.status).to.equal('success');
    });
  });

  describe('声明式周期任务', () => {
    it('should start schedules on ready and dedupe beats in sqlite', async () => {
      const query = sinon.stub().resolves([{ targetType: 'project', targetId: '1', name: '项目A', input: { kind: 'reminder' } }, { name: '无目标' }]);
      const { fastify } = await createApp({
        taskOptions: { task: { 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } } }
      });
      const startSchedules = sinon.spy(fastify.task.services.startSchedules);
      fastify.task.services.startSchedules = startSchedules;
      await fastify.ready();
      await fastify.sequelize.instance.sync();
      expect(startSchedules.calledOnce).to.be.true;
      expect(startSchedules.firstCall.returnValue).to.deep.equal(['scan-type']);
      fastify.task.services.stopSchedules();

      const tickAt = new Date(Math.floor(Date.now() / 300000) * 300000);
      const first = await fastify.task.services.scheduleTick({ type: 'scan-type', tickAt });
      const again = await fastify.task.services.scheduleTick({ type: 'scan-type', tickAt });
      const tasks = await fastify.task.models.task.findAll({ where: { type: 'scan-type' } });
      await fastify.close();

      expect(first).to.include({ total: 2, failed: 1 });
      expect(first.created).to.have.length(1);
      expect(again).to.include({ skipped: 1, failed: 1 });
      expect(tasks).to.have.length(1);
      const project = tasks.find(task => task.targetId === '1');
      expect(project.input).to.deep.equal({ kind: 'reminder', name: '项目A' });
      expect(project.options.scheduleKey).to.equal(`scan-type|project|1|${tickAt.toISOString()}`);
    });

    it('should not start schedules when scheduleOnStart is false', async () => {
      const query = sinon.stub().resolves([]);
      const { fastify } = await createApp({
        taskOptions: { scheduleOnStart: false, task: { 'scan-type': { handler: async () => {}, schedule: { every: 1, unit: 'minute' }, query } } }
      });
      const startSchedules = sinon.spy(fastify.task.services.startSchedules);
      fastify.task.services.startSchedules = startSchedules;
      await fastify.ready();
      await fastify.close();
      expect(startSchedules.called).to.be.false;
    });
  });

  describe('周期任务声明列表', () => {
    it('should not list the scan itself when a type has no target plans, only when the whole type is paused', async () => {
      const { fastify } = await createApp({
        taskOptions: {
          scheduleOnStart: false,
          task: {
            'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, source: async () => [], query: async () => [] },
            'cron-type': { handler: async () => {}, schedule: { cron: '0 9 * * *', timezone: 'Asia/Shanghai' }, query: async () => [] },
            'plain-type': async () => {}
          }
        }
      });
      await fastify.ready();
      await fastify.sequelize.instance.sync();
      fastify.task.services.startSchedules();
      const get = async () => {
        const response = await fastify.inject({ method: 'GET', url: '/api/task/schedules' });
        const body = JSON.parse(response.body);
        return { statusCode: response.statusCode, list: body.data || body };
      };
      const empty = await get();
      await fastify.task.services.pauseSchedule({ type: 'scan-type' });
      const typePaused = await get();
      await fastify.task.services.resumeSchedule({ type: 'scan-type' });
      const afterResume = await get();
      fastify.task.services.stopSchedules();
      await fastify.close();

      expect(empty.statusCode).to.equal(200);
      expect(empty.list).to.deep.equal([]);
      expect(typePaused.list).to.have.length(1);
      expect(typePaused.list[0]).to.include({ id: 'scan-type||', type: 'scan-type', name: null, targetId: null, status: 'paused', pauseScope: 'type' });
      expect(typePaused.list[0].schedule).to.deep.equal({ every: 5, unit: 'minute' });
      expect(afterResume.list).to.deep.equal([]);
    });

    it('should report schedules as not running before startSchedules', async () => {
      const runAt = new Date(Date.now() + 3600 * 1000).toISOString();
      const { fastify } = await createApp({
        taskOptions: { scheduleOnStart: false, task: { 'scan-type': { handler: async () => {}, schedule: { every: 1, unit: 'hour' }, query: async () => [{ targetType: 'project', targetId: '1', name: '项目A', runAt }] } } }
      });
      await fastify.ready();
      await fastify.sequelize.instance.sync();
      await fastify.task.services.scheduleTick({ type: 'scan-type' });
      const [item] = await fastify.task.services.listSchedules();
      await fastify.close();
      expect(item).to.include({ type: 'scan-type', targetId: '1', running: false, status: 'stopped', nextRunAt: null });
    });

    it('should list plans synced by ticks without calling query, and mark expired or missing targets as ended', async () => {
      const at = hours => new Date(Date.now() + hours * 3600 * 1000).toISOString();
      let rows = [
        { id: '1', name: '项目A', runAt: at(3), endAt: at(100) },
        { id: '2', name: '项目B', runAt: at(1), endAt: null },
        { id: '3', name: '项目C', runAt: at(1), endAt: at(-1) }
      ];
      let queryCalls = 0;
      const query = async () => {
        queryCalls += 1;
        return rows.map(item => ({ targetType: 'project', targetId: item.id, name: item.name, runAt: item.runAt, schedule: { every: 3, unit: 'hour', endAt: item.endAt } }));
      };
      const { fastify } = await createApp({
        taskOptions: {
          scheduleOnStart: false,
          task: {
            'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query },
            'broken-type': {
              handler: async () => {},
              schedule: { every: 1, unit: 'day' },
              query: async () => {
                throw new Error('query failed');
              }
            }
          }
        }
      });
      await fastify.ready();
      await fastify.sequelize.instance.sync();
      const completedAt = new Date();
      await fastify.task.models.task.create({ type: 'scan-type', targetType: 'project', targetId: '1', status: 'success', completedAt, options: { scheduleKey: 'k1' } });
      fastify.task.services.startSchedules();
      const tick = await fastify.task.services.scheduleTick({ type: 'scan-type' });
      const callsBeforeList = queryCalls;
      const list = await fastify.task.services.listSchedules();
      const callsAfterList = queryCalls;
      rows = rows.filter(item => item.id !== '2');
      await fastify.task.services.scheduleTick({ type: 'scan-type' });
      const afterRemove = await fastify.task.services.listSchedules();
      fastify.task.services.stopSchedules();
      const tasks = await fastify.task.models.task.findAll({ where: { type: 'scan-type', status: 'pending' } });
      await fastify.close();

      expect(callsAfterList).to.equal(callsBeforeList);
      expect(tick).to.include({ total: 3, ended: 1 });
      expect(tasks.map(task => task.targetId).sort()).to.deep.equal(['1', '2']);
      const scans = list.filter(item => item.type === 'scan-type');
      expect(scans.map(item => item.name)).to.deep.equal(['项目B', '项目A', '项目C']);
      expect(scans[1]).to.include({ id: 'scan-type|project|1', targetId: '1', status: 'running', endAt: rows[0].endAt, nextRunAt: rows[0].runAt });
      expect(scans[1].lastRun.status).to.equal('success');
      expect(scans[1].lastRun.completedAt.getTime()).to.equal(completedAt.getTime());
      expect(scans[0]).to.include({ status: 'running', endAt: null, lastRun: null });
      expect(scans[2]).to.include({ status: 'ended', nextRunAt: null });
      expect(scans[2].endedAt).to.be.a('string');
      expect(list.find(item => item.type === 'broken-type')).to.be.undefined;
      expect(afterRemove.find(item => item.targetId === '2')).to.include({ status: 'ended', nextRunAt: null });
    });

    it('should filter and sort schedules through the schedules route', async () => {
      const at = hours => new Date(Date.now() + hours * 3600 * 1000).toISOString();
      const rows = [
        { id: '1', name: '秋季项目A', runAt: at(3), endAt: at(100) },
        { id: '2', name: '项目B', runAt: at(1), endAt: null },
        { id: '3', name: '秋季项目C', runAt: at(2), endAt: at(50) }
      ];
      const { fastify } = await createApp({
        taskOptions: {
          scheduleOnStart: false,
          task: {
            'scan-type': {
              handler: async () => {},
              schedule: { every: 5, unit: 'minute' },
              query: async () => rows.map(item => ({ targetType: 'project', targetId: item.id, name: item.name, runAt: item.runAt, schedule: { every: 3, unit: 'hour', endAt: item.endAt } }))
            },
            'other-type': { handler: async () => {}, schedule: { every: 1, unit: 'day' }, query: async () => [] }
          }
        }
      });
      await fastify.ready();
      await fastify.sequelize.instance.sync();
      await fastify.task.models.task.create({ type: 'scan-type', targetType: 'project', targetId: '1', status: 'failed', completedAt: new Date(), options: { scheduleKey: 'k1' } });
      await fastify.task.models.task.create({ type: 'scan-type', targetType: 'project', targetId: '3', status: 'success', completedAt: new Date(Date.now() - 60000), options: { scheduleKey: 'k3' } });
      fastify.task.services.startSchedules();
      await fastify.task.services.scheduleTick({ type: 'scan-type' });
      const get = async url => {
        const response = await fastify.inject({ method: 'GET', url: `/api/task/schedules${url}` });
        const body = JSON.parse(response.body);
        return { statusCode: response.statusCode, list: body.data || body };
      };
      const ids = ({ list }) => list.map(item => item.id);
      const byDefault = await get('');
      const byName = await get(`?filter[targetName]=${encodeURIComponent('秋季')}`);
      const byType = await get('?filter[type]=other-type');
      const failed = await get('?filter[lastRunStatus]=failed');
      const neverRun = await get('?filter[type]=scan-type&filter[lastRunStatus]=none');
      const stopped = await get('?filter[status]=stopped');
      const inRange = await get(`?filter[nextRunAt][startTime]=${at(1.5)}&filter[nextRunAt][endTime]=${at(2.5)}`);
      const byLastRun = await get('?sort[lastRunAt]=DESC');
      const byEndAt = await get('?filter[type]=scan-type&sort[endAt]=ASC');
      const badSort = await get('?sort[name]=ASC');
      fastify.task.services.stopSchedules();
      await fastify.close();

      expect(ids(byDefault)).to.deep.equal(['scan-type|project|2', 'scan-type|project|3', 'scan-type|project|1']);
      expect(ids(byName)).to.deep.equal(['scan-type|project|3', 'scan-type|project|1']);
      expect(ids(byType)).to.deep.equal([]);
      expect(ids(failed)).to.deep.equal(['scan-type|project|1']);
      expect(ids(neverRun)).to.deep.equal(['scan-type|project|2']);
      expect(ids(stopped)).to.deep.equal([]);
      expect(ids(inRange)).to.deep.equal(['scan-type|project|3']);
      expect(ids(byLastRun).slice(0, 2)).to.deep.equal(['scan-type|project|1', 'scan-type|project|3']);
      expect(ids(byEndAt)).to.deep.equal(['scan-type|project|3', 'scan-type|project|1', 'scan-type|project|2']);
      expect(badSort.statusCode).to.not.equal(200);
    });
  });

  describe('周期计划暂停与启动', () => {
    it('should pause and resume a target through routes and reflect it in the schedules list', async () => {
      const runAt = new Date(Date.now() + 3600 * 1000).toISOString();
      const { fastify } = await createApp({
        taskOptions: {
          scheduleOnStart: false,
          task: {
            'scan-type': {
              handler: async () => {},
              schedule: { every: 5, unit: 'minute' },
              query: async () => [
                { targetType: 'project', targetId: '1', name: '项目A', runAt },
                { targetType: 'project', targetId: '2', name: '项目B', runAt }
              ]
            }
          }
        }
      });
      await fastify.ready();
      await fastify.sequelize.instance.sync();
      fastify.task.services.startSchedules();
      const call = async (method, url, payload) => {
        const response = await fastify.inject({ method, url: `/api/task${url}`, payload });
        const body = JSON.parse(response.body);
        return { statusCode: response.statusCode, data: body.data === undefined ? body : body.data };
      };
      await fastify.task.services.scheduleTick({ type: 'scan-type' });
      const paused = await call('POST', '/schedules/pause', { type: 'scan-type', targetType: 'project', targetId: '1' });
      const afterPause = await call('GET', '/schedules');
      const pausedOnly = await call('GET', '/schedules?filter[status]=paused');
      const runningOnly = await call('GET', '/schedules?filter[status]=running');
      const resumed = await call('POST', '/schedules/resume', { type: 'scan-type', targetType: 'project', targetId: '1' });
      const afterResume = await call('GET', '/schedules');
      const badType = await call('POST', '/schedules/pause', { type: 'missing-type' });
      fastify.task.services.stopSchedules();
      await fastify.close();

      expect(paused.statusCode).to.equal(200);
      const row = afterPause.data.find(item => item.targetId === '1');
      expect(row).to.include({ status: 'paused', pauseScope: 'target' });
      expect(Math.abs(new Date(row.nextRunAt).getTime() - new Date(runAt).getTime())).to.be.at.most(1000);
      expect(row.pausedAt).to.be.a('string');
      expect(afterPause.data.find(item => item.targetId === '2')).to.include({ status: 'running', pauseScope: null, pausedAt: null });
      expect(pausedOnly.data.map(item => item.targetId)).to.deep.equal(['1']);
      expect(runningOnly.data.map(item => item.targetId)).to.deep.equal(['2']);
      expect(resumed.statusCode).to.equal(200);
      expect(afterResume.data.every(item => item.status === 'running')).to.be.true;
      expect(badType.statusCode).to.not.equal(200);
    });
  });

  describe('KVCache 注册', () => {
    const kvPath = require.resolve('@kne/fastify-kv-cache');
    let original;
    let registered;
    const createStore = () => {
      const store = new Map();
      return { store, get: async key => store.get(key) ?? null, set: async (key, value) => store.set(key, value), del: async key => store.delete(key) };
    };
    const declaration = source => ({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, source, query: async () => [] } });

    beforeEach(() => {
      registered = [];
      original = require.cache[kvPath];
      const plugin = fp(async (instance, opts) => {
        registered.push(opts);
        instance.decorate('KVCache', createStore());
      });
      require.cache[kvPath] = { id: kvPath, filename: kvPath, loaded: true, exports: plugin };
    });

    afterEach(() => {
      if (original) require.cache[kvPath] = original;
      else delete require.cache[kvPath];
    });

    it('should reuse fastify.KVCache registered by the host and not register another one', async () => {
      const existing = createStore();
      const { fastify } = await createApp({
        beforeTask: async instance => instance.decorate('KVCache', existing),
        taskOptions: { scheduleOnStart: false, kvCache: { mode: 'pg' }, task: declaration(async () => [1]) }
      });
      await fastify.ready();
      await fastify.task.services.getScheduleData({ type: 'scan-type' });
      await fastify.close();
      expect(registered).to.have.length(0);
      expect(existing.store.get('fastify-task:task:schedule:scan-type').data).to.deep.equal([1]);
    });

    it('should not register @kne/fastify-kv-cache without options.kvCache', async () => {
      const { fastify } = await createApp({ taskOptions: { scheduleOnStart: false, task: declaration(async () => [3]) } });
      await fastify.ready();
      const hasKVCache = fastify.hasDecorator('KVCache');
      await fastify.close();
      expect(registered).to.have.length(0);
      expect(hasKVCache).to.be.false;
    });

    it('should register @kne/fastify-kv-cache globally with options.kvCache when KVCache is missing', async () => {
      const { fastify } = await createApp({ taskOptions: { scheduleOnStart: false, kvCache: { mode: 'pg', namespace: 'app' }, task: declaration(async () => [2]) } });
      await fastify.ready();
      await fastify.task.services.getScheduleData({ type: 'scan-type' });
      const { KVCache } = fastify;
      await fastify.close();
      expect(registered).to.deep.equal([{ mode: 'pg', namespace: 'app' }]);
      expect(KVCache.store.get('fastify-task:task:schedule:scan-type').data).to.deep.equal([2]);
    });
  });

  describe('启动恢复陈旧任务测试', () => {
    let storage;

    beforeEach(async () => {
      storage = path.join(os.tmpdir(), `fastify-task-startup-${process.pid}-${Date.now()}.sqlite`);
      const { fastify } = await createApp({ storage });
      await fastify.ready();
      await fastify.sequelize.instance.sync();
      const { task } = fastify.task.models;
      const base = { type: 'test-type', scriptName: 'index', targetId: '1', targetType: 'document', runnerType: 'system', status: 'running' };
      const stale = await task.create(
        Object.assign({}, base, {
          input: { name: 'stale' },
          startedAt: new Date(Date.now() - 2 * 60 * 60 * 1000)
        })
      );
      await task.create(Object.assign({}, base, { input: { name: 'fresh' }, startedAt: new Date() }));
      // Sequelize 创建/update 常把 updatedAt 写成当前时间；直接写库模拟无心跳僵死任务
      const tableName = typeof task.getTableName() === 'string' ? task.getTableName() : task.getTableName().tableName;
      await fastify.sequelize.instance.query(`UPDATE ${tableName} SET updated_at = datetime('now', '-2 hours') WHERE id = ?`, {
        replacements: [stale.id]
      });
      await fastify.close();
    });

    afterEach(() => {
      fs.rmSync(storage, { force: true });
    });

    const getStatusByName = async fastify => {
      const tasks = await fastify.task.models.task.findAll();
      return Object.fromEntries(tasks.map(item => [item.input.name, item.status]));
    };

    it('should fail only stale running tasks on ready by default', async () => {
      const { fastify } = await createApp({
        storage,
        taskOptions: {
          cronTime: '*/1 * * * *',
          taskTimeout: 60 * 60 * 1000
        }
      });
      await fastify.ready();
      const statusByName = await getStatusByName(fastify);
      await fastify.close();

      expect(statusByName).to.deep.equal({ stale: 'failed', fresh: 'running' });
    });

    it('should keep running tasks when recoverRunningTasksOnStart is false', async () => {
      const { fastify } = await createApp({ storage, taskOptions: { cronTime: '*/1 * * * *', recoverRunningTasksOnStart: false } });
      await fastify.ready();
      const statusByName = await getStatusByName(fastify);
      await fastify.close();

      expect(statusByName).to.deep.equal({ stale: 'running', fresh: 'running' });
    });
  });

  describe('真实 sqlite 目标名称搜索测试', () => {
    let fastify;

    beforeEach(async () => {
      ({ fastify } = await createApp());
      await fastify.ready();
      await fastify.sequelize.instance.sync();
      const { create } = fastify.task.services;
      await create({ type: 'test-type', targetId: '1', targetType: 'document', input: { name: 'Caribbean Cruise' } });
      await create({ type: 'test-type', targetId: '2', targetType: 'document', input: { name: 'Alpine Trip' } });
      await create({ type: 'test-type', targetId: '3', targetType: 'document' });
    });

    afterEach(async () => {
      await fastify.close();
    });

    it('should match input.name case-insensitively through services.list', async () => {
      const result = await fastify.task.services.list({ filter: { targetName: 'cARIB' } });

      expect(result.totalCount).to.equal(1);
      expect(result.pageData[0].input.name).to.equal('Caribbean Cruise');
    });

    it('should match input.name through bracket query on the list route', async () => {
      const response = await fastify.inject({ method: 'GET', url: `/api/task/list?filter[targetName]=${encodeURIComponent('TRIP')}` });
      const body = JSON.parse(response.body);
      const data = body.data || body;

      expect(response.statusCode).to.equal(200);
      expect(data.totalCount).to.equal(1);
      expect(data.pageData[0].input.name).to.equal('Alpine Trip');
    });
  });
});
