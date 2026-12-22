const { expect } = require('chai');
const sinon = require('sinon');
const { createTestContext } = require('./helpers/context');

const at = iso => new Date(iso).getTime();
const iso = time => new Date(time).toISOString();

const LOCK_KEY = 'fastify-task:task:schedule-lock:scan-type';

/** 多个实例共享同一个 store，acquire 的判断与写入同步完成（等价于 SET NX EX / INSERT ON CONFLICT 的原子性） */
const createSharedKV = (store = new Map()) => {
  const alive = key => {
    const entry = store.get(key);
    return entry && entry.expiresAt > Date.now() ? entry : null;
  };
  return {
    store,
    create: () => ({
      get: async key => alive(key)?.value ?? null,
      set: async (key, value) => store.set(key, { value, expiresAt: Infinity }),
      del: async key => store.delete(key),
      acquire: sinon.spy(async (key, value, ttl) => {
        await Promise.resolve();
        if (alive(key)) return false;
        store.set(key, { value, expiresAt: Date.now() + ttl * 1000 });
        return true;
      })
    })
  };
};

describe('@kne/fastify-task - 多实例周期巡检抢锁', function () {
  this.timeout(10000);

  const context = createTestContext();
  let instances = [];
  let clock;

  const flush = async () => {
    for (let i = 0; i < 20; i += 1) {
      await Promise.resolve();
    }
  };

  /** 同一个 context 创建的实例共享 task / schedulePlan 数据，模拟多个实例连同一个数据库 */
  const createInstance = async ({ kv, schedule = { every: 5, unit: 'minute' }, query = sinon.stub().resolves([{ targetType: 'project', targetId: 'p1' }]) } = {}) => {
    const fastify = await context.createFastify({ task: { 'scan-type': { handler: async () => {}, schedule, query } } });
    if (kv) fastify.decorate('KVCache', kv);
    await fastify.ready();
    instances.push(fastify);
    return { fastify, query, kv };
  };

  const listTasks = () => instances[0].task.models.task.findAll({ where: { type: 'scan-type' } });

  const useClock = () => {
    clock = sinon.useFakeTimers({ now: at('2026-12-22T01:02:00.000Z'), toFake: ['setTimeout', 'clearTimeout', 'Date'] });
  };

  const tick = async ms => {
    await clock.tickAsync(ms);
    await flush();
  };

  beforeEach(() => {
    context.reset();
  });

  afterEach(async () => {
    if (clock) {
      clock.restore();
      clock = null;
    }
    for (const fastify of instances) {
      await fastify.close();
    }
    instances = [];
    context.restore();
  });

  it('should let only one of several instances run the same beat and create no duplicated tasks', async () => {
    const shared = createSharedKV();
    const apps = [await createInstance({ kv: shared.create() }), await createInstance({ kv: shared.create() }), await createInstance({ kv: shared.create() })];
    useClock();
    apps.forEach(({ fastify }) => fastify.task.services.startSchedules());

    await tick(3 * 60 * 1000);

    const acquired = await Promise.all(apps.map(({ kv }) => kv.acquire.firstCall.returnValue));
    expect(acquired.filter(Boolean)).to.have.length(1);
    expect(apps.reduce((sum, { query }) => sum + query.callCount, 0)).to.equal(1);
    const tasks = await listTasks();
    expect(tasks).to.have.length(1);
    expect(tasks[0].options.scheduleKey).to.equal('scan-type|project|p1|2026-12-22T01:05:00.000Z');
    apps.forEach(({ kv }) => {
      expect(kv.acquire.firstCall.args[0]).to.equal(LOCK_KEY);
      expect(kv.acquire.firstCall.args[1]).to.include({ tickAt: '2026-12-22T01:05:00.000Z' });
    });

    await tick(5 * 60 * 1000);

    expect(apps.reduce((sum, { query }) => sum + query.callCount, 0)).to.equal(2);
    expect((await listTasks()).map(task => task.options.scheduleKey)).to.deep.equal(['scan-type|project|p1|2026-12-22T01:05:00.000Z', 'scan-type|project|p1|2026-12-22T01:10:00.000Z']);
  });

  it('should let any instance take the next beat after the lock expires', async () => {
    const shared = createSharedKV();
    const first = await createInstance({ kv: shared.create() });
    const second = await createInstance({ kv: shared.create() });
    useClock();
    first.fastify.task.services.startSchedules();
    second.fastify.task.services.startSchedules();

    await tick(3 * 60 * 1000);
    expect(first.query.callCount).to.equal(1);
    expect(second.query.callCount).to.equal(0);
    expect(await second.kv.acquire.firstCall.returnValue).to.be.false;
    expect(shared.store.get(LOCK_KEY).expiresAt).to.equal(at('2026-12-22T01:05:00.000Z') + 150 * 1000);

    first.fastify.task.services.stopSchedules();
    await tick(5 * 60 * 1000);

    expect(await second.kv.acquire.secondCall.returnValue).to.be.true;
    expect(second.query.callCount).to.equal(1);
    expect((await listTasks()).map(task => task.options.scheduleKey)).to.deep.equal(['scan-type|project|p1|2026-12-22T01:05:00.000Z', 'scan-type|project|p1|2026-12-22T01:10:00.000Z']);
  });

  it('should skip the beat while another holder keeps the lock', async () => {
    const shared = createSharedKV();
    shared.store.set(LOCK_KEY, { value: { instanceId: 'other' }, expiresAt: at('2026-12-22T01:06:00.000Z') });
    const app = await createInstance({ kv: shared.create() });
    useClock();
    app.fastify.task.services.startSchedules();

    await tick(3 * 60 * 1000);
    expect(app.kv.acquire.callCount).to.equal(1);
    expect(app.query.callCount).to.equal(0);
    expect(await listTasks()).to.have.length(0);

    await tick(5 * 60 * 1000);
    expect(app.kv.acquire.callCount).to.equal(2);
    expect(app.query.callCount).to.equal(1);
  });

  it('should compute ttl as half of the interval to the next beat', async () => {
    const shared = createSharedKV();
    const fiveMinutes = await createInstance({ kv: shared.create() });
    useClock();
    fiveMinutes.fastify.task.services.startSchedules();
    await tick(3 * 60 * 1000);
    expect(fiveMinutes.kv.acquire.firstCall.args[2]).to.equal(150);
    fiveMinutes.fastify.task.services.stopSchedules();
    clock.restore();
    clock = null;

    context.reset();
    const hourly = await createInstance({ kv: createSharedKV().create(), schedule: { cron: '0 * * * *' } });
    useClock();
    hourly.fastify.task.services.startSchedules();
    await tick(58 * 60 * 1000);
    expect(hourly.kv.acquire.firstCall.args[1]).to.include({ tickAt: '2026-12-22T02:00:00.000Z' });
    expect(hourly.kv.acquire.firstCall.args[2]).to.equal(1800);
  });

  it('should fall back to every instance running the beat and warn once when KVCache.acquire is missing', async () => {
    const store = new Map();
    const legacyKV = { get: async key => store.get(key) ?? null, set: async (key, value) => store.set(key, value), del: async key => store.delete(key) };
    const first = await createInstance({ kv: legacyKV });
    const second = await createInstance();
    useClock();
    first.fastify.task.services.startSchedules();
    first.fastify.task.services.startSchedules();
    second.fastify.task.services.startSchedules();

    await tick(3 * 60 * 1000);

    expect(first.query.callCount).to.equal(1);
    expect(second.query.callCount).to.equal(1);
    [first, second].forEach(({ fastify }) => {
      expect(fastify.log.warn.withArgs(sinon.match(/不支持 acquire/)).callCount).to.equal(1);
    });
  });

  it('should not warn about locking when KVCache supports acquire', async () => {
    const app = await createInstance({ kv: createSharedKV().create() });
    app.fastify.task.services.startSchedules();
    expect(app.fastify.log.warn.calledWithMatch(sinon.match(/不支持 acquire/))).to.be.false;
  });

  it('should log and skip the beat when acquire throws, then keep scheduling', async () => {
    const kv = createSharedKV().create();
    const acquire = kv.acquire;
    kv.acquire = sinon.stub().callsFake(acquire);
    kv.acquire.onFirstCall().rejects(new Error('kv down'));
    const app = await createInstance({ kv });
    useClock();
    app.fastify.task.services.startSchedules();

    await tick(3 * 60 * 1000);
    expect(app.query.callCount).to.equal(0);
    expect(app.fastify.log.error.calledWithMatch(sinon.match.any, '周期任务巡检抢锁失败，跳过本轮')).to.be.true;

    await tick(5 * 60 * 1000);
    expect(app.query.callCount).to.equal(1);
    expect(iso(app.query.firstCall.args[0].tickAt)).to.equal('2026-12-22T01:10:00.000Z');
  });

  it('refreshSchedule should not acquire the lock and runs even while another instance holds it', async () => {
    const shared = createSharedKV();
    shared.store.set(LOCK_KEY, { value: { instanceId: 'other' }, expiresAt: Infinity });
    const app = await createInstance({ kv: shared.create() });

    const result = await app.fastify.task.services.refreshSchedule({ type: 'scan-type' });

    expect(app.kv.acquire.called).to.be.false;
    expect(app.query.callCount).to.equal(1);
    expect(result.tick.created).to.have.length(1);
  });
});
