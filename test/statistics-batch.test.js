const { expect } = require('chai');
const sinon = require('sinon');
const { createTestContext, mockStatQuery } = require('./helpers/context');

describe('@kne/fastify-task - statistics 批量查询', () => {
  const context = createTestContext();
  let fastify;

  beforeEach(() => {
    context.reset();
  });

  afterEach(async () => {
    if (fastify) {
      await fastify.close();
      fastify = null;
    }
    context.restore();
  });

  it('queryStatistics 日桶走一次 query.batch，小时分布走 query.buckets', async () => {
    fastify = await context.createFastify();
    await fastify.ready();
    mockStatQuery(fastify.taskStatistics.query.total, []);

    const clock = sinon.useFakeTimers(new Date('2026-06-09T09:27:30.000Z'));
    try {
      await fastify.task.services.queryStatistics({ range: '1m', timezone: 'Asia/Shanghai' });

      const batchCalls = fastify.taskStatistics.query.batch.getCalls();
      expect(batchCalls).to.have.length(1);
      const requests = batchCalls[0].args[0];
      // 30 个日桶 × 4 指标走单次 batch；小时分布不再拆窗口塞进 batch
      expect(requests.length).to.equal(30 * 4);
      expect(requests.every(r => r.type === 'total' && Array.isArray(r.groupBy))).to.equal(true);

      // 小时分布：4 个指标各一次 query.buckets（1h 单位桶），不再逐窗构造请求对象
      const bucketCalls = fastify.taskStatistics.query.buckets.getCalls();
      expect(bucketCalls).to.have.length(4);
      expect(bucketCalls.every(c => c.args[0].level === '1h')).to.equal(true);
    } finally {
      clock.restore();
    }
  });

  it('SSE fetchData 今日汇总走 query.batch，小时分布走 query.buckets', async () => {
    fastify = await context.createFastify();
    await fastify.ready();
    mockStatQuery(fastify.taskStatistics.query.total, []);

    await fastify.inject({ method: 'GET', url: '/api/task/statistics/sse' });
    const fetchData = fastify.taskStatistics.sse.send.firstCall.args[1].fetchData;

    const clock = sinon.useFakeTimers(new Date('2026-06-09T09:27:30.000Z'));
    try {
      const result = await fetchData({ timezone: 'Asia/Shanghai' });
      expect(result).to.exist;

      const batchCalls = fastify.taskStatistics.query.batch.getCalls();
      expect(batchCalls).to.have.length(1);
      const requests = batchCalls[0].args[0];
      // 今日汇总 4 个指标走单次 batch；小时分布改走 buckets
      expect(requests).to.have.length(4);
      const bucketCalls = fastify.taskStatistics.query.buckets.getCalls();
      expect(bucketCalls).to.have.length(4);
      expect(bucketCalls.every(c => c.args[0].level === '1h')).to.equal(true);
    } finally {
      clock.restore();
    }
  });
});
