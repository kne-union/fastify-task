const { expect } = require('chai');
const { buildHourWindowSpecs, MAX_HOUR_WINDOWS } = require('../libs/helpers/statistics-v2-adapter');

// 小时窗口边界回归：非整点起点丢首窗、整点终点零长度窗口、超限静默截断。
describe('@kne/fastify-task - 小时窗口边界', () => {
  it('非整点 startTime 应保留首个不完整小时窗（用 max 截断而非丢弃）', () => {
    const specs = buildHourWindowSpecs({
      startTime: new Date('2026-06-09T00:30:00.000Z'),
      endTime: new Date('2026-06-09T03:00:00.000Z')
    });
    // 00:30-01:00、01:00-02:00、02:00-03:00 共 3 个窗口，首窗从 00:30 起
    expect(specs).to.have.length(3);
    expect(specs[0].from.toISOString()).to.equal('2026-06-09T00:30:00.000Z');
    expect(specs[0].to.toISOString()).to.equal('2026-06-09T01:00:00.000Z');
    expect(specs.every(s => s.to > s.from)).to.equal(true);
  });

  it('endTime 恰好整点时不应产生零长度窗口', () => {
    const specs = buildHourWindowSpecs({
      startTime: new Date('2026-06-09T00:00:00.000Z'),
      endTime: new Date('2026-06-09T03:00:00.000Z')
    });
    expect(specs).to.have.length(3);
    expect(specs.every(s => s.to > s.from)).to.equal(true);
    expect(specs.some(s => s.from.getTime() === s.to.getTime())).to.equal(false);
  });

  it('带时区时按客户端时区小时边界构造，非整点 UTC 起点也不丢窗', () => {
    // Asia/Shanghai = UTC+8，00:30Z = 08:30 本地；窗口按本地整点切分
    const specs = buildHourWindowSpecs({
      startTime: new Date('2026-06-09T00:30:00.000Z'),
      endTime: new Date('2026-06-09T02:30:00.000Z'),
      timezone: 'Asia/Shanghai'
    });
    expect(specs.length).to.be.greaterThan(0);
    expect(specs[0].date).to.equal('2026-06-09');
    expect(specs[0].hour).to.equal(8);
    expect(specs.every(s => s.to > s.from)).to.equal(true);
  });

  it('窗口数超过上限时显式抛错，而非静默截断', () => {
    const start = new Date('2026-01-01T00:00:00.000Z').getTime();
    const end = start + MAX_HOUR_WINDOWS * 3600000 + 3600000;
    expect(() => buildHourWindowSpecs({ startTime: new Date(start), endTime: new Date(end) })).to.throw(/超过上限/);
  });

  it('endTime <= startTime 时返回空数组', () => {
    expect(buildHourWindowSpecs({ startTime: new Date(1000), endTime: new Date(1000) })).to.deep.equal([]);
    expect(buildHourWindowSpecs({ startTime: new Date(2000), endTime: new Date(1000) })).to.deep.equal([]);
  });
});
