module.exports = ({ DataTypes, definePrimaryType }) => {
  return {
    model: {
      type: {
        type: DataTypes.STRING,
        comment: '任务类型',
        allowNull: false
      },
      targetType: {
        type: DataTypes.STRING,
        comment: '目标对象类型，为空表示任务声明自身（整个任务类型）'
      },
      targetId: definePrimaryType('targetId', {
        comment: '目标对象id，为空表示任务声明自身（整个任务类型）',
        allowNull: true
      }),
      name: {
        type: DataTypes.STRING,
        comment: '目标名称，如项目名'
      },
      schedule: {
        type: DataTypes.JSON,
        comment: '执行规则：{ every, unit } 或 { cron }，可含 timezone、sendAt、endAt',
        defaultValue: null
      },
      endAt: {
        type: DataTypes.DATE,
        comment: '结束时间，为空表示无结束时间'
      },
      nextRunAt: {
        type: DataTypes.DATE,
        comment: '最近一次扫描得到的下次执行时间'
      },
      status: {
        type: DataTypes.ENUM('running', 'paused', 'ended'),
        comment: '状态：running 运行中 / paused 已暂停（不再生成新任务）/ ended 已结束',
        defaultValue: 'running',
        allowNull: false
      },
      pausedAt: {
        type: DataTypes.DATE,
        comment: '暂停时间'
      },
      pausedUserId: definePrimaryType('pausedUserId', {
        comment: '暂停操作人',
        allowNull: true
      }),
      endedAt: {
        type: DataTypes.DATE,
        comment: '变为已结束的时间'
      }
    },
    options: {
      comment: '周期计划：每个任务类型下每个目标一行，由周期扫描同步',
      indexes: [{ fields: ['type', 'target_type', 'target_id'] }, { fields: ['type', 'status'] }]
    }
  };
};
