module.exports = ({ DataTypes, definePrimaryType }) => {
  return {
    model: {
      taskId: definePrimaryType('taskId', {
        comment: '所属任务ID',
        allowNull: false
      }),
      message: {
        type: DataTypes.TEXT,
        comment: '日志消息'
      },
      data: {
        type: DataTypes.JSON,
        comment: '日志数据',
        defaultValue: null
      }
    },
    options: {
      comment: '任务执行日志',
      indexes: [{ fields: ['task_id', 'created_at'] }]
    }
  };
};
