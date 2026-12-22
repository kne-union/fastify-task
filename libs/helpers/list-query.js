/** 把 filter[key]=value / filter[key][child]=value 形式的扁平 query 参数合并成 filter / sort 对象 */
const normalizeListQuery = (query = {}) => {
  const normalized = Object.assign({}, query);

  Object.entries(query || {}).forEach(([rawKey, value]) => {
    const match = rawKey.match(/^(filter|sort)\[([^\]]+)\](?:\[([^\]]+)\])?$/);
    if (!match) {
      return;
    }

    const [, root, key, childKey] = match;
    if (!normalized[root] || typeof normalized[root] !== 'object' || Array.isArray(normalized[root])) {
      normalized[root] = {};
    }

    if (childKey) {
      if (!normalized[root][key] || typeof normalized[root][key] !== 'object' || Array.isArray(normalized[root][key])) {
        normalized[root][key] = {};
      }
      normalized[root][key][childKey] = value;
    } else {
      normalized[root][key] = value;
    }
    delete normalized[rawKey];
  });

  return normalized;
};

/** 校验并规整排序方向，返回 ASC / DESC */
const normalizeSortDirection = direction => {
  const normalizedDirection = String(direction || '').toUpperCase();
  if (!['ASC', 'DESC'].includes(normalizedDirection)) {
    throw new Error(`不支持的排序方向:${direction}`);
  }
  return normalizedDirection;
};

module.exports = { normalizeListQuery, normalizeSortDirection };
