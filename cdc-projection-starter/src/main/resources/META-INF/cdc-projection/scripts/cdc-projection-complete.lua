local taskKey = KEYS[1]
local claimedKey = KEYS[2]
local idMapKey = KEYS[3]
local failedKey = KEYS[4]
local deadKey = KEYS[5]
local queueKey = KEYS[6]
local member = ARGV[1]
local leaseToken = ARGV[2]
local claimedRevision = tonumber(ARGV[3])
local taskId = ARGV[6]

local existing = redis.call('HGET', taskKey, 'leaseToken')
if existing ~= leaseToken then return 0 end

local currentRevision = tonumber(redis.call('HGET', taskKey, 'taskRevision'))
if currentRevision > claimedRevision then return 0 end

-- 队列与各类索引的 member 格式为 {tenantId}:{aggregateId}，
-- 而此处 member 为 {projectionCode}:{tenantId}:{aggregateId}（由 idMap 反查得到），
-- 必须先归一化，否则 HDEL/SREM/ZREM 拼写不一致导致索引永久残留、任务被反复空扫或复活。
local indexMember = string.match(member, '^[^:]+:(.*)$')

redis.call('HSET', taskKey, 'taskStatus', 'DONE', 'updatedAt', ARGV[4])
-- 成功完成：事件序列与超限标记一并原子清理（写入成功才清，失败重试时 revision 未推进不会走到这里，
-- 事件序列保留供增量重试；revision 已推进返回 0 同样不删，供重处理读取）
redis.call('DEL', taskKey .. ':events')
redis.call('HDEL', taskKey, 'needsFull')
if indexMember and indexMember ~= '' then
  redis.call('HDEL', claimedKey, indexMember)
  redis.call('SREM', failedKey, indexMember)
  redis.call('SREM', deadKey, indexMember)
  -- 兜底移除队列 ZSet 中的 member：完成逻辑不再依赖 claim 阶段已 ZREM，
  -- 避免 doneTtl 关闭或异常路径下 member 永久残留在队列被反复空扫。
  redis.call('ZREM', queueKey, indexMember)
end

-- taskId → member 反查索引始终清理（与 doneTtl 解耦）：
-- 即便关闭 TTL 保留任务 Hash 供审计，也不应让 idMap 无限增长。
if taskId and taskId ~= '' then
  redis.call('HDEL', idMapKey, taskId)
end

-- 任务 Hash 按 doneTtl 过期（默认 1 天），保留窗口供对账/幂等查重；
-- 仅当 doneTtl > 0 时设置过期，doneTtl = 0 视为永久保留（审计用途）。
local doneTtl = tonumber(ARGV[5])
if doneTtl > 0 then
  redis.call('EXPIRE', taskKey, doneTtl)
end
return 1
