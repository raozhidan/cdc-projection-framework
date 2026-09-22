local taskKey = KEYS[1]
local queueKey = KEYS[2]
local idSeqKey = KEYS[3]
local idMapKey = KEYS[4]
local claimedKey = KEYS[5]
local failedKey = KEYS[6]
local deadKey = KEYS[7]
local member = ARGV[1]
local requestedVersion = tonumber(ARGV[2])
local dirtyScope = tonumber(ARGV[3])
local sourceType = ARGV[4]
local now = tonumber(ARGV[5])

local exists = redis.call('EXISTS', taskKey)
local taskId
if exists == 1 then
  taskId = tonumber(redis.call('HGET', taskKey, 'id'))
  if taskId == nil then
    taskId = redis.call('INCR', idSeqKey)
    redis.call('HSET', taskKey, 'id', taskId)
  end
else
  taskId = redis.call('INCR', idSeqKey)
end
redis.call('HSET', idMapKey, tostring(taskId), ARGV[7] .. ':' .. member)

local prevVersion = tonumber(redis.call('HGET', taskKey, 'requestedVersion')) or 0
local prevScope = tonumber(redis.call('HGET', taskKey, 'dirtyScope')) or 0
local prevRevision = tonumber(redis.call('HGET', taskKey, 'taskRevision')) or 0

local newVersion = math.max(prevVersion, requestedVersion)
local newScope = bit.bor(prevScope, dirtyScope or 0)
local newRevision = prevRevision + 1

local status = redis.call('HGET', taskKey, 'taskStatus')
local claimUntil = tonumber(redis.call('HGET', taskKey, 'claimUntil') or '0')
local inFlight = status == 'CLAIMED' and claimUntil >= now

if inFlight then
  redis.call('HSET', taskKey,
    'requestedVersion', newVersion,
    'dirtyScope', newScope,
    'taskRevision', newRevision,
    'sourceType', sourceType,
    'updatedAt', now)
else
  redis.call('HSET', taskKey,
    'id', taskId,
    'tenantId', ARGV[6],
    'projectionCode', ARGV[7],
    'aggregateId', ARGV[8],
    'requestedVersion', newVersion,
    'dirtyScope', newScope,
    'taskRevision', newRevision,
    'taskStatus', 'PENDING',
    'sourceType', sourceType,
    'attemptCount', 0,
    'techAttempts', 0,
    'version', 1,
    'createdAt', now,
    'updatedAt', now,
    'leaseToken', '',
    'claimOwner', '',
    'claimUntil', 0,
    'nextRetryAt', 0,
    'errorCode', '',
    'errorSummary', '')
  redis.call('HDEL', claimedKey, member)
  redis.call('SREM', failedKey, member)
  redis.call('SREM', deadKey, member)
end

local score = now
if redis.call('ZSCORE', queueKey, member) then
  score = redis.call('ZSCORE', queueKey, member)
end
redis.call('ZADD', queueKey, score, member)

-- ===== 增量负载：事件序列随任务落库 =====
-- ARGV[9] = 事件负载 JSON（可为空串 = 无负载，等价于普通合并登记）
-- ARGV[10] = 单任务最大事件数阈值，超出后保留最近 N 条并标记 needsFull 退化全量兜底
local payload = ARGV[9]
if payload ~= nil and payload ~= '' then
  local eventsKey = taskKey .. ':events'
  redis.call('RPUSH', eventsKey, payload)
  local maxEvents = tonumber(ARGV[10] or '32')
  local evLen = tonumber(redis.call('LLEN', eventsKey))
  if evLen > maxEvents then
    redis.call('LTRIM', eventsKey, -(maxEvents), -1)
    redis.call('HSET', taskKey, 'needsFull', 1)
  end
end

return {tostring(taskId), tostring(newRevision)}
