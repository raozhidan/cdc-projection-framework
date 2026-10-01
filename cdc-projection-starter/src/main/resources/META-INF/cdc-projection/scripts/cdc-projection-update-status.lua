local taskKey = KEYS[1]
local claimedKey = KEYS[2]
local failedKey = KEYS[3]
local deadKey = KEYS[4]
-- 入参 member 由 idMap 反查得到，恒为 {projectionCode}:{tenantId}:{aggregateId}，
-- claimed/failed/dead 索引统一存 {tenantId}:{aggregateId}，先归一化，否则 HDEL 命中不到、
-- 失败/死信集合写入带前缀的脏 member，状态查询会失真。
local member = string.match(ARGV[1], '^[^:]+:(.*)$') or ARGV[1]
local leaseToken = ARGV[2]
local status = ARGV[3]

local existing = redis.call('HGET', taskKey, 'leaseToken')
if existing ~= leaseToken then return 0 end

redis.call('HSET', taskKey, 'taskStatus', status, 'updatedAt', ARGV[4])
if ARGV[5] ~= '' then
  redis.call('HSET', taskKey, 'errorCode', ARGV[5], 'errorSummary', ARGV[6])
end
redis.call('HDEL', claimedKey, member)
if status == 'FAILED' then
  redis.call('SADD', failedKey, member)
  redis.call('SREM', deadKey, member)
elseif status == 'DEAD' then
  redis.call('SADD', deadKey, member)
  redis.call('SREM', failedKey, member)
end
return 1
