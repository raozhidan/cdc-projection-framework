local taskKey = KEYS[1]
local claimedKey = KEYS[2]
-- 入参 member 由 idMap 反查得到，恒为 {projectionCode}:{tenantId}:{aggregateId}，
-- claimed 索引只存 {tenantId}:{aggregateId}，先归一化避免写入带前缀的脏索引项。
local member = string.match(ARGV[1], '^[^:]+:(.*)$') or ARGV[1]
local leaseToken = ARGV[2]
local claimOwner = ARGV[3]
local leaseUntil = tonumber(ARGV[4])

local existing = redis.call('HGET', taskKey, 'leaseToken')
if existing == leaseToken then
  redis.call('HSET', taskKey, 'claimUntil', leaseUntil, 'updatedAt', leaseUntil)
  redis.call('HSET', claimedKey, member, leaseToken)
  return 1
end
return 0
