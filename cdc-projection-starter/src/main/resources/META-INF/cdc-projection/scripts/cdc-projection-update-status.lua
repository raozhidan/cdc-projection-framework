local taskKey = KEYS[1]
local claimedKey = KEYS[2]
local failedKey = KEYS[3]
local deadKey = KEYS[4]
local member = ARGV[1]
local leaseToken = ARGV[2]
local status = ARGV[3]

local existing = redis.call('HGET', taskKey, 'leaseToken')
if existing ~= leaseToken then return 0 end

redis.call('HSET', taskKey, 'taskStatus', status, 'updatedAt', ARGV[4])
if ARGV[5] ~= '' then
  redis.call('HSET', taskKey, 'errorCode', ARGV[5], 'errorSummary', ARGV[6])
end
redis.call('HDEL', claimedKey, member)
local normalizedMember = string.match(member, '^[^:]+:(.*)$')
if status == 'FAILED' then
  redis.call('SADD', failedKey, normalizedMember)
  redis.call('SREM', deadKey, normalizedMember)
elseif status == 'DEAD' then
  redis.call('SADD', deadKey, normalizedMember)
  redis.call('SREM', failedKey, normalizedMember)
end
return 1
