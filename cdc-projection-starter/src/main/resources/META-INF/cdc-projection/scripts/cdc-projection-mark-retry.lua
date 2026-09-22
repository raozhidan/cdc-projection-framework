local taskKey = KEYS[1]
local queueKey = KEYS[2]
local claimedKey = KEYS[3]
local failedKey = KEYS[4]
local member = ARGV[1]
local leaseToken = ARGV[2]
local nextRetry = tonumber(ARGV[3])
local technical = tonumber(ARGV[6])
local errorCode = ARGV[4]
local errorSummary = ARGV[5]

local existing = redis.call('HGET', taskKey, 'leaseToken')
if existing ~= leaseToken then return 0 end

if technical == 1 then
  local techAttempts = tonumber(redis.call('HGET', taskKey, 'techAttempts') or '0') + 1
  redis.call('HSET', taskKey,
    'taskStatus', 'RETRY_WAIT',
    'nextRetryAt', nextRetry,
    'techAttempts', techAttempts,
    'errorCode', errorCode,
    'errorSummary', errorSummary,
    'leaseToken', '',
    'claimOwner', '',
    'updatedAt', nextRetry)
else
  redis.call('HSET', taskKey,
    'taskStatus', 'RETRY_WAIT',
    'nextRetryAt', nextRetry,
    'errorCode', errorCode,
    'errorSummary', errorSummary,
    'leaseToken', '',
    'claimOwner', '',
    'updatedAt', nextRetry)
end

redis.call('ZADD', queueKey, nextRetry, member)
redis.call('HDEL', claimedKey, member)
redis.call('SREM', failedKey, member)
return 1
