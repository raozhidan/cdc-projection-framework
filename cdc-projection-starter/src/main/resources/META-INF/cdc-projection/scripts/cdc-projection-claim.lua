local taskKey = KEYS[1]
local queueKey = KEYS[2]
local claimedKey = KEYS[3]
local member = ARGV[1]
local leaseToken = ARGV[2]
local claimOwner = ARGV[3]
local leaseUntil = tonumber(ARGV[4])
local now = tonumber(ARGV[5])

local status = redis.call('HGET', taskKey, 'taskStatus')
local leaseTokenExisting = redis.call('HGET', taskKey, 'leaseToken')
local leaseUntilExisting = tonumber(redis.call('HGET', taskKey, 'claimUntil') or '0')

local canClaim = false
if status == 'PENDING' then
  canClaim = true
elseif status == 'RETRY_WAIT' then
  local nextRetry = tonumber(redis.call('HGET', taskKey, 'nextRetryAt') or '0')
  if nextRetry <= now then canClaim = true end
end

if canClaim and (not leaseTokenExisting or leaseTokenExisting == '' or leaseUntilExisting < now) then
  local taskId = redis.call('HGET', taskKey, 'id')
  local revision = redis.call('HGET', taskKey, 'taskRevision')
  local attemptCount = tonumber(redis.call('HGET', taskKey, 'attemptCount') or '0') + 1

  redis.call('HSET', taskKey,
    'taskStatus', 'CLAIMED',
    'claimOwner', claimOwner,
    'leaseToken', leaseToken,
    'claimUntil', leaseUntil,
    'attemptCount', attemptCount,
    'updatedAt', now)

  redis.call('ZREM', queueKey, member)
  redis.call('HSET', claimedKey, member, leaseToken)

  return {taskId, revision}
end

return nil
