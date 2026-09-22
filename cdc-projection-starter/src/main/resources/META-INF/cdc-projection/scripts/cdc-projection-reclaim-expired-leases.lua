local claimedKey = KEYS[1]
local queueKey = KEYS[2]
local taskPrefix = ARGV[1]
local now = tonumber(ARGV[2] or '0') or 0
local reclaimed = 0
local entries = redis.call('HGETALL', claimedKey)
for i = 1, #entries, 2 do
  local member = entries[i]
  local leaseToken = entries[i + 1]
  local taskKey = taskPrefix .. member
  local claimUntil = tonumber(redis.call('HGET', taskKey, 'claimUntil') or '0') or 0
  if claimUntil < now then
    local existingToken = redis.call('HGET', taskKey, 'leaseToken')
    if existingToken == leaseToken then
      redis.call('HSET', taskKey,
        'taskStatus', 'PENDING',
        'leaseToken', '',
        'claimOwner', '',
        'claimUntil', 0,
        'updatedAt', now)
      redis.call('ZADD', queueKey, now, member)
    end
    redis.call('HDEL', claimedKey, member)
    reclaimed = reclaimed + 1
  end
end
return reclaimed
