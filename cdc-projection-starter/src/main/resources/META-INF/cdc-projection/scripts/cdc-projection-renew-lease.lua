local taskKey = KEYS[1]
local claimedKey = KEYS[2]
local member = ARGV[1]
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
