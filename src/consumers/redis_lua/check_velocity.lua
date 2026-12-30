-- =============================================================================
-- Script Lua atomique : Lecture de vélocité en fenêtre glissante (ZSET)
-- Utilisé pour les contrôles ponctuels et le benchmark Redis vs Cassandra vs PG.
-- =============================================================================

local vel_key    = KEYS[1]
local now_ms     = tonumber(ARGV[1])
local win_ms     = tonumber(ARGV[2])
local do_purge   = tonumber(ARGV[3]) or 0

if do_purge == 1 then
  redis.call("ZREMRANGEBYSCORE", vel_key, "-inf", now_ms - win_ms - 1)
end

local min_score = now_ms - win_ms
local members = redis.call("ZRANGEBYSCORE", vel_key, min_score, now_ms)
local count = #members
local total = 0.0
for _, m in ipairs(members) do
  local amt = tonumber(string.match(m, ":([^:]+)$"))
  if amt then
    total = total + amt
  end
end

return { tostring(count), string.format("%.2f", total) }
