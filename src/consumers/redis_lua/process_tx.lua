-- =============================================================================
-- Script Lua atomique : Ingestion + Déduplication + Vélocité (ZSET) + HLL
-- + État compte (HASH) + Voyage impossible (Haversine) + Blacklists (SET)
--
-- Tout s'exécute de manière STRICTEMENT ATOMIQUE sur le thread unique Redis
-- → aucune race condition possible entre la purge, l'ajout et le comptage.
-- Les nombres flottants sont retournés via tostring() pour éviter la troncature
-- entière du protocole RESP2.
-- =============================================================================

local dedup_key      = KEYS[1]
local vel_key        = KEYS[2]
local hll_dev_key    = KEYS[3]
local hll_ip_key     = KEYS[4]
local state_key      = KEYS[5]
local bl_acc_key     = KEYS[6]
local bl_dev_key     = KEYS[7]
local bl_ip_key      = KEYS[8]
local feat_key       = KEYS[9]

local tx_id          = ARGV[1]
local amount_str     = ARGV[2]
local amount         = tonumber(amount_str)
local tx_ts          = tonumber(ARGV[3])
local device_id      = ARGV[4]
local account_id     = ARGV[5]
local ip_address     = ARGV[6]
local lat            = tonumber(ARGV[7])
local lon            = tonumber(ARGV[8])
local country        = ARGV[9]
local dedup_ttl      = tonumber(ARGV[10])
local vel_ttl        = tonumber(ARGV[11])
local hll_ttl        = tonumber(ARGV[12])
local state_ttl      = tonumber(ARGV[13])
local count_win_ms   = tonumber(ARGV[14])
local sum_win_ms     = tonumber(ARGV[15])
local feat_ttl       = tonumber(ARGV[16]) or 300

-- 1. Idempotence stricte (SET NX EX)
local is_new = redis.call("SET", dedup_key, tostring(tx_ts), "NX", "EX", dedup_ttl)
if not is_new then
  return {
    "DUP", "1",
    "vel_count", "0",
    "vel_sum", "0",
    "hll_devices", "0",
    "hll_accounts_ip", "0",
    "dist_km", "0",
    "speed_kmh", "0",
    "prev_country", "",
    "prev_ts", "0",
    "mean_amount", "0",
    "tx_count", "0",
    "bl_account", "0",
    "bl_device", "0",
    "bl_ip", "0"
  }
end

-- 2. Lecture de l'état précédent (HASH) & calcul Haversine (voyage impossible)
local prev = redis.call("HMGET", state_key, "last_lat", "last_lon", "last_ts", "last_country", "max_ts", "mean_amount", "tx_count")
local prev_lat = tonumber(prev[1])
local prev_lon = tonumber(prev[2])
local prev_ts  = tonumber(prev[3])
local prev_country = prev[4] or ""
local prev_max_ts = tonumber(prev[5]) or 0
local prev_mean = tonumber(prev[6]) or 0.0
local prev_count = tonumber(prev[7]) or 0

local dist_km = 0.0
local speed_kmh = 0.0

if prev_lat and prev_lon and prev_ts then
  local r = 6371.0088
  local phi1 = math.rad(prev_lat)
  local phi2 = math.rad(lat)
  local dphi = math.rad(lat - prev_lat)
  local dlam = math.rad(lon - prev_lon)
  local a = math.sin(dphi / 2.0) ^ 2 + math.cos(phi1) * math.cos(phi2) * (math.sin(dlam / 2.0) ^ 2)
  if a > 1.0 then a = 1.0 end
  dist_km = 2.0 * r * math.asin(math.sqrt(a))
  local dt_hours = math.abs(tx_ts - prev_ts) / 3600000.0
  if dt_hours > 0.0 then
    speed_kmh = dist_km / dt_hours
  elseif dist_km > 1.0 then
    speed_kmh = 99999.0
  end
end

-- 3. Fenêtre glissante vélocité (Sorted Set : score = event epoch ms, membre = tx_id:amount)
local max_win_ms = math.max(count_win_ms, sum_win_ms)
local effective_now = math.max(tx_ts, prev_max_ts)
redis.call("ZREMRANGEBYSCORE", vel_key, "-inf", effective_now - max_win_ms - 60000)

redis.call("ZADD", vel_key, tx_ts, tx_id .. ":" .. amount_str)
redis.call("EXPIRE", vel_key, vel_ttl)

local vel_count = redis.call("ZCOUNT", vel_key, tx_ts - count_win_ms, tx_ts)
local members = redis.call("ZRANGEBYSCORE", vel_key, tx_ts - sum_win_ms, tx_ts)
local vel_sum = 0.0
for _, m in ipairs(members) do
  local amt = tonumber(string.match(m, ":([^:]+)$"))
  if amt then
    vel_sum = vel_sum + amt
  end
end

-- 4. Cardinalités approximatives en mémoire constante O(1) via HyperLogLog
redis.call("PFADD", hll_dev_key, device_id)
redis.call("EXPIRE", hll_dev_key, hll_ttl)
local hll_devices = redis.call("PFCOUNT", hll_dev_key)

redis.call("PFADD", hll_ip_key, account_id)
redis.call("EXPIRE", hll_ip_key, hll_ttl)
local hll_accounts_ip = redis.call("PFCOUNT", hll_ip_key)

-- 5. Mise à jour du HASH d'état du compte (moyenne mobile + dernière localisation si temps >= prev_ts)
local new_count = prev_count + 1
local new_mean = (prev_mean * prev_count + amount) / new_count
if not prev_ts or tx_ts >= prev_ts then
  redis.call("HSET", state_key,
    "last_lat", tostring(lat),
    "last_lon", tostring(lon),
    "last_ts", tostring(tx_ts),
    "last_country", country,
    "max_ts", tostring(effective_now),
    "mean_amount", tostring(new_mean),
    "tx_count", tostring(new_count)
  )
else
  redis.call("HSET", state_key,
    "max_ts", tostring(effective_now),
    "mean_amount", tostring(new_mean),
    "tx_count", tostring(new_count)
  )
end
redis.call("EXPIRE", state_key, state_ttl)

-- 6. Contrôle O(1) sur les blacklists permanentes (sans TTL → protégées par volatile-lru)
local bl_account = redis.call("SISMEMBER", bl_acc_key, account_id)
local bl_device  = redis.call("SISMEMBER", bl_dev_key, device_id)
local bl_ip      = redis.call("SISMEMBER", bl_ip_key, ip_address)

-- 7. Instantané des features point-in-time (TTL court) pour le moteur de scoring découplé
if feat_key and feat_key ~= "" then
  redis.call("HSET", feat_key,
    "vel_count", tostring(vel_count),
    "vel_sum", string.format("%.2f", vel_sum),
    "hll_devices", tostring(hll_devices),
    "hll_accounts_ip", tostring(hll_accounts_ip),
    "dist_km", string.format("%.2f", dist_km),
    "speed_kmh", string.format("%.2f", speed_kmh),
    "prev_country", prev_country,
    "prev_ts", tostring(prev_ts or 0),
    "mean_amount", string.format("%.2f", prev_mean),
    "tx_count", tostring(prev_count),
    "bl_account", tostring(bl_account),
    "bl_device", tostring(bl_device),
    "bl_ip", tostring(bl_ip)
  )
  redis.call("EXPIRE", feat_key, feat_ttl)
end

return {
  "DUP", "0",
  "vel_count", tostring(vel_count),
  "vel_sum", string.format("%.2f", vel_sum),
  "hll_devices", tostring(hll_devices),
  "hll_accounts_ip", tostring(hll_accounts_ip),
  "dist_km", string.format("%.2f", dist_km),
  "speed_kmh", string.format("%.2f", speed_kmh),
  "prev_country", prev_country,
  "prev_ts", tostring(prev_ts or 0),
  "mean_amount", string.format("%.2f", prev_mean),
  "tx_count", tostring(prev_count),
  "bl_account", tostring(bl_account),
  "bl_device", tostring(bl_device),
  "bl_ip", tostring(bl_ip)
}
