from datetime import datetime
from decimal import Decimal

from redis import Redis

from src.common.config import Settings
from src.common.models import utc_iso


SOURCE_RANK = {"archive": 1, "current": 2}
UNITS = {"temperature_c": "°C", "humidity_pct": "%", "wind_speed_kmh": "km/h"}
STATION_ARGS = 10

# Projection atomique : toutes les entrées sont contrôlées avant la première écriture, puis
# l'ensemble des clés est modifié sans qu'aucune autre commande Redis ne s'intercale.
# KEYS : meta, classement, global, puis (latest, stats) pour chaque station transmise.
# ARGV : mode, version, total, moyenne, nb températures, date, nb stations, identité du cluster PostgreSQL,
# puis 10 valeurs par station.
PROJECTION_LUA = r"""
local mode, version = ARGV[1], tonumber(ARGV[2])
local total, temp_count, n = tonumber(ARGV[3]), tonumber(ARGV[5]), tonumber(ARGV[7])
local average, updated_at, identity = ARGV[4], ARGV[6], ARGV[8]
if (mode ~= 'update' and mode ~= 'rebuild') or not version or not total or not temp_count or not n
    or (average ~= '' and not tonumber(average)) or #KEYS ~= 3 + 2 * n or #ARGV ~= 8 + 10 * n then
    return redis.error_reply('METEOFLOW invalid projection header')
end
local stations = {}
for i = 1, n do
    local b = 8 + (i - 1) * 10
    local s = {id = ARGV[b + 1], name = ARGV[b + 2], observed_at = ARGV[b + 3], epoch = ARGV[b + 4],
               source = ARGV[b + 5], rank = ARGV[b + 6], temperature = ARGV[b + 7],
               humidity = ARGV[b + 8], wind = ARGV[b + 9], count = tonumber(ARGV[b + 10])}
    if s.id == '' or not s.count then return redis.error_reply('METEOFLOW invalid station ' .. i) end
    if s.observed_at ~= '' then
        s.epoch, s.rank = tonumber(s.epoch), tonumber(s.rank)
        if not s.epoch or not s.rank then return redis.error_reply('METEOFLOW invalid order ' .. s.id) end
    end
    for _, value in ipairs({s.temperature, s.humidity, s.wind}) do
        if value ~= '' and not tonumber(value) then return redis.error_reply('METEOFLOW invalid value ' .. s.id) end
    end
    stations[i] = s
end
local stored = tonumber(redis.call('HGET', KEYS[1], 'version') or '')
local stored_identity = redis.call('HGET', KEYS[1], 'pg_identity')
if mode == 'update' and (not stored or not stored_identity) then
    return {0, 'missing', ''}
end
if mode == 'update' and stored_identity ~= identity then
    return {0, 'identity', stored_identity}
end
if mode == 'update' and stored and version < stored then
    return {0, 'stale', tostring(stored)}
end
if mode == 'rebuild' then redis.call('DEL', KEYS[2]) end
local replaced = 0
for i, s in ipairs(stations) do
    local latest, stats = KEYS[2 + 2 * i], KEYS[3 + 2 * i]
    local replace = true
    if mode == 'update' then
        local current = redis.call('HMGET', latest, 'observed_epoch', 'source_rank')
        if s.observed_at == '' or (current[1] and (s.epoch < tonumber(current[1])
                or (s.epoch == tonumber(current[1]) and s.rank < tonumber(current[2])))) then
            replace = false
        end
    end
    if replace then
        redis.call('DEL', latest)
        if s.observed_at ~= '' then
            local fields = {'station_id', s.id, 'name', s.name, 'observed_at', s.observed_at,
                            'observed_epoch', s.epoch, 'source', s.source, 'source_rank', s.rank,
                            'updated_at', updated_at}
            for name, value in pairs({temperature_c = s.temperature, humidity_pct = s.humidity,
                                      wind_speed_kmh = s.wind}) do
                if value ~= '' then table.insert(fields, name); table.insert(fields, value) end
            end
            redis.call('HSET', latest, unpack(fields))
        end
        if s.temperature ~= '' then
            redis.call('ZADD', KEYS[2], s.temperature, s.id)
        else
            redis.call('ZREM', KEYS[2], s.id)
        end
        replaced = replaced + 1
    end
    redis.call('HSET', stats, 'station_id', s.id, 'measurement_count', s.count, 'updated_at', updated_at)
end
redis.call('HSET', KEYS[3], 'measurement_count', total, 'temperature_station_count', temp_count,
           'updated_at', updated_at)
if average ~= '' then
    redis.call('HSET', KEYS[3], 'average_latest_temperature_c', average)
else
    redis.call('HDEL', KEYS[3], 'average_latest_temperature_c')
end
redis.call('HSET', KEYS[1], 'version', ARGV[2], 'pg_identity', identity, 'updated_at', updated_at, 'schema_version', 1,
           'unit_temperature_c', '°C', 'unit_humidity_pct', '%', 'unit_wind_speed_kmh', 'km/h')
if mode == 'rebuild' then redis.call('HSET', KEYS[1], 'rebuilt_at', updated_at) end
return {1, replaced, ARGV[2]}
"""


class StaleProjection(RuntimeError):
    """Une projection plus récente est déjà appliquée dans Redis."""


def connect(settings: Settings) -> Redis:
    return Redis.from_url(
        settings.redis_url, decode_responses=True,
        socket_connect_timeout=settings.redis_timeout_seconds, socket_timeout=settings.redis_timeout_seconds,
    )


def keys(prefix: str, station_id: str | None = None) -> dict:
    if station_id is not None:
        return {"latest": f"{prefix}:latest:{station_id}", "stats": f"{prefix}:stats:{station_id}"}
    return {"meta": f"{prefix}:meta", "ranking": f"{prefix}:ranking:temp", "global": f"{prefix}:stats:global"}


def _text(value) -> str:
    if value is None:
        return ""
    if isinstance(value, Decimal):
        return format(value.normalize(), "f")
    return str(value)


def apply_projection(client: Redis, prefix: str, projection: dict, *, mode: str, now: datetime) -> int:
    """Applique une projection lue dans PostgreSQL ; retourne le nombre de dernières mesures remplacées."""
    common = keys(prefix)
    script_keys = [common["meta"], common["ranking"], common["global"]]
    args = [mode, projection["version"], projection["total_count"],
            _text(projection["average_latest_temperature_c"]), projection["temperature_station_count"],
            utc_iso(now), len(projection["stations"]), projection.get("identity", "")]
    for station in projection["stations"]:
        observed = station["observed_at"]
        script_keys += keys(prefix, station["station_id"]).values()
        args += [
            station["station_id"], station["name"], utc_iso(observed) if observed else "",
            int(observed.timestamp()) if observed else "", station["source"] or "",
            SOURCE_RANK.get(station["source"], "") if observed else "",
            _text(station["temperature_c"]), _text(station["humidity_pct"]), _text(station["wind_speed_kmh"]),
            station["measurement_count"],
        ]
    result = client.register_script(PROJECTION_LUA)(keys=script_keys, args=args)
    if result[0] == 0:
        if result[1] == "missing":
            raise StaleProjection("métadonnées Redis absentes")
        if result[1] == "identity":
            raise StaleProjection(f"cluster PostgreSQL {projection.get('identity', '')} différent de {result[2]}")
        raise StaleProjection(f"version {projection['version']} < version Redis {result[2]}")
    return int(result[1])


def read_indicators(client: Redis, prefix: str, station_ids) -> dict:
    # MULTI/EXEC : toutes les clés sont lues dans le même état, jamais entre deux projections.
    common, station_ids = keys(prefix), list(station_ids)
    pipeline = client.pipeline(transaction=True)
    pipeline.hgetall(common["meta"])
    pipeline.hgetall(common["global"])
    pipeline.zrevrange(common["ranking"], 0, -1, withscores=True)
    for s in station_ids:
        pipeline.hgetall(keys(prefix, s)["latest"])
        pipeline.hgetall(keys(prefix, s)["stats"])
    meta, global_stats, ranking, *rest = pipeline.execute()
    return {
        "meta": meta, "global": global_stats, "ranking": ranking,
        "latest": {s: rest[2 * i] for i, s in enumerate(station_ids)},
        "stats": {s: rest[2 * i + 1] for i, s in enumerate(station_ids)},
    }
