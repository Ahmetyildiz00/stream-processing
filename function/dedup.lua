-- dedup.lua — atomic "commit" of a processed messageID.
--
-- Called AFTER the enriched record has been successfully produced to
-- events.output. Performs two writes as one atomic operation so the dedup
-- marker and the processed counter can never drift apart (no TOCTOU on stats):
--
--   1. SET dedup:{messageID} = 1 with TTL (NX — only if not already present).
--   2. INCR the global processed counter.
--
-- KEYS[1] = dedup key (e.g. "dedup:<messageID>")
-- KEYS[2] = processed counter key (e.g. "stats:processed")
-- ARGV[1] = TTL in seconds
--
-- Returns 1 if this call created the marker (first time we committed this ID),
--         0 if the marker already existed (a concurrent committer won the race).
--
-- Note: the read-only EXISTS check happens in the handler BEFORE processing.
-- This script is the write-side commit and is itself idempotent: a second
-- caller for the same ID gets 0 back and does NOT double-increment the counter.

local created = redis.call('SET', KEYS[1], '1', 'NX', 'EX', tonumber(ARGV[1]))
if created then
  redis.call('INCR', KEYS[2])
  return 1
else
  return 0
end
