#!/usr/bin/env bash
# backup-local.sh — SERVER-SIDE backup of the AI memory, for a local scheduler.
# Same logic as backup.sh but without SSH: it runs ON the host that runs the
# containers, so it does not depend on a workstation being awake or an SSH agent
# being unlocked (e.g. at 03:00 with a locked keychain).
#
# Synology DSM setup (one-time, GUI): Control Panel → Task Scheduler → Create →
# Scheduled task → User-defined script; daily;
# script:  bash /volume1/docker/ai-memory/backup-local.sh
# Any cron works the same way. Output lands in $DIR/backup-local.log
set -euo pipefail

DIR=${AIMEM_DIR:-/volume1/docker/ai-memory}
KEEP=${AIMEM_KEEP:-14}
D=${DOCKER:-/usr/local/bin/docker}
FALKOR=${FALKOR_SVC:-ai-memory-falkordb-1}
LOG="$DIR/backup-local.log"

exec >>"$LOG" 2>&1
echo "== backup $(date '+%Y-%m-%d %H:%M:%S') =="

# Do NOT source .env: values like bcrypt hashes contain `$2a$...`, which shell
# expansion mangles (and `set -u` turns into a hard error). Grep the one key we need.
# A rendered .env (render_env.py) may single-quote values; strip one pair of quotes.
FALKORDB_PASSWORD=$(grep -E '^FALKORDB_PASSWORD=' "$DIR/.env" | tail -1 | cut -d= -f2- | sed -e "s/^'\(.*\)'\$/\1/" -e 's/^"\(.*\)"$/\1/')

# Skip while a bulk_ingest run holds the writer lock: forcing a BGSAVE then collides with
# peak copy-on-write on a growing graph. AOF everysec + savepoints still protect the data;
# the next scheduled run makes a fresh snapshot once the bulk run releases the lock.
LOCK=$("$D" exec "$FALKOR" redis-cli -a "$FALKORDB_PASSWORD" --no-auth-warning GET aimem:writer-lock 2>/dev/null || true)
case "$LOCK" in
  bulk:*) echo "skip — bulk ingest holds writer-lock ($LOCK); AOF + savepoints cover durability"; exit 0 ;;
esac

# 1) force a snapshot and wait until it completes (LASTSAVE changes) — a fixed
#    sleep would silently copy the PREVIOUS dump when a save is slow.
LAST=$("$D" exec "$FALKOR" redis-cli -a "$FALKORDB_PASSWORD" --no-auth-warning LASTSAVE)
"$D" exec "$FALKOR" redis-cli -a "$FALKORDB_PASSWORD" --no-auth-warning BGSAVE >/dev/null
NOW="$LAST"
for _ in $(seq 1 60); do
  sleep 2
  NOW=$("$D" exec "$FALKOR" redis-cli -a "$FALKORDB_PASSWORD" --no-auth-warning LASTSAVE)
  [ "$NOW" != "$LAST" ] && break
done
if [ "$NOW" = "$LAST" ]; then
  echo "ERROR: BGSAVE did not finish within 120s — no copy made"
  exit 1
fi

# 2) timestamped copy + retention (keep the last $KEEP)
mkdir -p "$DIR/backups"
# Copy via the container, not the bind mount: FalkorDB 6.x runs redis as uid 999 and
# writes dump.rdb mode 0600, so a non-root host user cannot read data/falkordb/ directly.
"$D" cp "$FALKOR:/var/lib/falkordb/data/dump.rdb" "$DIR/backups/dump-$(date +%Y%m%d-%H%M%S).rdb"
ls -1t "$DIR"/backups/dump-*.rdb | tail -n +$((KEEP+1)) | xargs -r rm -f

echo "ok — newest: $(ls -1t "$DIR"/backups/dump-*.rdb | head -1)"
