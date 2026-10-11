# memctl-conf.sh — sourced (not executed) by memctl.sh, backup.sh and migrate/mirror.sh.
#
# Loads the deployment config in two layers:
#   1. the base file: $MEMCTL_CONF, else <repo>/memctl.conf (plain KEY=VALUE, no secrets);
#   2. a target overlay: <repo>/memctl.d/<MEMCTL_TARGET>.conf, when MEMCTL_TARGET is set.
# MEMCTL_TARGET picks the host a command talks to (e.g. the old host and the new one during a
# migration): set it in the base file as the default, or in the environment for one command —
# the environment wins over the base file. Keys in the overlay override the base file.
# mapping_config.apply_conf() (Python tools) implements the same two layers.
#
# usage:  . "$SCRIPT_DIR/memctl-conf.sh"; load_memctl_conf "$SCRIPT_DIR"
load_memctl_conf() {
  local root="$1" base env_target="${MEMCTL_TARGET:-}"
  base="${MEMCTL_CONF:-$root/memctl.conf}"
  # shellcheck disable=SC1090
  [ -f "$base" ] && . "$base"
  MEMCTL_TARGET="${env_target:-${MEMCTL_TARGET:-}}"
  if [ -n "$MEMCTL_TARGET" ]; then
    local overlay="$root/memctl.d/$MEMCTL_TARGET.conf"
    if [ ! -f "$overlay" ]; then
      echo "✗ MEMCTL_TARGET=$MEMCTL_TARGET but $overlay does not exist" >&2
      return 1
    fi
    # shellcheck disable=SC1090
    . "$overlay"
  fi
  export MEMCTL_TARGET
}
