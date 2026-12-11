#!/bin/bash
set -e

# Launch code-server
echo ">>> Ensuring project directory permissions..."
sudo chown coder:coder /home/coder/project || true

# Folder to open in code-server; override with WORKSPACE_DIR (e.g. /mnt/wdrv)
WORKSPACE_DIR="${WORKSPACE_DIR:-/mnt/wdrv}"

# Keep Claude OAuth credentials (.credentials.json) container-local so logins are not
# persisted to the shared project folder.
export CLAUDE_SECURESTORAGE_CONFIG_DIR="/home/coder/.claude"

# Persist Claude sessions/config in the selected wdrv folder when mounted read-write.
if [ -n "${WDRV_FOLDER:-}" ] && [ "${WDRV_ACCESS:-}" = "read-write" ] && [ -w "/mnt/wdrv/$WDRV_FOLDER" ]; then
  export CLAUDE_CONFIG_DIR="/mnt/wdrv/$WDRV_FOLDER/.claude"
  mkdir -p "$CLAUDE_CONFIG_DIR"
  echo ">>> Persisting Claude Code state in $CLAUDE_CONFIG_DIR (credentials stay in $CLAUDE_SECURESTORAGE_CONFIG_DIR)"
fi

echo ">>> Starting code-server (auth disabled) in $WORKSPACE_DIR..."
exec code-server --auth none --bind-addr 0.0.0.0:8080 "$WORKSPACE_DIR"
