#!/bin/zsh
set -euo pipefail

SCRIPT_DIR="${0:A:h}"
SERVER_SCRIPT="$SCRIPT_DIR/server.py"

if ! command -v brew >/dev/null 2>&1; then
  osascript -e 'display dialog "Homebrew is required. Install it from https://brew.sh, then run this app again." buttons {"OK"} default button "OK" with icon caution'
  exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
  brew install python
fi

# Replace a previous Demo Cluster Site server, whichever port it ended up on.
previous_servers() { pgrep -f "[Pp]ython[^ ]* $SERVER_SCRIPT" || true }
SERVER_PIDS=(${(f)"$(previous_servers)"})
if (( ${#SERVER_PIDS} )); then
  kill $SERVER_PIDS 2>/dev/null || true
  for _ in {1..50}; do
    [[ -z "$(previous_servers)" ]] && break
    sleep 0.1
  done
  if [[ -n "$(previous_servers)" ]]; then
    osascript -e 'display dialog "The previous Demo Cluster Site server did not stop. Close it, then run this launcher again." buttons {"OK"} default button "OK" with icon caution'
    exit 1
  fi
fi

# The server uses port 8765, or the next free port when another application has it,
# and opens the browser on whichever port it bound.
python3 "$SERVER_SCRIPT" --open &
SERVER_PID=$!
cleanup() { kill "$SERVER_PID" 2>/dev/null || true }
trap cleanup EXIT INT TERM

SERVER_STATUS=0
wait "$SERVER_PID" || SERVER_STATUS=$?
# A status of 128 or more means the server was stopped by a signal such as Ctrl-C, which is not a failure.
if (( SERVER_STATUS != 0 && SERVER_STATUS < 128 )); then
  osascript -e 'display dialog "Demo Cluster Site stopped unexpectedly. Review the terminal output, then run this launcher again." buttons {"OK"} default button "OK" with icon caution'
fi
exit $SERVER_STATUS
