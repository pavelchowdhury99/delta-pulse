#!/usr/bin/env bash
# Builds the 2-pane tmux layout used by demo.tape, then attaches to it.
#   top    : kubectl logs -f   (live Delta-Pulse logs, reconnects after the redeploy)
#   bottom : a shell, where every make target (seed, kill, redeploy, ...) is typed
# A narrator (demo-narrator.sh) keeps the status bar in step with the live cluster state.
# Run from the project root. Requires tmux.
set -eu
S=demo
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmux kill-session -t "$S" 2>/dev/null || true

# kubectl logs -f ends when the pod dies, so loop it; trim timestamps/logger names to keep lines short.
# (Not `make logs`: its `sed G` block-buffers when piped.)
LOGS='while true; do kubectl --kubeconfig ./.kubeconfig logs -f deployment/delta-pulse -n data-platform --tail=3 2>/dev/null | sed -u -E "s/^[0-9-]+ ([0-9:]+),[0-9]+ \[([A-Z]+)\] (delta_pulse\.)?/\1 \2 /; s/ \| metrics=.*$//"; sleep 1; done'

tmux new-session -d -s "$S" -c "$PWD" -x 190 -y 50 "bash -c '$LOGS'"
tmux select-pane -t "$S" -T "kubectl logs -f deployment/delta-pulse"
tmux split-window -t "$S" -v -p 35 -c "$PWD" "env PS1='\$ ' bash --noprofile --norc"
tmux select-pane -t "$S" -T "shell"

tmux set -t "$S" status on
tmux set -t "$S" status-interval 1
tmux set -t "$S" status-left-length 400
tmux set -t "$S" status-right ""
tmux set -t "$S" window-status-format ""
tmux set -t "$S" window-status-current-format ""
tmux set -t "$S" status-style "bg=#44475a,fg=#f8f8f2"
tmux set -t "$S" pane-border-status top
tmux set -t "$S" pane-border-format " #{pane_title} "
tmux set -t "$S" pane-border-style "fg=#6272a4"
tmux set -t "$S" pane-active-border-style "fg=#bd93f9"
tmux set -t "$S" status-left "#[bold] starting..."

tmux run-shell -b "bash '$HERE/demo-narrator.sh'"
tmux attach -t "$S"
