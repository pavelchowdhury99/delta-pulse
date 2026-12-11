#!/usr/bin/env bash
# Keeps the tmux status bar describing what the live cluster shows right now.
# Stages are driven by the actual deployment and log state, so the text can never disagree with the panes:
#   1 running -> 2 control plane DOWN (deployment deleted) -> 3 recovered from saved state -> 4 back to normal
S=demo
KC=./.kubeconfig
NS=data-platform
stage=1
set_bar() { tmux set -t "$S" status-left "$1" 2>/dev/null; }

while tmux has-session -t "$S" 2>/dev/null; do
  if ready=$(kubectl --kubeconfig "$KC" --request-timeout=8s get deploy delta-pulse -n "$NS" \
      -o jsonpath='{.status.readyReplicas}' 2>/dev/null); then
    exists=1
  else
    exists=0
  fi
  ready=${ready:-0}

  logs=""
  if [[ $exists == 1 && $ready != 0 ]]; then
    logs=$(kubectl --kubeconfig "$KC" --request-timeout=8s logs deploy/delta-pulse -n "$NS" --tail=500 2>/dev/null)
  fi
  tables=$(grep -c "Registered Delta table" <<<"$logs" || true)
  compactions=$(grep -c "Compaction succeeded" <<<"$logs" || true)
  # Last catch-up that actually replayed commits, e.g. "[events] ... v31 -> v36"
  caught=$(grep "Caught up" <<<"$logs" | grep -v "Caught up 0 " | tail -1 \
    | sed -E 's/.*\[([a-z_]+)\] Caught up ([0-9]+) new commit\(s\).*: (v[0-9]+ -> v[0-9]+).*/\1 replayed \2 commit(s) \3/')

  case $stage in
    1) [[ $exists == 0 ]] && stage=2 ;;
    2) [[ $exists == 1 && $ready != 0 ]] && stage=3 ;;
    3) (( compactions > 0 )) && stage=4 ;;
  esac

  case $stage in
    1) set_bar "#[bg=#50fa7b,fg=black,bold] 1 RUNNING #[default,bold] tailing ${tables} table(s), ${compactions} compaction(s) so far. Writers keep committing micro-batches" ;;
    2) set_bar "#[bg=#ff5555,fg=black,bold] 2 CONTROL PLANE DOWN #[default,bold] deployment deleted. Writers keep committing, nothing is compacting or tracking" ;;
    3) set_bar "#[bg=#f1fa8c,fg=black,bold] 3 RECOVERED #[default,bold] restored saved state, no rescan. ${caught:-catching up on commits written while down}" ;;
    4) set_bar "#[bg=#8be9fd,fg=black,bold] 4 BACK TO NORMAL #[default,bold] ${caught:-recovered}. Compacting again (${compactions} compaction(s)), ${tables} table(s)" ;;
  esac
  sleep 2
done
