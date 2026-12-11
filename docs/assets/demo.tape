# Demo: Delta-Pulse crash recovery. Seed, auto-discover a new table, kill the control plane,
# write while it is down, redeploy, and watch it catch up from its saved state.
#
# Layout (tmux, built by demo-session.sh):  top = kubectl logs -f (live Delta-Pulse logs), bottom = shell where each make target is typed.
# A status bar narrates the four stages from live data: running, control plane down, recovered, back to normal.
#
# Prerequisites: `make up` done; Delta-Pulse Running; run `make seed` once beforehand so state exists.
# Needs:         vhs (brew install vhs), tmux
# Render:        vhs docs/assets/demo.tape   (run from the project root; writes docs/assets/demo.gif)
#
# The real run is ~3.5 minutes; PlaybackSpeed 3 compresses it to ~70 seconds. Seeds are shortened
# with SEED_BATCHES / ORDERS_BATCHES so each step finishes well inside its wait.
# Waits after the seed steps are long on purpose: `kubectl run -i` forwards keystrokes to the
# seeder pod, so the next command must not be typed until the previous one has finished.

Output docs/assets/demo.gif

Set Shell "bash"
Set FontSize 14
Set Width 1600
Set Height 900
Set Padding 10
Set Theme "Dracula"
Set TypingSpeed 60ms
Set PlaybackSpeed 3

# --- silent setup: build the tmux layout (not shown) ---
Hide
Type "bash docs/assets/demo-session.sh"
Enter
Sleep 6s
Show

# --- 1. running: stream micro-batches, Delta-Pulse tails the log and compacts ---
Sleep 8s
Type "make -s seed SEED_BATCHES=12"
Enter
Sleep 50s

# --- 1b. auto-discovery of a brand-new table ---
Ctrl+L
Type "make -s seed-new-table ORDERS_BATCHES=8"
Enter
Sleep 40s

# --- 2. kill the control plane (deployment deleted, so nothing restarts it) ---
Ctrl+L
Type "make -s force-kill-delta-pulse"
Enter
Sleep 12s

# --- 2b. write while it is down ---
Ctrl+L
Type "make -s seed-new-table ORDERS_BATCHES=8"
Enter
Sleep 40s

# --- 3. redeploy: restore saved state and replay only the missed commits ---
Ctrl+L
Type "make -s redeploy-delta-pulse"
Enter
Sleep 15s

# --- 4. back to normal: more data, compaction resumes ---
Ctrl+L
Type "make -s seed SEED_BATCHES=12"
Enter
Sleep 50s
Sleep 8s
