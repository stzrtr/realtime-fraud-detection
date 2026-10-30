#!/bin/bash

C_SESH=consumer
P_SESH=producer
SC_SESH=scorer

tmux new -d -s $C_SESH "python3 consumer_ui.py" # Consumer web page
tmux new -d -s $P_SESH "python3 producer_ui.py" # Producer web page
tmux new -d -s $SC_SESH "python3 scorer_consumer.py" # Scorer mechanism
tmux ls # Check running tmux sessions
echo ""
echo "Reminder! To attach session run:"
echo "tmux a -t session_name"
echo ""
# PAUSE until Ctrl+C
cleanup() {
	echo ""
	echo "Stopping..."
	tmux kill-session -t $C_SESH # Consumer web page
	tmux kill-session -t $P_SESH # Producer web page
	tmux kill-session -t $SC_SESH # Scorer mechanism
	exit 0	
}
trap cleanup INT

echo "Running... Invoke [Ctrl+C] to stop."
while true; do
	sleep 1
done
