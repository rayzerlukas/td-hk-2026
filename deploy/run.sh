#!/bin/sh
# Keeps the engine running inside the container. When the engine process is
# killed (kill -9) it is started again at once, without the machine going down.
# SIGTERM from the platform stops the engine gracefully and ends the loop.

child=0

stop() {
	kill -TERM "$child" 2>/dev/null
	wait "$child"
	exit 0
}
trap stop TERM INT

while :; do
	engine serve &
	child=$!
	wait "$child"
	echo "engine exited with status $?, starting it again" >&2
	sleep 0.5
done
