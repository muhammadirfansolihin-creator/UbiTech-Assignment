./broker &
BROKER=$!
sleep 1
./client --inject --stress 2 &
CLIENT=$!
sleep 2

#   tracelogger -f baseline.kev ...   (start before ./edge_node, stop after)
# Open the .kev in Momentics IDE -> System Profiler to show thread states / inversion.

echo "######## BASELINE (race condition + priority inversion) ########"
./edge_node --mode baseline --secs 30

echo "######## QNX RESOLUTION (mutex + PTHREAD_PRIO_INHERIT) ########"
./edge_node --mode resolved --secs 30

kill $CLIENT $BROKER