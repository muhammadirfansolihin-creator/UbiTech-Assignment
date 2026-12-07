#   x86_64 VM  : make                       (default)
#   aarch64 VM : make VARIANT=-Vgcc_ntoaarch64le
QCC     ?= qcc
VARIANT ?= -Vgcc_ntox86_64
CFLAGS  ?= -O2 -Wall

all: edge_node broker client

edge_node: edge_main.cpp sensor.cpp actuator.cpp inject.cpp common.cpp
	$(QCC) $(VARIANT) $(CFLAGS) -o $@ $^

broker: broker.cpp common.cpp
	$(QCC) $(VARIANT) $(CFLAGS) -o $@ $^

client: client.cpp common.cpp
	$(QCC) $(VARIANT) $(CFLAGS) -o $@ $^ -lsocket

clean:
	rm -f edge_node broker client *.o