QXX      ?= q++
VARIANT  ?= -Vgcc_ntox86_64
CXXFLAGS ?= -O2 -Wall

all: edge_node broker client

edge_node: edge_main.cpp sensor.cpp actuator.cpp inject.cpp common.cpp
	$(QXX) $(VARIANT) $(CXXFLAGS) -o $@ $^

broker: broker.cpp common.cpp
	$(QXX) $(VARIANT) $(CXXFLAGS) -o $@ $^

client: client.cpp common.cpp
	$(QXX) $(VARIANT) $(CXXFLAGS) -o $@ $^ -lsocket

clean:
	rm -f edge_node broker client *.o