CXX ?= g++
FLAGS = -std=c++17 -O2 -Wall -Wextra -pthread
all: server client archive run_tests
server: server.cpp common.h
	$(CXX) $(FLAGS) -o $@ $<
client: client.cpp common.h
	$(CXX) $(FLAGS) -o $@ $<
archive: archive.cpp common.h
	$(CXX) $(FLAGS) -o $@ $<
run_tests: run_tests.cpp
	$(CXX) $(FLAGS) -o $@ $<
test: all
	./run_tests
clean:
	rm -rf server client archive run_tests artifacts
