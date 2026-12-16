CXX ?= g++
FLAGS = -std=c++17 -O2 -Wall -Wextra -pthread
all: server client archive
server: server.cpp common.h
	$(CXX) $(FLAGS) -o $@ $<
client: client.cpp common.h
	$(CXX) $(FLAGS) -o $@ $<
archive: archive.cpp common.h
	$(CXX) $(FLAGS) -o $@ $<
test: all
	python3 run_tests.py
clean:
	rm -rf server client archive artifacts
