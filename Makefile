# Makefile for POSIX IPC Parallel CSV Pipeline (C++11)
# Builds four executables: dispatcher, ingester, processor, reporter

CXX      = g++
CXXFLAGS = -Wall -Wextra -Wpedantic -O2 -pthread -Iinclude -Isrc -std=c++11
LDFLAGS  = -pthread -lrt

SRC_DIR  = src
INC_DEPS = include/common.hpp
TARGETS  = dispatcher ingester processor reporter

.PHONY: all clean asan tsan test

all: $(TARGETS)

asan: CXXFLAGS += -g -O1 -fsanitize=address,undefined -fno-omit-frame-pointer
asan: LDFLAGS  += -fsanitize=address,undefined
asan: clean $(TARGETS)

tsan: CXXFLAGS += -g -O1 -fsanitize=thread -fno-omit-frame-pointer
tsan: LDFLAGS  += -fsanitize=thread
tsan: clean $(TARGETS)

dispatcher: $(SRC_DIR)/dispatcher.cpp $(INC_DEPS)
	$(CXX) $(CXXFLAGS) -o $@ $< $(LDFLAGS)

ingester: $(SRC_DIR)/ingester.cpp $(INC_DEPS)
	$(CXX) $(CXXFLAGS) -o $@ $< $(LDFLAGS)

processor: $(SRC_DIR)/processor.cpp $(INC_DEPS)
	$(CXX) $(CXXFLAGS) -o $@ $< $(LDFLAGS)

reporter: $(SRC_DIR)/reporter.cpp $(INC_DEPS)
	$(CXX) $(CXXFLAGS) -o $@ $< $(LDFLAGS)

test: all
	bash tests/run_tests.sh

clean:
	rm -f $(TARGETS)
	rm -f /tmp/os_proj_fifo*
	rm -f /dev/shm/os_proj_shm* /dev/shm/sem.os_proj_ready_sem* 2>/dev/null || true
