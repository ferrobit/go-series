GO ?= go
STRESS_DURATION := 24h
STRESS_DIR := /dev/shm
PROFILE_BENCH := Packed_Huge
PROFILE_DIR := profile

.PHONY: all test race stress bench profile clean

all: test

test:
	$(GO) vet ./...
	$(GO) test -count=1 -cover ./...

race:
	$(GO) test -count=1 -race ./...

stress:
	$(GO) test -race -v -timeout 0 -run TestStress ./latest \
		-args -stress.duration=$(STRESS_DURATION) -stress.dir=$(STRESS_DIR)

bench:
	$(GO) test -count=1 -run '^$$' -bench . -benchmem ./latest

profile:
	install -d $(PROFILE_DIR)
	$(GO) test -run '^$$' -bench '$(PROFILE_BENCH)' -benchtime 3s -benchmem ./latest \
		-o $(PROFILE_DIR)/series.test -cpuprofile $(PROFILE_DIR)/cpu.prof \
		-memprofile $(PROFILE_DIR)/memory.prof
	$(GO) tool pprof -top -nodecount 25 $(PROFILE_DIR)/series.test $(PROFILE_DIR)/cpu.prof

clean:
	rm -rf $(PROFILE_DIR)
