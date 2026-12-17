# OS Final Project: Parallel IoT Sensor Log Pipeline

## Overview

This project is a small parallel pipeline for processing IoT sensor logs. It demonstrates how multiple processes and threads can work together using pipes, shared memory, semaphores, and other Operating Systems concepts.

The pipeline reads CSV files from `data/`, computes a moving average per sensor, detects anomalies, and writes results into `output/`.

## What’s Included

- `dispatcher` — launches and coordinates the pipeline stages
- `ingester` — reads sensor CSV files and sends raw records onward
- `processor` — computes moving averages and anomaly counts
- `reporter` — writes the final results to text and CSV output files

## Architecture

```mermaid
flowchart LR
    D["dispatcher\n(fork/exec, sigprocmask+sigsuspend,\nPID-scoped IPC lifecycle)"] --> I["ingester\n(CSV chunking -> FIFO,\nSIGPIPE ignored)"]
    I -- "POSIX Named Pipe (FIFO)\nChunkHeader + payload" --> P["processor\n(reader thread + bounded queue\n+ N pthread workers)"]
    P -- "POSIX shm_open/mmap\n+ named sem_open" --> R["reporter\n(std::sort, dup/dup2 -> report.txt\n+ report.csv + SIGUSR1)"]
    R -. "SIGUSR1 ready" .-> D
```

## Quick Start

```bash
chmod +x run.sh
bash run.sh
```

Or run on Windows/macOS via Docker:

```bash
docker build -t posix-ipc-csv-pipeline .
docker run --rm posix-ipc-csv-pipeline
```

Run automated integration tests or ASan/UBSan builds (Linux):

```bash
make test
make asan && make test
```

This builds the code and runs the pipeline with default settings:
- input folder: `./data`
- output folder: `./output`
- thread count: `4`
- queue size: `16`

## Manual Build and Run

If you want to build and run the dispatcher directly:

```bash
make
./dispatcher -i ./data -o ./output -n 4 -q 16 \
  -f /tmp/os_proj_fifo -m /os_proj_shm -S /os_proj_ready_sem
```

## Data Format

Input CSV files are expected in the following format:

```csv
sensor_id,reading_1,reading_2,reading_3,reading_4,reading_5
SN-001,92.4,48.1,50.2,7.4,49.0
```

The first column is the sensor identifier. Remaining columns are numeric readings.

### What the processor computes

- moving average for each sensor
- anomaly count when a value is:
  - greater than `90`, or
  - less than `10`

## Project Layout

```text
OS/
├── Makefile
├── README.md
├── run.sh
├── src/
│   ├── dispatcher.cpp
│   ├── ingester.cpp
│   ├── processor.cpp
│   └── reporter.cpp
├── data/
│   ├── sensors_1.csv
│   └── sensors_2.csv
└── output/
    ├── report.csv
    ├── report.txt
    └── logs/
```

## Key OS Concepts Used

This project uses a variety of concepts from the Operating Systems course:

- process creation and management: `fork()`, `execvp()`, `waitpid()`
- inter-process communication: `mkfifo()` and named pipes
- shared memory: `shm_open()`, `mmap()`, `shm_unlink()`
- semaphores: `sem_open()`, `sem_wait()`, `sem_post()`
- signals: `sigaction()`, `SIGTERM`, `SIGUSR1`, `SIGCHLD`
- threading: `pthread_create()`, `pthread_join()`, `pthread_mutex_t`
- thread attributes and bounded queue handling

## Output Files

After the pipeline finishes, the following files are generated:

- `output/report.txt` — readable summary report
- `output/report.csv` — CSV summary for easy import
- `output/logs/ingester.log`
- `output/logs/processor.log`
- `output/logs/reporter.log`

## Cleanup Check

When the pipeline exits cleanly, temporary IPC resources should be removed. You can verify that with:

```bash
ls /tmp/os_proj_fifo
ls /dev/shm/os_proj_shm
ls /dev/shm/sem.os_proj_ready_sem
```

Each command should report that the file or entry does not exist.


---

## Planned Improvements

### P0 — Concurrency Safety & Code Hygiene
- [x] Fix `sigsuspend()` lost-signal deadlock in `src/dispatcher.cpp` by blocking `SIGCHLD`/`SIGINT`/`SIGTERM`/`SIGUSR1` with `sigprocmask(SIG_BLOCK, ...)` before spawning children and entering the wait loop
- [x] Check `g_stop` on `EINTR` inside `sem_wait_interruptible()` in `src/processor.cpp` so shutdown never deadlocks, and ignore `SIGPIPE` (`SIG_IGN`) in `src/ingester.cpp`
- [x] Extract duplicated `SensorEntry`, `SharedData`, `ChunkHeader`, exit codes, and helper functions into a shared `include/common.hpp` header
- [x] Validate `hdr.byte_count <= MAX_CHUNK_BYTES` before allocation in `src/processor.cpp` and clamp `shm->num_categories` to `[0, MAX_CATEGORIES]` in `src/reporter.cpp`

### P1 — Isolation, Performance & Automated Testing
- [x] Scope default FIFO/shared-memory/semaphore names by dispatcher PID so concurrent runs never collide
- [x] Replace `fork`/`execvp("mkdir", ...)` with POSIX `mkdir()`, replace byte-by-byte string concatenation in `ingester.cpp` with `append()`, replace O(n²) bubble sort in `reporter.cpp` with `std::sort`, and protect concurrent worker logs with a mutex
- [x] Add a `make test` integration suite (`tests/run_tests.sh`) and GitHub Actions Ubuntu CI (`.github/workflows/ci.yml`) verifying CSV output correctness, IPC cleanup, concurrent runs, and ASan/UBSan builds

### P2 — Portfolio Polish
- [x] Add a lightweight Ubuntu `Dockerfile`, multi-thread throughput benchmark script (`scripts/benchmark.sh`), and Mermaid IPC diagram
