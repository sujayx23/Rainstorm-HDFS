# RainStorm – Distributed Stream Processing System

## Overview

RainStorm is a distributed stream processing framework that processes continuous data streams across multiple stages. It uses a Leader-Worker architecture where a single leader coordinates task scheduling and data distribution, while multiple workers execute parallel processing tasks.

The system supports exactly-once semantics through ACK-based fault tolerance, dynamic autoscaling based on load, and integration with HyDFS for input/output and state persistence.

---

## Features

- **Multi-stage pipelines** supporting up to 3 processing stages

- **Parallel task execution** with hash-based tuple partitioning

- **Exactly-once semantics** with ACK chains and state persistence

- **Dynamic autoscaling** based on per-task input rates

- **Fault tolerance** with automatic task restart on worker failure

- **HyDFS integration** for source data, output, and state checkpoints

- **Operator support** for Transform, Filter, and AggregateByKey operations

---

## Commands

| Command | Description |
|----------|-------------|
| `rainstorm <Nstages> <Ntasks> <op1_exe> <op1_args> [<op2_exe> <op2_args> ...] <src_dir> <dest_file> <exactly_once> <autoscale> <INPUT_RATE> <LW> <HW>` | Starts RainStorm leader with job configuration |
| `rs_worker <leader_ip>:<leader_port>` | Starts RainStorm worker and connects to leader |
| `rs_status` | Shows current status (leader/workers/tasks/rates) |
| `list_tasks` | Lists all running tasks with processing rates |
| `kill_task <task_id>` | Kills a specific task (e.g., `S0_T0`) for failure testing |

---

## System Requirements

- Runs on **10 VMs** in the **CS425 VM Cluster**

- Requires **HyDFS** (MP3) running for input/output and state storage

- Requires **MP2 membership protocol** and **failure detector** for worker health monitoring

- Requires **MP1 logging** for debugging and monitoring

---

## Project Structure

This folder contains:

- `main/cmd/hydfs/main.go` – Main program implementing RainStorm leader and worker
- `main/cmd/hydfs/operators/` – Directory containing operator binaries (grep, transform, passthrough, count)

---

## Built-in Operators

- `passthrough` – Passes tuples unchanged
- `builtin:count` – Aggregates count by key (stateful)
