# Real Flink cluster (optional)

Requires Docker Desktop.

```
docker compose up -d
```

Open http://localhost:8081. There is 1 JobManager and 2 TaskManagers with 2 slots each (4 slots total).

## How a job runs on this cluster

![One JobManager assigns a job with parallelism 2 to one slot on each of two TaskManagers, leaving two slots free](cluster-diagram.svg)

- **JobManager**: plans the job, assigns it to slots, triggers checkpoints and handles restarts.
- **TaskManager**: a worker process that runs the job's code.
- **Slot**: room for one parallel copy of a job.

The diagram shows one job at the default parallelism of 2, so it uses 2 of the 4 slots. The placement is an example: Flink may also put both copies on the same TaskManager.

## Exercises

The step-by-step exercises are in the app under **Real cluster lab**.

## Stopping the cluster

```
docker compose down       # add -v to also delete checkpoints/savepoints
```
