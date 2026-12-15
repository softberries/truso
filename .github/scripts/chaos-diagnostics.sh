#!/usr/bin/env bash
# Collects what a failed or cancelled chaos job leaves on the runner, for the
# artifact uploaded after it: disk usage, the sizes of the cluster
# directories, recent container events, and each container's state and log.
#
# Usage: chaos-diagnostics.sh <dir holding truso-cluster-*> <output dir>
#
# Best effort: a failing command leaves its error in its output file and the
# script goes on; it always exits 0, so it never hides the test's own result.
#
# What survives to this step: the brokers and databases the tests start
# (truso-testkit, testcontainers) are removed with `docker rm -f` about a
# second after their test process exits, so their containers are usually
# gone by now; the container events below still record how each one ended
# (`die` with its exit code, `oom`), as far as the daemon's event buffer
# reaches. A Compose service (the Redpanda broker) stays until the job's
# `docker compose down`, which runs after this step.
set -u

parent=$1
out=$2
mkdir -p "$out"

df -h > "$out/df.txt" 2>&1

{
  found=0
  for dir in "$parent"/truso-cluster-*; do
    [ -d "$dir" ] || continue
    found=1
    du -sh "$dir" "$dir"/*
  done
  [ "$found" = 1 ] || echo "no truso-cluster-* directory in $parent"
} > "$out/du.txt" 2>&1

docker ps -a --no-trunc > "$out/docker-ps.txt" 2>&1

# The job's timeout is at most 90 minutes. Lifecycle events only: `exec_*`
# events carry whole scripts.
docker events --since 2h --until "$(date +%s)" --filter type=container \
  --filter event=create --filter event=start --filter event=kill \
  --filter event=oom --filter event=die --filter event=stop --filter event=destroy \
  --format '{{.TimeNano}} {{.Action}} {{.Actor.ID}} image={{index .Actor.Attributes "image"}} exitCode={{index .Actor.Attributes "exitCode"}}' \
  > "$out/docker-events.txt" 2>&1

for id in $(docker ps -aq 2> /dev/null); do
  docker inspect --format \
    'name={{.Name}} image={{.Config.Image}} status={{.State.Status}} exit_code={{.State.ExitCode}} oom_killed={{.State.OOMKilled}} error={{.State.Error}} started={{.State.StartedAt}} finished={{.State.FinishedAt}}' \
    "$id" > "$out/container-$id.state.txt" 2>&1
  docker logs --tail 2000 --timestamps "$id" > "$out/container-$id.log" 2>&1
done

exit 0
