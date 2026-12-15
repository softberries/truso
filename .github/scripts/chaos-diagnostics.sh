#!/usr/bin/env bash
# Collects what a failed or cancelled chaos job leaves on the runner, for the
# artifact uploaded after it: disk usage, the sizes of the cluster
# directories, recent container events, and each container's state and log.
#
# Usage: chaos-diagnostics.sh <dir holding truso-cluster-*> <output dir>
#
# Best effort: a failing command leaves its error in its output file and the
# script goes on; it always exits 0, so it never hides the test's own result.
# Disk usage, the cluster directory sizes and the container events are
# printed to the job log first, before any file is written: on a full disk
# the files below may not be written at all (a failed redirect skips its
# command, and the script goes on).
#
# What survives to this step: the brokers and databases the tests start
# (truso-testkit, testcontainers) are removed with `docker rm -f` about a
# second after their test process exits, so their containers are usually
# gone by now; the container events below still record how each one ended
# (`die` with its exit code, `oom`), but only while they are in the
# daemon's in-memory event buffer, which is bounded. A Compose service (the
# Redpanda broker) stays until the job's `docker compose down`, which runs
# after this step.
set -u

parent=$1
out=$2

disk=$(df -h 2>&1)

clusters=$(
  found=0
  for dir in "$parent"/truso-cluster-*; do
    [ -d "$dir" ] || continue
    found=1
    du -sh "$dir" "$dir"/* 2>&1
  done
  [ "$found" = 1 ] || echo "no truso-cluster-* directory in $parent"
)

# The job's timeout is at most 90 minutes. Lifecycle events only: `exec_*`
# events carry whole scripts.
events=$(docker events --since 2h --until "$(date +%s)" --filter type=container \
  --filter event=create --filter event=start --filter event=kill \
  --filter event=oom --filter event=die --filter event=stop --filter event=destroy \
  --format '{{.TimeNano}} {{.Action}} {{.Actor.ID}} image={{index .Actor.Attributes "image"}} exitCode={{index .Actor.Attributes "exitCode"}}' \
  2>&1)

printf '== df -h\n%s\n\n== du -sh of the cluster directories\n%s\n\n== container events\n%s\n' \
  "$disk" "$clusters" "$events"

mkdir -p "$out"
printf '%s\n' "$disk" > "$out/df.txt"
printf '%s\n' "$clusters" > "$out/du.txt"
printf '%s\n' "$events" > "$out/docker-events.txt"

docker ps -a --no-trunc > "$out/docker-ps.txt" 2>&1

for id in $(docker ps -aq 2> /dev/null); do
  docker inspect --format \
    'name={{.Name}} image={{.Config.Image}} status={{.State.Status}} exit_code={{.State.ExitCode}} oom_killed={{.State.OOMKilled}} error={{.State.Error}} started={{.State.StartedAt}} finished={{.State.FinishedAt}}' \
    "$id" > "$out/container-$id.state.txt" 2>&1
  docker logs --tail 2000 --timestamps "$id" > "$out/container-$id.log" 2>&1
done

exit 0
