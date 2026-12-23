#!/usr/bin/env bash
# Starts a single-use ephemeral JIT GitHub Actions runner.
# If DOCKER_HOST is set (e.g. a dind sidecar), waits until the daemon responds.
set -euo pipefail

jitconfig="${ACTIONS_RUNNER_INPUT_JITCONFIG:?ACTIONS_RUNNER_INPUT_JITCONFIG is required}"
unset ACTIONS_RUNNER_INPUT_JITCONFIG

# Tool cache volume may be created empty and root-owned on first mount.
chown runner:runner /opt/hostedtoolcache

if [[ -n "${DOCKER_HOST:-}" ]]; then
  for _ in $(seq 30); do
    docker info >/dev/null 2>&1 && break
    sleep 0.5
  done
fi

cd /home/runner/actions-runner
exec runuser -u runner -- env HOME=/home/runner ./run.sh --jitconfig "$jitconfig"
