#!/usr/bin/env bash
# Run from any directory. Bash in GitHub Codespaces, macOS or Linux/WSL with Docker.
#   bash run.sh <release-folder> <run-name> [payment-day]
#   bash run.sh ../../BDCC_GROUP_G/development_G dev_initial
# The release folder is mounted read-only. Results land in docker/output/<run-name>/.
set -eu
here="$(cd "$(dirname "$0")" && pwd)"
input="$(cd "${1:?give the release folder, e.g. ../../BDCC_GROUP_G/development_G}" && pwd)"
run="${2:?give a new run name, e.g. dev_initial}"
mkdir -p "$here/output"
image=bdcc-validator:group-g
image_id=$(docker image inspect --format '{{.Id}}' "$image")
docker run --rm --user "$(id -u):$(id -g)" \
  --mount "type=bind,src=$input,dst=/input,readonly" \
  --mount "type=bind,src=$here/output,dst=/output" \
  --env "IMAGE_ID=$image_id" "$image_id" \
  --input-dir /input --output-dir /output --run "$run" --payment-day "${3:-2026-01-31}"
