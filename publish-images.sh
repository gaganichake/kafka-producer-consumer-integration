#!/usr/bin/env bash
# POC: build the three service images from the sibling repos and push them to a registry, so that
# docker-compose.registry.yml can pull them. In the long run each service repo's CI would do this.
#
#   ./publish-images.sh                              # local registry on localhost:5001, tag "latest"
#   TAG=1.2.0 ./publish-images.sh                    # another tag
#   REGISTRY=ghcr.io/<owner> ./publish-images.sh     # a real registry (run "docker login ghcr.io" first)
#
# Each image is also tagged with its repo's short commit hash, so you can tell what is running.
set -euo pipefail

REGISTRY="${REGISTRY:-localhost:5001}"
TAG="${TAG:-latest}"
cd "$(dirname "$0")"

# Start the local POC registry if it is the target and not running yet. Port 5000 is taken by macOS AirPlay.
if [[ "$REGISTRY" == "localhost:5001" ]] && ! docker ps --format '{{.Names}}' | grep -qx local-registry; then
  docker start local-registry 2>/dev/null \
    || docker run -d --name local-registry --restart unless-stopped -p 127.0.0.1:5001:5000 registry:2
fi

publish() { # <repo folder> <image name>
  local repo="../$1" name="$2"
  [[ -d "$repo" ]] || { echo "Missing $repo: clone it next to this repo" >&2; exit 1; }
  local sha; sha=$(git -C "$repo" rev-parse --short HEAD)
  echo "==> $name ($1 @ $sha)"
  docker build -t "$REGISTRY/$name:$TAG" -t "$REGISTRY/$name:$sha" "$repo"
  docker push "$REGISTRY/$name:$TAG"
  docker push "$REGISTRY/$name:$sha"
}

publish producer kafka-producer
publish consumer kafka-consumer
publish archival-service archival-service

echo "Done. Run: REGISTRY=$REGISTRY TAG=$TAG docker compose -f docker-compose.yml -f docker-compose.registry.yml up"
