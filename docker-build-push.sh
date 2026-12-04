#!/usr/bin/env bash

VERSION=$(date +%Y-%m-%dT%H.%M.%S)-$(git log -1 --pretty=format:"%h")
REVISION=$(git rev-parse HEAD)$(git diff --quiet HEAD || echo -dirty)
COMMIT_MSG=$(git log -1 --pretty=format:"%s" .)
AUTHOR=$(git log -1 --pretty=format:"%an" .)

docker build \
  --label "org.opencontainers.image.revision=${REVISION}" \
  --label "org.opencontainers.image.source=https://github.com/modfin/ragnar" \
  --label "se.modularfinance.image.path=." \
  --platform linux/amd64 \
  -f ./Dockerfile \
  --label "CommitMsg=${COMMIT_MSG}" \
  --label "Author=${AUTHOR}" \
  -t modfin/ragnar:latest \
  -t modfin/ragnar:${VERSION} \
  . || exit 1

docker push modfin/ragnar:latest || exit 1
docker push modfin/ragnar:${VERSION} || exit 1

docker rmi modfin/ragnar:latest || exit 1
docker rmi modfin/ragnar:${VERSION} || exit 1