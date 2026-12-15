#!/bin/sh

# docker build
docker volume inspect orderdb-data >/dev/null 2>&1 || docker volume create orderdb-data

# docker run db
if ! docker container inspect orderdb >/dev/null 2>&1; then
  docker run -d \
    --name orderdb \
    --network host \
    --env-file debug.env \
    -v orderdb-data:/var/lib/postgresql/18/docker \
    postgres:18
elif [ "$(docker inspect -f '{{.State.Running}}' orderdb)" != "true" ]; then
  docker start orderdb
fi

# docker run orderservice
docker build -t orderservice .

# Replace existing orderservice container if present, then run it
if docker container inspect orderservice >/dev/null 2>&1; then
  docker rm -f orderservice
fi

docker run -d \
  --name orderservice \
  --network host \
  --env-file debug.env \
  orderservice