#!/bin/sh

docker build \
    --build-context eci=/data/eci \
    -f Dockerfile \
    -t pipewright:debug \
    .

docker build \
    -f Dockerfile.web \
    -t pipewright-web:debug \
    .
