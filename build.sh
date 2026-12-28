#!/bin/sh

docker build \
    -f Dockerfile \
    -t pipewright:debug \
    .

docker build \
    -f Dockerfile.web \
    -t pipewright-web:debug \
    .
