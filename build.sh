#!/bin/sh

docker build \
    -f Dockerfile \
    -t pipewright:debug \
    .
