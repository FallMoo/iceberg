#!/bin/bash
# 一行编译脚本（不需要 cmake）
set -e

JAVA_HOME=${JAVA_HOME:-$(dirname $(dirname $(readlink -f $(which java))))}

g++ -std=c++20 -o iceberg_demo main.cpp \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -L${JAVA_HOME}/lib/server -ljvm \
    $(pkg-config --cflags --libs arrow) \
    -Wl,-rpath,${JAVA_HOME}/lib/server

echo "编译完成: ./iceberg_demo"
