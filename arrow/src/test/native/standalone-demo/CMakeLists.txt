cmake_minimum_required(VERSION 3.16)
project(iceberg-demo LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# JNI
find_package(JNI REQUIRED)
include_directories(${JNI_INCLUDE_DIRS})

# Arrow C++
find_package(Arrow REQUIRED)

add_executable(iceberg_demo main.cpp)
target_link_libraries(iceberg_demo PRIVATE
    ${JNI_LIBRARIES}
    Arrow::arrow_shared
)
