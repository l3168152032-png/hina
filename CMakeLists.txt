cmake_minimum_required(VERSION 3.12)
project(UringLogProject)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O3 -Wall")

find_library(URING uring REQUIRED)

add_executable(uring_logger main.cpp)
target_link_libraries(uring_logger ${URING} pthread)