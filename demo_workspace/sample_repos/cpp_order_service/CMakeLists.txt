cmake_minimum_required(VERSION 3.10)
project(order_service LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_library(order_core src/order_service.cpp)
target_include_directories(order_core PUBLIC include)
