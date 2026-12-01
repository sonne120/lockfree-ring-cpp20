cmake_minimum_required(VERSION 3.20)
project(disruptor-cpp20 VERSION 0.1.0 LANGUAGES CXX
        DESCRIPTION "Header-only LMAX Disruptor pattern in C++20")

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

option(DISRUPTOR_BUILD_EXAMPLES "Build examples"  ON)
option(DISRUPTOR_BUILD_TESTS    "Build tests"     ON)
option(DISRUPTOR_BUILD_BENCH    "Build benchmark" ON)

find_package(Threads REQUIRED)

add_library(disruptor INTERFACE)
add_library(disruptor::disruptor ALIAS disruptor)
target_include_directories(disruptor INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>)
target_link_libraries(disruptor INTERFACE Threads::Threads)

function(disruptor_exe name src)
    add_executable(${name} ${src})
    target_link_libraries(${name} PRIVATE disruptor::disruptor)
    if(MSVC)
        target_compile_options(${name} PRIVATE /W4 /permissive-)
    else()
        target_compile_options(${name} PRIVATE -Wall -Wextra -Wpedantic -Wshadow)
    endif()
endfunction()

if(DISRUPTOR_BUILD_EXAMPLES)
    disruptor_exe(one_to_one  examples/one_to_one.cpp)
    disruptor_exe(one_to_many examples/one_to_many.cpp)
    disruptor_exe(pipeline    examples/pipeline.cpp)
endif()

if(DISRUPTOR_BUILD_TESTS)
    enable_testing()
    disruptor_exe(disruptor_tests tests/disruptor_tests.cpp)
    add_test(NAME disruptor_tests COMMAND disruptor_tests)
    if(DISRUPTOR_BUILD_EXAMPLES)
        add_test(NAME pipeline_is_deterministic COMMAND pipeline)
    endif()
endif()

if(DISRUPTOR_BUILD_BENCH)
    disruptor_exe(queue_vs_disruptor bench/queue_vs_disruptor.cpp)
endif()
