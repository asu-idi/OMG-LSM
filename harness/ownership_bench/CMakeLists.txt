cmake_minimum_required(VERSION 3.16)
project(ownership_bench LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
find_package(Threads REQUIRED)
if(BENCH_SYSTEM_GRPC)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(GRPC REQUIRED IMPORTED_TARGET grpc++ protobuf)
  find_program(BENCH_PROTOC protoc REQUIRED)
  find_program(BENCH_GRPC_PLUGIN grpc_cpp_plugin REQUIRED)
else()
  include("${CMAKE_BINARY_DIR}/grpc_deps.cmake")
endif()
add_custom_command(
  OUTPUT ownership.pb.cc ownership.pb.h ownership.grpc.pb.cc ownership.grpc.pb.h
  COMMAND "${BENCH_PROTOC}" --proto_path=${CMAKE_CURRENT_SOURCE_DIR}
    --cpp_out=${CMAKE_CURRENT_BINARY_DIR} --grpc_out=${CMAKE_CURRENT_BINARY_DIR}
    --plugin=protoc-gen-grpc=${BENCH_GRPC_PLUGIN}
    ${CMAKE_CURRENT_SOURCE_DIR}/ownership.proto
  DEPENDS ownership.proto VERBATIM)
add_library(bench_proto STATIC ownership.pb.cc ownership.grpc.pb.cc)
target_include_directories(bench_proto PUBLIC ${CMAKE_CURRENT_BINARY_DIR} ${BENCH_GRPC_INCLUDES})
if(BENCH_SYSTEM_GRPC)
  target_link_libraries(bench_proto PUBLIC PkgConfig::GRPC Threads::Threads)
else()
  target_link_libraries(bench_proto PUBLIC -Wl,--start-group ${BENCH_GRPC_ARCHIVES}
    -Wl,--end-group Threads::Threads dl m rt)
endif()
foreach(name server client)
  add_executable(ownership_${name} ${name}.cc)
  target_compile_options(ownership_${name} PRIVATE -Wall -Wextra)
  target_link_libraries(ownership_${name} PRIVATE bench_proto)
endforeach()
add_executable(table_test table_test.cc)
target_compile_options(table_test PRIVATE -Wall -Wextra -UNDEBUG)
target_link_libraries(table_test PRIVATE Threads::Threads)
enable_testing()
add_test(NAME table_correctness COMMAND table_test)
