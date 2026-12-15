cmake_minimum_required(VERSION 3.20)
set(CMAKE_POLICY_VERSION_MINIMUM 3.5 CACHE STRING "" FORCE)

project(cdc_file_transfer LANGUAGES C CXX)

if(MSVC AND CMAKE_SIZEOF_VOID_P EQUAL 8)
  enable_language(ASM_MASM)
elseif(UNIX AND CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
  enable_language(ASM)
endif()

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Always build static libraries so cdc_rsync.exe and cdc_rsync_server.exe have
# no extra third-party DLL dependencies (e.g. abseil_dll.dll).
set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
set(JSONCPP_WITH_TESTS OFF CACHE BOOL "" FORCE)
set(JSONCPP_WITH_POST_BUILD_UNITTEST OFF CACHE BOOL "" FORCE)
set(BUILD_STATIC_LIBS ON CACHE BOOL "" FORCE)
set(BUILD_OBJECT_LIBS OFF CACHE BOOL "" FORCE)

# Put all built executables in a single directory so cdc_rsync.exe finds
# cdc_rsync_server.exe next to it.
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")

include(FetchContent)

# ------------------------------------------------------------------------------
# Third-party dependencies
# ------------------------------------------------------------------------------

# Abseil (submodule)
set(ABSL_PROPAGATE_CXX_STD ON CACHE BOOL "" FORCE)
set(ABSL_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
add_subdirectory(third_party/absl EXCLUDE_FROM_ALL)

# Protobuf (submodule)
set(protobuf_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(protobuf_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(protobuf_BUILD_CONFORMANCE OFF CACHE BOOL "" FORCE)
set(protobuf_BUILD_PROTOC_BINARIES ON CACHE BOOL "" FORCE)
set(protobuf_MSVC_STATIC_RUNTIME OFF CACHE BOOL "" FORCE)
set(protobuf_WITH_ZLIB OFF CACHE BOOL "" FORCE)
add_subdirectory(third_party/protobuf/cmake EXCLUDE_FROM_ALL)

# GoogleTest (submodule)
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
add_subdirectory(third_party/googletest EXCLUDE_FROM_ALL)

# Zstd 1.5.2 (matching WORKSPACE)
FetchContent_Declare(
  zstd
  URL https://github.com/facebook/zstd/archive/refs/tags/v1.5.2.tar.gz
  URL_HASH SHA256=f7de13462f7a82c29ab865820149e778cbfe01087b3a55b5332707abf9db4a6e
  DOWNLOAD_EXTRACT_TIMESTAMP TRUE
)
FetchContent_MakeAvailable(zstd)

add_library(cdc_zstd STATIC
  ${zstd_SOURCE_DIR}/lib/common/debug.c
  ${zstd_SOURCE_DIR}/lib/common/entropy_common.c
  ${zstd_SOURCE_DIR}/lib/common/error_private.c
  ${zstd_SOURCE_DIR}/lib/common/fse_decompress.c
  ${zstd_SOURCE_DIR}/lib/common/pool.c
  ${zstd_SOURCE_DIR}/lib/common/threading.c
  ${zstd_SOURCE_DIR}/lib/common/xxhash.c
  ${zstd_SOURCE_DIR}/lib/common/zstd_common.c
  ${zstd_SOURCE_DIR}/lib/compress/fse_compress.c
  ${zstd_SOURCE_DIR}/lib/compress/hist.c
  ${zstd_SOURCE_DIR}/lib/compress/huf_compress.c
  ${zstd_SOURCE_DIR}/lib/compress/zstd_compress.c
  ${zstd_SOURCE_DIR}/lib/compress/zstd_compress_literals.c
  ${zstd_SOURCE_DIR}/lib/compress/zstd_compress_sequences.c
  ${zstd_SOURCE_DIR}/lib/compress/zstd_compress_superblock.c
  ${zstd_SOURCE_DIR}/lib/compress/zstd_double_fast.c
  ${zstd_SOURCE_DIR}/lib/compress/zstd_fast.c
  ${zstd_SOURCE_DIR}/lib/compress/zstd_lazy.c
  ${zstd_SOURCE_DIR}/lib/compress/zstd_ldm.c
  ${zstd_SOURCE_DIR}/lib/compress/zstd_opt.c
  ${zstd_SOURCE_DIR}/lib/compress/zstdmt_compress.c
  ${zstd_SOURCE_DIR}/lib/decompress/huf_decompress.c
  ${zstd_SOURCE_DIR}/lib/decompress/zstd_ddict.c
  ${zstd_SOURCE_DIR}/lib/decompress/zstd_decompress.c
  ${zstd_SOURCE_DIR}/lib/decompress/zstd_decompress_block.c
)
if(UNIX AND CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
  target_sources(cdc_zstd PRIVATE
    ${zstd_SOURCE_DIR}/lib/decompress/huf_decompress_amd64.S
  )
endif()
target_compile_definitions(cdc_zstd PUBLIC ZSTD_MULTITHREAD)
target_include_directories(cdc_zstd PUBLIC
  ${zstd_SOURCE_DIR}
  ${zstd_SOURCE_DIR}/lib
  ${zstd_SOURCE_DIR}/lib/common
)
if(UNIX)
  find_package(Threads REQUIRED)
  target_link_libraries(cdc_zstd PUBLIC Threads::Threads)
endif()

# BLAKE3 1.3.1 (matching WORKSPACE)
FetchContent_Declare(
  blake3
  URL https://github.com/BLAKE3-team/BLAKE3/archive/refs/tags/1.3.1.tar.gz
  URL_HASH SHA256=112becf0983b5c83efff07f20b458f2dbcdbd768fd46502e7ddd831b83550109
  DOWNLOAD_EXTRACT_TIMESTAMP TRUE
)
FetchContent_MakeAvailable(blake3)

set(BLAKE3_SRCS
  ${blake3_SOURCE_DIR}/c/blake3.c
  ${blake3_SOURCE_DIR}/c/blake3_dispatch.c
  ${blake3_SOURCE_DIR}/c/blake3_portable.c
)
if(MSVC AND CMAKE_SIZEOF_VOID_P EQUAL 8)
  list(APPEND BLAKE3_SRCS
    ${blake3_SOURCE_DIR}/c/blake3_avx2_x86-64_windows_msvc.asm
    ${blake3_SOURCE_DIR}/c/blake3_avx512_x86-64_windows_msvc.asm
    ${blake3_SOURCE_DIR}/c/blake3_sse2_x86-64_windows_msvc.asm
    ${blake3_SOURCE_DIR}/c/blake3_sse41_x86-64_windows_msvc.asm
  )
elseif(UNIX AND CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
  list(APPEND BLAKE3_SRCS
    ${blake3_SOURCE_DIR}/c/blake3_avx2_x86-64_unix.S
    ${blake3_SOURCE_DIR}/c/blake3_avx512_x86-64_unix.S
    ${blake3_SOURCE_DIR}/c/blake3_sse2_x86-64_unix.S
    ${blake3_SOURCE_DIR}/c/blake3_sse41_x86-64_unix.S
  )
endif()
add_library(cdc_blake3 STATIC ${BLAKE3_SRCS})
target_include_directories(cdc_blake3 PUBLIC ${blake3_SOURCE_DIR}/c)

# JsonCpp 1.9.5 (matching WORKSPACE)
FetchContent_Declare(
  jsoncpp
  URL https://github.com/open-source-parsers/jsoncpp/archive/refs/tags/1.9.5.tar.gz
  URL_HASH SHA256=f409856e5920c18d0c2fb85276e24ee607d2a09b5e7d5f0a371368903c275da2
  DOWNLOAD_EXTRACT_TIMESTAMP TRUE
)
FetchContent_MakeAvailable(jsoncpp)

add_library(cdc_jsoncpp STATIC
  ${jsoncpp_SOURCE_DIR}/src/lib_json/json_reader.cpp
  ${jsoncpp_SOURCE_DIR}/src/lib_json/json_value.cpp
  ${jsoncpp_SOURCE_DIR}/src/lib_json/json_writer.cpp
)
target_include_directories(cdc_jsoncpp PUBLIC ${jsoncpp_SOURCE_DIR}/include)

if(WIN32)
  # dirent 1.23.2 (matching WORKSPACE, for common/dir_iter on Windows)
  FetchContent_Declare(
    dirent
    URL https://github.com/tronkko/dirent/archive/refs/tags/1.23.2.tar.gz
    URL_HASH SHA256=f72d39e3c39610b6901e391b140aa69b51e0eb99216939ed5e547b5dad03afb1
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE
  )
  FetchContent_MakeAvailable(dirent)
endif()

# ------------------------------------------------------------------------------
# Common compiler settings for project targets (matching .bazelrc)
# ------------------------------------------------------------------------------

add_library(cdc_compile_options INTERFACE)
target_include_directories(cdc_compile_options INTERFACE
  ${CMAKE_SOURCE_DIR}
  ${CMAKE_BINARY_DIR}/generated
)
target_compile_definitions(cdc_compile_options INTERFACE
  CDC_BUILD_VERSION=DEV
)
if(MSVC)
  target_compile_definitions(cdc_compile_options INTERFACE
    UNICODE
    _UNICODE
    NOMINMAX
    _CRT_SECURE_NO_WARNINGS
  )
  target_compile_options(cdc_compile_options INTERFACE
    /W4
    /Zc:forScope
    /EHsc
    /Zc:rvalueCast
    /Zc:strictStrings
    /wd4018 /wd4100 /wd4101 /wd4127 /wd4146 /wd4244 /wd4245 /wd4267 /wd4389
    /wd4456 /wd4457 /wd4458 /wd4459 /wd4505 /wd4702 /wd4834 /wd4996
  )
elseif(UNIX AND CMAKE_BUILD_TYPE STREQUAL "Release")
  target_compile_options(cdc_compile_options INTERFACE
    -fdata-sections
    -ffunction-sections
  )
endif()

# ------------------------------------------------------------------------------
# Protobuf generation for cdc_rsync/protos/messages.proto
# ------------------------------------------------------------------------------

set(PROTO_GEN_DIR "${CMAKE_BINARY_DIR}/generated")
set(MESSAGES_PROTO "${CMAKE_SOURCE_DIR}/cdc_rsync/protos/messages.proto")
set(MESSAGES_PB_CC "${PROTO_GEN_DIR}/cdc_rsync/protos/messages.pb.cc")
set(MESSAGES_PB_H "${PROTO_GEN_DIR}/cdc_rsync/protos/messages.pb.h")

file(MAKE_DIRECTORY "${PROTO_GEN_DIR}/cdc_rsync/protos")

add_custom_command(
  OUTPUT "${MESSAGES_PB_CC}" "${MESSAGES_PB_H}"
  COMMAND $<TARGET_FILE:protoc>
    --proto_path=${CMAKE_SOURCE_DIR}
    --cpp_out=${PROTO_GEN_DIR}
    ${MESSAGES_PROTO}
  DEPENDS ${MESSAGES_PROTO} protoc
  COMMENT "Generating C++ protobuf code for cdc_rsync/protos/messages.proto"
)

add_library(cdc_rsync_messages_proto STATIC
  "${MESSAGES_PB_CC}"
  "${MESSAGES_PB_H}"
)
target_include_directories(cdc_rsync_messages_proto PUBLIC "${PROTO_GEN_DIR}")
target_link_libraries(cdc_rsync_messages_proto PUBLIC libprotobuf-lite)
if(MSVC)
  target_compile_options(cdc_rsync_messages_proto PRIVATE /wd4125 /wd4127 /wd4244 /wd4267 /wd4996)
endif()

# ------------------------------------------------------------------------------
# Common library
# ------------------------------------------------------------------------------

set(COMMON_SRCS
  common/ansi_filter.cc
  common/arch_type.cc
  common/buffer.cc
  common/build_version.cc
  common/client_socket.cc
  common/clock.cc
  common/dir_iter.cc
  common/errno_mapping.cc
  common/gamelet_component.cc
  common/log.cc
  common/path.cc
  common/path_filter.cc
  common/port_range_parser.cc
  common/process.cc
  common/remote_util.cc
  common/semaphore.cc
  common/server_socket.cc
  common/socket.cc
  common/stats_collector.cc
  common/status.cc
  common/stopwatch.cc
  common/threadpool.cc
  common/url.cc
  common/util.cc
)
if(WIN32)
  list(APPEND COMMON_SRCS
    common/file_watcher_win.cc
    common/port_manager_win.cc
    common/process_win.cc
    common/scoped_handle_win.cc
    common/sdk_util.cc
  )
elseif(UNIX)
  list(APPEND COMMON_SRCS
    common/process_posix.cc
  )
endif()

add_library(cdc_common STATIC ${COMMON_SRCS})
target_link_libraries(cdc_common PUBLIC
  cdc_compile_options
  absl::status
  absl::statusor
  absl::strings
  absl::str_format
  absl::synchronization
  absl::time
  absl::random_random
)
if(WIN32)
  target_compile_definitions(cdc_common PRIVATE _WIN32_WINNT=0x0A00)
  target_include_directories(cdc_common PRIVATE ${dirent_SOURCE_DIR}/include)
  target_link_libraries(cdc_common PUBLIC ws2_32 ole32 shell32)
endif()

# ------------------------------------------------------------------------------
# cdc_rsync base & shared libraries
# ------------------------------------------------------------------------------

add_library(cdc_rsync_base STATIC
  cdc_rsync/base/cdc_interface.cc
  cdc_rsync/base/message_pump.cc
  cdc_rsync/file_finder_and_sender.cc
  cdc_rsync/parallel_file_opener.cc
  cdc_rsync/zstd_stream.cc
  cdc_rsync_server/file_deleter_and_sender.cc
  cdc_rsync_server/file_diff_generator.cc
  cdc_rsync_server/file_finder.cc
  cdc_rsync_server/unzstd_stream.cc
)
target_link_libraries(cdc_rsync_base PUBLIC
  cdc_common
  cdc_rsync_messages_proto
  cdc_blake3
  cdc_zstd
)

# ------------------------------------------------------------------------------
# cdc_rsync_server library & executable
# ------------------------------------------------------------------------------

add_library(cdc_rsync_server_lib STATIC
  cdc_rsync_server/cdc_rsync_server.cc
)
target_link_libraries(cdc_rsync_server_lib PUBLIC
  cdc_rsync_base
)

add_executable(cdc_rsync_server
  cdc_rsync_server/main.cc
)
target_link_libraries(cdc_rsync_server PRIVATE cdc_rsync_server_lib)
if(UNIX AND CMAKE_BUILD_TYPE STREQUAL "Release")
  target_link_options(cdc_rsync_server PRIVATE -Wl,--gc-sections -Wl,--strip-all)
endif()

# ------------------------------------------------------------------------------
# cdc_rsync client library & executable
# ------------------------------------------------------------------------------

add_library(cdc_rsync_client_lib STATIC
  cdc_rsync/cdc_rsync_client.cc
  cdc_rsync/params.cc
  cdc_rsync/progress_tracker.cc
  cdc_rsync/server_arch.cc
)
target_link_libraries(cdc_rsync_client_lib PUBLIC
  cdc_rsync_base
  cdc_jsoncpp
)

add_executable(cdc_rsync
  cdc_rsync/main.cc
)
target_link_libraries(cdc_rsync PRIVATE cdc_rsync_client_lib)
if(UNIX AND CMAKE_BUILD_TYPE STREQUAL "Release")
  target_link_options(cdc_rsync PRIVATE -Wl,--gc-sections -Wl,--strip-all)
endif()

# ------------------------------------------------------------------------------
# Unit tests
# ------------------------------------------------------------------------------

add_library(cdc_test_support STATIC
  cmake/test_main_cmake.cc
  common/fake_socket.cc
  common/stub_process.cc
  common/testing_clock.cc
)
target_compile_definitions(cdc_test_support PRIVATE
  CDC_SOURCE_DIR="${CMAKE_SOURCE_DIR}"
)
target_link_libraries(cdc_test_support PUBLIC
  cdc_common
  gtest
)

set(TESTS_COMMON_SRCS
  common/ansi_filter_test.cc
  common/arch_type_test.cc
  common/buffer_test.cc
  common/dir_iter_test.cc
  common/errno_mapping_test.cc
  common/gamelet_component_test.cc
  common/log_test.cc
  common/path_filter_test.cc
  common/path_test.cc
  common/port_range_parser_test.cc
  common/remote_util_test.cc
  common/semaphore_test.cc
  common/stopwatch_test.cc
  common/thread_safe_map_test.cc
  common/threadpool_test.cc
  common/url_test.cc
  common/util_test.cc
)
if(WIN32)
  list(APPEND TESTS_COMMON_SRCS
    common/file_watcher_win_test.cc
    common/port_manager_test.cc
    common/process_test.cc
    common/sdk_util_test.cc
  )
elseif(UNIX)
  list(APPEND TESTS_COMMON_SRCS
    common/process_posix_test.cc
  )
endif()
add_executable(tests_common ${TESTS_COMMON_SRCS})
target_link_libraries(tests_common PRIVATE cdc_test_support)

set(TESTS_CDC_RSYNC_SRCS
  cdc_rsync/parallel_file_opener_test.cc
  cdc_rsync/params_test.cc
  cdc_rsync/progress_tracker_test.cc
  cdc_rsync/server_arch_test.cc
  cdc_rsync/zstd_stream_test.cc
  cdc_rsync/base/cdc_interface_test.cc
  cdc_rsync/base/message_pump_test.cc
  cdc_rsync_server/file_deleter_and_sender_test.cc
  cdc_rsync_server/file_diff_generator_test.cc
  cdc_rsync_server/file_finder_test.cc
)
if(WIN32)
  list(APPEND TESTS_CDC_RSYNC_SRCS
    cdc_rsync/file_finder_and_sender_test.cc
  )
endif()
add_executable(tests_cdc_rsync ${TESTS_CDC_RSYNC_SRCS})
target_link_libraries(tests_cdc_rsync PRIVATE
  cdc_rsync_client_lib
  cdc_rsync_server_lib
  cdc_test_support
)

add_executable(tests_fastcdc
  fastcdc/fastcdc_test.cc
)
target_link_libraries(tests_fastcdc PRIVATE cdc_test_support)
