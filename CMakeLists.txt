cmake_minimum_required(VERSION 3.20)
project(shardline LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "Build type" FORCE)
endif()

option(SHARDLINE_IO_URING "Build the io_uring backend (Linux + liburing)" ON)
option(SHARDLINE_SANITIZE "Build with AddressSanitizer and UBSan" OFF)
option(SHARDLINE_TSAN "Build with ThreadSanitizer (data races)" OFF)
option(SHARDLINE_BUILD_TESTS "Build unit tests (fetches GoogleTest)" ON)

add_compile_options(-Wall -Wextra -Wpedantic)

if(SHARDLINE_SANITIZE AND SHARDLINE_TSAN)
  message(FATAL_ERROR "SHARDLINE_SANITIZE and SHARDLINE_TSAN cannot be combined")
endif()
if(SHARDLINE_TSAN)
  add_compile_options(-fsanitize=thread -fno-omit-frame-pointer)
  add_link_options(-fsanitize=thread)
endif()

if(SHARDLINE_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
endif()

# io_uring only exists on Linux. On macOS the engine builds with the portable
# pread/pwrite backend, so you can develop the engine logic on a Mac.
set(SHARDLINE_HAVE_IO_URING OFF)
if(SHARDLINE_IO_URING AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
  find_path(LIBURING_INCLUDE_DIR liburing.h)
  find_library(LIBURING_LIBRARY uring)
  if(LIBURING_INCLUDE_DIR AND LIBURING_LIBRARY)
    set(SHARDLINE_HAVE_IO_URING ON)
    message(STATUS "shardline: io_uring backend enabled (${LIBURING_LIBRARY})")
  else()
    message(WARNING "shardline: liburing not found; building without the io_uring backend. "
                    "Install it with: sudo apt install liburing-dev")
  endif()
else()
  message(STATUS "shardline: io_uring backend disabled (not Linux or turned off)")
endif()

add_subdirectory(engine)
add_subdirectory(bench)
add_subdirectory(tools)
add_subdirectory(exchange)

if(SHARDLINE_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()
