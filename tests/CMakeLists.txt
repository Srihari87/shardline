include(FetchContent)
FetchContent_Declare(
  googletest
  URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
  # fail instead of stalling forever on a slow network
  TIMEOUT 120
  INACTIVITY_TIMEOUT 30
  DOWNLOAD_EXTRACT_TIMESTAMP TRUE
)
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

add_executable(uringkv_tests
  crc32_test.cc
  wal_test.cc
  db_test.cc
  sstable_test.cc
  exchange_test.cc
)
target_link_libraries(uringkv_tests PRIVATE uringkv_engine uringkv_exchange GTest::gtest_main)

include(GoogleTest)
gtest_discover_tests(uringkv_tests)
