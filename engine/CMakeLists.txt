add_library(uringkv_engine
  src/status.cc
  src/crc32.cc
  src/io_backend.cc
  src/pread_backend.cc
  src/wal.cc
  src/sstable.cc
  src/db.cc
)

target_include_directories(uringkv_engine PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)

if(URINGKV_HAVE_IO_URING)
  target_sources(uringkv_engine PRIVATE src/uring_backend.cc)
  target_include_directories(uringkv_engine PRIVATE ${LIBURING_INCLUDE_DIR})
  target_link_libraries(uringkv_engine PUBLIC ${LIBURING_LIBRARY})
  target_compile_definitions(uringkv_engine PUBLIC URINGKV_HAVE_IO_URING=1)
endif()
