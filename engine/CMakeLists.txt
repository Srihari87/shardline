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

# C API for the Go cluster layer (cgo). Position-independent so it can be
# linked into Go binaries.
add_library(uringkv_c STATIC src/c_api.cc)
target_link_libraries(uringkv_c PUBLIC uringkv_engine)
set_target_properties(uringkv_engine uringkv_c PROPERTIES POSITION_INDEPENDENT_CODE ON)
