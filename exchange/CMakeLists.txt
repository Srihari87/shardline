add_library(uringkv_exchange src/exchange.cc)
target_include_directories(uringkv_exchange PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
# vendored tick2trade order book: private, and its warnings are not ours
target_include_directories(uringkv_exchange SYSTEM PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/third_party)
target_link_libraries(uringkv_exchange PUBLIC uringkv_engine)

add_executable(exchange_crashtool tools/exchange_crashtool.cc)
target_link_libraries(exchange_crashtool PRIVATE uringkv_exchange)

add_executable(exchange_bench tools/exchange_bench.cc)
target_link_libraries(exchange_bench PRIVATE uringkv_exchange)
