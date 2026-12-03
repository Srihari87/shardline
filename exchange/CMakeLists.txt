add_library(shardline_exchange src/exchange.cc)
target_include_directories(shardline_exchange PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
# vendored tick2trade order book: private, and its warnings are not ours
target_include_directories(shardline_exchange SYSTEM PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/third_party)
target_link_libraries(shardline_exchange PUBLIC shardline_engine)

add_executable(exchange_crashtool tools/exchange_crashtool.cc)
target_link_libraries(exchange_crashtool PRIVATE shardline_exchange)

add_executable(exchange_bench tools/exchange_bench.cc)
target_link_libraries(exchange_bench PRIVATE shardline_exchange)
