# t2t order book (vendored)

`order_book.hpp` and `common.hpp` are copied unmodified from
[tick2trade](https://github.com/Srihari87/high-frequency-trading)
(same author, MIT license): an array-indexed limit order book with
price-time priority, an intrusive FIFO per price level and a preallocated
order pool, so matching does no heap allocation.

The exchange wraps it (`exchange/src/exchange.cc`); nothing here knows about
storage. To update, copy the two files again from tick2trade's `include/`.
