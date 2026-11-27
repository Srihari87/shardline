#include "uringkv/io_backend.h"

namespace uringkv {

#ifndef URINGKV_HAVE_IO_URING
std::unique_ptr<IoBackend> make_io_uring_backend(unsigned) { return nullptr; }
#endif

std::unique_ptr<IoBackend> make_backend(std::string_view name) {
  if (name == "pread") return make_pread_backend();
  if (name == "io_uring") return make_io_uring_backend();
  return nullptr;
}

bool io_uring_available() { return make_io_uring_backend(4) != nullptr; }

}  // namespace uringkv
