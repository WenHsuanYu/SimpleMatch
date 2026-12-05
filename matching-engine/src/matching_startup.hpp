#pragma once

#include <csignal>
#include <stdexcept>

namespace simplematch::matching::startup {

using SignalHandler = void (*)(int);

// Install both process-lifetime handlers before constructing adapters.
// If the second installation fails, restore the previous first handler.
template <typename Install>
void install_shutdown_signals(const Install& install, SignalHandler handler) {
  const auto previous = install(SIGINT, handler);
  if (previous == SIG_ERR) {
    throw std::runtime_error("Matching SIGINT registration failed");
  }
  if (install(SIGTERM, handler) == SIG_ERR) {
    if (install(SIGINT, previous) == SIG_ERR) {
      throw std::runtime_error("Matching SIGTERM registration and SIGINT restoration failed");
    }
    throw std::runtime_error("Matching SIGTERM registration failed");
  }
}

}  // namespace simplematch::matching::startup
