#pragma once

#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>

#include <exception>
#include <memory>
#include <stdexcept>

namespace simplematch::matching::test_support {

// Private thread-default context with no matching digest provider. No
// process-wide property mutation or production injection hook is needed.
class UnavailableSha256 final {
 public:
  UnavailableSha256() {
    if (!context_ ||
        EVP_set_default_properties(context_.get(), "provider=unavailable") != 1) {
      throw std::runtime_error("Could not configure the isolated digest context");
    }
    previous_ = OSSL_LIB_CTX_set0_default(context_.get());
    if (previous_ == nullptr) {
      throw std::runtime_error("Could not activate the isolated digest context");
    }
  }

  ~UnavailableSha256() {
    ERR_clear_error();
    if (OSSL_LIB_CTX_set0_default(previous_) != context_.get()) {
      std::terminate();
    }
  }

  UnavailableSha256(const UnavailableSha256&) = delete;
  UnavailableSha256& operator=(const UnavailableSha256&) = delete;
  UnavailableSha256(UnavailableSha256&&) = delete;
  UnavailableSha256& operator=(UnavailableSha256&&) = delete;

 private:
  std::unique_ptr<OSSL_LIB_CTX, decltype(&OSSL_LIB_CTX_free)> context_{
      OSSL_LIB_CTX_new(), OSSL_LIB_CTX_free};
  OSSL_LIB_CTX* previous_{};
};

}  // namespace simplematch::matching::test_support
