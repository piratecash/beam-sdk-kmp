#pragma once

#include "wallet/core/secstring.h"

#include <cstdint>
#include <string>
#include <vector>

namespace beam::sdk {

enum class WalletDbKey { Raw, Legacy };

// SQLCipher raw-key literal x'<hex>': skips the password KDF, the key is already 32 random bytes.
beam::SecString rawKeyLiteral(const std::vector<std::uint8_t>& key);
// Password used by SDK 0.3.x; SQLCipher stretches it with PBKDF2 on every open.
beam::SecString legacyPassword(const std::vector<std::uint8_t>& key);

// Picks the credential for an existing wallet and moves a legacy-keyed file to the raw key once.
WalletDbKey prepareWalletDb(const std::string& path, const std::vector<std::uint8_t>& key);

}  // namespace beam::sdk
