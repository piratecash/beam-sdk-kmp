#include "wallet_db_key.h"

#include "sqlite/sqlite3.h"
#include "utility/logger.h"

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <random>
#include <stdexcept>
#include <system_error>

#ifndef _WIN32
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace beam::sdk {
namespace {

constexpr std::size_t kKeySize = 32;
constexpr std::size_t kStagingIdSize = 16;
constexpr int kBusyTimeoutMs = 5000;  // Core's WalletDB::BusyTimeoutMs
constexpr const char* kStagingInfix = ".rawkey-";
constexpr const char* kJournalSuffix = "-journal";

std::filesystem::path fsPath(const std::string& utf8) {
    return std::filesystem::u8path(utf8);
}

std::string base64Url(const std::vector<std::uint8_t>& bytes) {
    static constexpr char alphabet[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    std::string output;
    output.reserve((bytes.size() * 4 + 2) / 3);
    std::uint32_t accumulator = 0;
    int bits = 0;
    for (std::uint8_t value : bytes) {
        accumulator = (accumulator << 8U) | value;
        bits += 8;
        while (bits >= 6) {
            bits -= 6;
            output.push_back(alphabet[(accumulator >> bits) & 0x3fU]);
        }
    }
    if (bits > 0) {
        output.push_back(alphabet[(accumulator << (6 - bits)) & 0x3fU]);
    }
    return output;
}

bool isHex(char value) {
    return (value >= '0' && value <= '9') || (value >= 'a' && value <= 'f');
}

std::string randomStagingId() {
    static constexpr char digits[] = "0123456789abcdef";
    std::random_device random;
    std::string id;
    while (id.size() < kStagingIdSize) {
        auto value = random();
        for (int nibble = 0; nibble < 8 && id.size() < kStagingIdSize; ++nibble, value >>= 4U) {
            id.push_back(digits[value & 0xfU]);
        }
    }
    return id;
}

// Only names this code generates: "<wallet>.rawkey-<16 hex>" and its "-journal".
bool isStagingName(const std::string& name, const std::string& prefix) {
    if (name.compare(0, prefix.size(), prefix) != 0) return false;
    auto id = name.substr(prefix.size());
    const std::string journal(kJournalSuffix);
    if (id.size() == kStagingIdSize + journal.size() && id.compare(kStagingIdSize, std::string::npos, journal) == 0) {
        id.resize(kStagingIdSize);
    }
    return id.size() == kStagingIdSize && std::all_of(id.begin(), id.end(), isHex);
}

void removeFile(const std::string& path) {
    std::error_code ignored;
    std::filesystem::remove(fsPath(path), ignored);
}

void removeStaleStaging(const std::string& path) {
    const auto wallet = fsPath(path);
    const auto prefix = wallet.filename().u8string() + kStagingInfix;
    std::error_code error;
    std::filesystem::directory_iterator entries(wallet.parent_path(), error);
    if (error) throw std::system_error(error, "Beam WalletDB directory");
    for (const auto& entry : entries) {
        // A copy that cannot be removed stops the migration, so retries cannot pile up copies.
        std::error_code removal;
        if (isStagingName(entry.path().filename().u8string(), prefix) && !std::filesystem::remove(entry.path(), removal)) {
            throw std::system_error(removal, "Beam WalletDB stale copy");
        }
    }
}

// The copy replaces the wallet, so it must not be readable by anyone the wallet is not: SQLite would create it
// with its default mode. An empty file is a new database to SQLite, and its journal inherits this file's mode.
// Windows: the copy inherits the directory's DACL, as the wallet did when the SDK created it.
#ifdef _WIN32
void createEmptyCopy(const std::string&, const std::string& staging) {
    std::ofstream file(fsPath(staging), std::ios::binary | std::ios::trunc);
    if (!file) throw std::runtime_error("Beam WalletDB copy cannot be created");
}
#else
// Owner-only, whatever the wallet's mode, group or ACL was: copying those can widen access, never narrow it.
void createEmptyCopy(const std::string& path, const std::string& staging) {
    struct stat wallet {};
    if (::stat(path.c_str(), &wallet) != 0) throw std::system_error(errno, std::generic_category(), "Beam WalletDB");
    const int file = ::open(staging.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, S_IRUSR | S_IWUSR);
    if (file < 0) throw std::system_error(errno, std::generic_category(), "Beam WalletDB copy");
    const bool owned = ::fchown(file, wallet.st_uid, static_cast<gid_t>(-1)) == 0;
    ::close(file);
    if (!owned) throw std::runtime_error("Beam WalletDB copy cannot take the wallet's owner");
}
#endif

class Connection {
public:
    Connection(const std::string& path, int flags) {
        int result = sqlite3_open_v2(path.c_str(), &database_, flags, nullptr);
        // Process-wide and enable-only; must be on before key material or wallet pages reach SQLite.
        if (result == SQLITE_OK) {
            result = sqlite3_exec(database_, "PRAGMA cipher_memory_security = ON;", nullptr, nullptr, nullptr);
        }
        if (result == SQLITE_OK) result = sqlite3_busy_timeout(database_, kBusyTimeoutMs);
        if (result != SQLITE_OK) {
            const std::string message = sqlite3_errstr(result);
            close();
            throw std::runtime_error("Unable to open Beam WalletDB: " + message);
        }
    }

    ~Connection() { close(); }
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;

    // SQLITE_OK or SQLITE_NOTADB (wrong key); any other result is an operational failure.
    int authenticate(const beam::SecString& key) {
        int result = sqlite3_key(database_, key.data(), static_cast<int>(key.size()));
        if (result == SQLITE_OK) {
            result = sqlite3_exec(database_, "SELECT count(*) FROM sqlite_master;", nullptr, nullptr, nullptr);
        }
        if (result != SQLITE_OK && result != SQLITE_NOTADB) fail(result);
        return result;
    }

    void attach(const std::string& path, const beam::SecString& key) {
        sqlite3_stmt* statement = nullptr;
        int result = sqlite3_prepare_v2(database_, "ATTACH DATABASE ?1 AS rawkey KEY ?2;", -1, &statement, nullptr);
        if (result == SQLITE_OK) result = sqlite3_bind_text(statement, 1, path.c_str(), -1, SQLITE_STATIC);
        if (result == SQLITE_OK) {
            result = sqlite3_bind_text(statement, 2, key.data(), static_cast<int>(key.size()), SQLITE_STATIC);
        }
        if (result == SQLITE_OK) result = sqlite3_step(statement);
        sqlite3_finalize(statement);
        if (result != SQLITE_DONE) fail(result);
    }

    void execute(const char* sql) {
        const int result = sqlite3_exec(database_, sql, nullptr, nullptr, nullptr);
        if (result != SQLITE_OK) fail(result);
    }

    void close() {
        if (database_ != nullptr) sqlite3_close_v2(database_);
        database_ = nullptr;
    }

private:
    [[noreturn]] void fail(int result) {
        throw std::runtime_error(std::string("Unable to open Beam WalletDB: ") + sqlite3_errstr(result));
    }

    sqlite3* database_ = nullptr;
};

// The legacy file is only read; the rename is the single switch point, so a crash leaves one valid file.
bool migrate(const std::string& path, Connection& legacy, const beam::SecString& raw) {
    std::string staging;
    try {
        removeStaleStaging(path);
        staging = path + kStagingInfix + randomStagingId();
        createEmptyCopy(path, staging);
        legacy.attach(staging, raw);
        legacy.execute("SELECT sqlcipher_export('rawkey');");
        legacy.execute("DETACH DATABASE rawkey;");
        legacy.close();
        {
            Connection check(staging, SQLITE_OPEN_READWRITE);
            if (check.authenticate(raw) != SQLITE_OK) throw std::runtime_error("Beam WalletDB copy does not open");
        }
        std::filesystem::rename(fsPath(staging), fsPath(path));
        return true;
    } catch (const std::exception& error) {
        legacy.close();
        if (!staging.empty()) {
            removeFile(staging);
            removeFile(staging + kJournalSuffix);
        }
        BEAM_LOG_WARNING() << "Beam WalletDB stays on the legacy key, migration retries on next open: " << error.what();
        return false;
    }
}

}  // namespace

beam::SecString rawKeyLiteral(const std::vector<std::uint8_t>& key) {
    if (key.size() != kKeySize) throw std::invalid_argument("databaseKey must contain exactly 32 bytes");
    static constexpr char digits[] = "0123456789abcdef";
    char text[2 * kKeySize + 3];
    std::size_t size = 0;
    text[size++] = 'x';
    text[size++] = '\'';
    for (std::uint8_t value : key) {
        text[size++] = digits[value >> 4U];
        text[size++] = digits[value & 0xfU];
    }
    text[size++] = '\'';
    beam::SecString literal;
    literal.assign(static_cast<void*>(text), size);
    return literal;
}

beam::SecString legacyPassword(const std::vector<std::uint8_t>& key) {
    auto text = base64Url(key);
    beam::SecString password;
    password.assign(static_cast<void*>(text.data()), text.size());
    return password;
}

// The rename replaces this path only: a link, another hard link or a .private companion (even a dangling link)
// would stay on the legacy key and split the wallet.
static bool replaceableAlone(const std::string& path) {
    std::error_code error;
    if (std::filesystem::symlink_status(fsPath(path + ".private"), error).type() != std::filesystem::file_type::not_found) {
        return false;
    }
    return std::filesystem::is_regular_file(std::filesystem::symlink_status(fsPath(path), error)) &&
        std::filesystem::hard_link_count(fsPath(path), error) == 1;
}

WalletDbKey prepareWalletDb(const std::string& path, const std::vector<std::uint8_t>& key) {
    const auto raw = rawKeyLiteral(key);
    std::error_code error;
    if (!std::filesystem::exists(fsPath(path), error)) return WalletDbKey::Raw;
    if (Connection(path, SQLITE_OPEN_READWRITE).authenticate(raw) == SQLITE_OK) return WalletDbKey::Raw;
    if (!replaceableAlone(path)) return WalletDbKey::Legacy;

    Connection legacy(path, SQLITE_OPEN_READWRITE);
    if (legacy.authenticate(legacyPassword(key)) == SQLITE_NOTADB) return WalletDbKey::Legacy;
    return migrate(path, legacy, raw) ? WalletDbKey::Raw : WalletDbKey::Legacy;
}

}  // namespace beam::sdk
