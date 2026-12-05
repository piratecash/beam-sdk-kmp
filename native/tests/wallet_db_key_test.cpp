#include "wallet_db_key.h"
#include "sqlite/sqlite3.h"

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

#ifndef _WIN32
#include <unistd.h>
#endif

namespace {

namespace fs = std::filesystem;
using beam::sdk::WalletDbKey;

void require(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

std::vector<std::uint8_t> key(std::uint8_t seed) {
    std::vector<std::uint8_t> bytes(32);
    for (std::size_t index = 0; index < bytes.size(); ++index) bytes[index] = static_cast<std::uint8_t>(seed + index);
    return bytes;
}

std::string utf8(const fs::path& path) { return path.u8string(); }

class TempDirectory {
public:
    explicit TempDirectory(const std::string& name) {
        path_ = fs::temp_directory_path() /
            fs::u8path("beam-wallet-db-key-" + std::to_string(std::random_device()()) + "-" + name);
        fs::create_directories(path_);
    }
    ~TempDirectory() {
        std::error_code ignored;
        fs::permissions(path_, fs::perms::owner_all, fs::perm_options::add, ignored);
        fs::remove_all(path_, ignored);
    }
    std::string wallet() const { return utf8(path_ / "wallet.db"); }
    const fs::path& path() const { return path_; }

private:
    fs::path path_;
};

// Returns the SQLite result of reading the schema with the given key.
int openWith(const std::string& path, const beam::SecString& secret, long long* rows = nullptr) {
    sqlite3* database = nullptr;
    int result = sqlite3_open_v2(path.c_str(), &database, SQLITE_OPEN_READWRITE, nullptr);
    if (result == SQLITE_OK) result = sqlite3_key(database, secret.data(), static_cast<int>(secret.size()));
    if (result == SQLITE_OK) result = sqlite3_exec(database, "SELECT count(*) FROM sqlite_master;", nullptr, nullptr, nullptr);
    if (result == SQLITE_OK && rows != nullptr) {
        result = sqlite3_exec(
            database,
            "SELECT sum(value) FROM items;",
            [](void* out, int, char** values, char**) {
                *static_cast<long long*>(out) = values[0] ? std::atoll(values[0]) : -1;
                return 0;
            },
            rows,
            nullptr);
    }
    sqlite3_close_v2(database);
    return result;
}

void createDatabase(const std::string& path, const beam::SecString& secret) {
    sqlite3* database = nullptr;
    require(sqlite3_open_v2(path.c_str(), &database, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr) == SQLITE_OK,
        "create: open");
    require(sqlite3_key(database, secret.data(), static_cast<int>(secret.size())) == SQLITE_OK, "create: key");
    require(sqlite3_exec(database,
        "CREATE TABLE items(value INTEGER);"
        "WITH RECURSIVE n(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM n WHERE v < 500) "
        "INSERT INTO items SELECT v FROM n;",
        nullptr, nullptr, nullptr) == SQLITE_OK, "create: rows");
    sqlite3_close_v2(database);
}

std::vector<char> bytes(const std::string& path) {
    std::ifstream input(fs::u8path(path), std::ios::binary);
    return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

void writeFile(const fs::path& path, const std::string& content) {
    std::ofstream(path, std::ios::binary) << content;
}

bool hasStaging(const fs::path& directory) {
    for (const auto& entry : fs::directory_iterator(directory)) {
        const auto name = entry.path().filename().u8string();
        if (name.rfind("wallet.db.rawkey-", 0) == 0) return true;
    }
    return false;
}

constexpr long long kRowsSum = 500LL * 501 / 2;

// The setting is process-wide, so a fresh connection reports what the migration enabled.
bool memorySecurityOn() {
    sqlite3* probe = nullptr;
    require(sqlite3_open(":memory:", &probe) == SQLITE_OK, "memory probe: open");
    int state = 0;
    sqlite3_exec(probe, "PRAGMA cipher_memory_security;",
        [](void* out, int, char** values, char**) {
            *static_cast<int*>(out) = values[0] ? std::atoi(values[0]) : 0;
            return 0;
        },
        &state, nullptr);
    sqlite3_close(probe);
    return state == 1;
}

void prepareWalletDb_legacyWallet_migratesToRawKey() {
    TempDirectory directory("o'brien-кошелёк");
    const auto wallet = directory.wallet();
    createDatabase(wallet, beam::sdk::legacyPassword(key(1)));
    fs::permissions(fs::u8path(wallet), fs::perms::owner_read | fs::perms::owner_write | fs::perms::group_read |
        fs::perms::others_read, fs::perm_options::replace);

    require(beam::sdk::prepareWalletDb(wallet, key(1)) == WalletDbKey::Raw, "legacy: migrated to raw");
#ifndef _WIN32
    require(fs::status(fs::u8path(wallet)).permissions() == (fs::perms::owner_read | fs::perms::owner_write),
        "legacy: owner-only");
#endif
    long long rows = 0;
    require(openWith(wallet, beam::sdk::rawKeyLiteral(key(1)), &rows) == SQLITE_OK, "legacy: raw key opens");
    require(rows == kRowsSum, "legacy: rows kept");
    require(openWith(wallet, beam::sdk::legacyPassword(key(1))) == SQLITE_NOTADB, "legacy: old password rejected");
    require(!hasStaging(directory.path()), "legacy: no staging left");
    require(memorySecurityOn(), "legacy: memory security enabled");
}

// Written by the v0.3.2 desktop native (SQLCipher 4.2.0); the Kotlin fixture test documents its key.
void prepareWalletDb_sqlcipher42Fixture_migratesToRawKey() {
    TempDirectory directory("fixture");
    const auto wallet = directory.wallet();
    fs::copy_file(fs::u8path(BEAM_WALLET_FIXTURE_DB), fs::u8path(wallet));
    std::vector<std::uint8_t> fixtureKey(32);
    for (std::size_t index = 0; index < fixtureKey.size(); ++index) {
        fixtureKey[index] = static_cast<std::uint8_t>(0x11 * (index % 15 + 1));
    }
    require(openWith(wallet, beam::sdk::legacyPassword(fixtureKey)) == SQLITE_OK, "fixture: legacy password opens it");

    require(beam::sdk::prepareWalletDb(wallet, fixtureKey) == WalletDbKey::Raw, "fixture: migrated to raw");
    require(openWith(wallet, beam::sdk::rawKeyLiteral(fixtureKey)) == SQLITE_OK, "fixture: raw key opens");
    require(openWith(wallet, beam::sdk::legacyPassword(fixtureKey)) == SQLITE_NOTADB, "fixture: old password rejected");
}

void prepareWalletDb_rawWallet_leavesFileUntouched() {
    TempDirectory directory("raw");
    const auto wallet = directory.wallet();
    createDatabase(wallet, beam::sdk::rawKeyLiteral(key(2)));
    const auto before = bytes(wallet);

    require(beam::sdk::prepareWalletDb(wallet, key(2)) == WalletDbKey::Raw, "raw: stays raw");
    require(bytes(wallet) == before, "raw: file unchanged");
}

void prepareWalletDb_staleStaging_removesOnlyGeneratedNames() {
    TempDirectory directory("stale");
    const auto wallet = directory.wallet();
    createDatabase(wallet, beam::sdk::legacyPassword(key(3)));
    writeFile(directory.path() / "wallet.db.rawkey-0123456789abcdef", "stale");
    writeFile(directory.path() / "wallet.db.rawkey-0123456789abcdef-journal", "stale");
    writeFile(directory.path() / "wallet.db.rawkey-0123456789abcdef.bak", "backup");
    writeFile(directory.path() / "wallet.db.rawkey-backup", "backup");

    require(beam::sdk::prepareWalletDb(wallet, key(3)) == WalletDbKey::Raw, "stale: migrated");
    require(!fs::exists(directory.path() / "wallet.db.rawkey-0123456789abcdef"), "stale: copy removed");
    require(!fs::exists(directory.path() / "wallet.db.rawkey-0123456789abcdef-journal"), "stale: journal removed");
    require(fs::exists(directory.path() / "wallet.db.rawkey-0123456789abcdef.bak"), "stale: .bak kept");
    require(fs::exists(directory.path() / "wallet.db.rawkey-backup"), "stale: backup kept");
}

#ifndef _WIN32
// Windows ignores read-only directories; POSIX permissions stop SQLite from creating the copy.
void prepareWalletDb_exportFails_keepsLegacyWallet() {
    if (::geteuid() == 0) return;  // root writes into a read-only directory
    TempDirectory directory("readonly");
    const auto wallet = directory.wallet();
    createDatabase(wallet, beam::sdk::legacyPassword(key(4)));
    const auto before = bytes(wallet);
    fs::permissions(directory.path(), fs::perms::owner_write | fs::perms::group_write | fs::perms::others_write,
        fs::perm_options::remove);

    const auto result = beam::sdk::prepareWalletDb(wallet, key(4));
    fs::permissions(directory.path(), fs::perms::owner_all, fs::perm_options::add);
    require(result == WalletDbKey::Legacy, "readonly: stays legacy");
    require(bytes(wallet) == before, "readonly: file unchanged");
    require(openWith(wallet, beam::sdk::legacyPassword(key(4))) == SQLITE_OK, "readonly: legacy still opens");
    require(!hasStaging(directory.path()), "readonly: no staging left");
}
#endif

#ifndef _WIN32
void prepareWalletDb_unlistableDirectory_skipsMigration() {
    if (::geteuid() == 0) return;  // root lists any directory
    TempDirectory directory("unlistable");
    const auto wallet = directory.wallet();
    createDatabase(wallet, beam::sdk::legacyPassword(key(12)));
    const auto before = bytes(wallet);
    fs::permissions(directory.path(), fs::perms::owner_read, fs::perm_options::remove);

    const auto result = beam::sdk::prepareWalletDb(wallet, key(12));
    fs::permissions(directory.path(), fs::perms::owner_all, fs::perm_options::add);
    require(result == WalletDbKey::Legacy, "unlistable: stays legacy");
    require(bytes(wallet) == before, "unlistable: file unchanged");
    require(!hasStaging(directory.path()), "unlistable: no copy");
}
#endif

void prepareWalletDb_wrongKey_keepsLegacyRouteAndFile() {
    TempDirectory directory("wrong");
    const auto wallet = directory.wallet();
    createDatabase(wallet, beam::sdk::legacyPassword(key(5)));
    const auto before = bytes(wallet);

    require(beam::sdk::prepareWalletDb(wallet, key(6)) == WalletDbKey::Legacy, "wrong: legacy route");
    require(bytes(wallet) == before, "wrong: file unchanged");
    require(!hasStaging(directory.path()), "wrong: no staging");
}

void prepareWalletDb_privateCompanion_doesNotMigrateLegacyPair() {
    TempDirectory legacyPair("private-legacy");
    const auto wallet = legacyPair.wallet();
    createDatabase(wallet, beam::sdk::legacyPassword(key(7)));
    writeFile(legacyPair.path() / "wallet.db.private", "companion");
    const auto before = bytes(wallet);
    require(beam::sdk::prepareWalletDb(wallet, key(7)) == WalletDbKey::Legacy, "private: legacy pair kept");
    require(bytes(wallet) == before, "private: file unchanged");
    require(!hasStaging(legacyPair.path()), "private: no staging");

#ifndef _WIN32
    TempDirectory danglingLink("private-dangling");
    createDatabase(danglingLink.wallet(), beam::sdk::legacyPassword(key(7)));
    fs::create_symlink(danglingLink.path() / "unmounted" / "wallet.db.private", danglingLink.path() / "wallet.db.private");
    require(beam::sdk::prepareWalletDb(danglingLink.wallet(), key(7)) == WalletDbKey::Legacy, "private: dangling link kept");
#endif

    TempDirectory rawMain("private-raw");
    createDatabase(rawMain.wallet(), beam::sdk::rawKeyLiteral(key(8)));
    writeFile(rawMain.path() / "wallet.db.private", "stray");
    require(beam::sdk::prepareWalletDb(rawMain.wallet(), key(8)) == WalletDbKey::Raw, "private: raw main stays raw");
}

void prepareWalletDb_linkedWallet_staysLegacy() {
    TempDirectory directory("linked");
    const auto target = directory.path() / "target.db";
    createDatabase(utf8(target), beam::sdk::legacyPassword(key(10)));

#ifndef _WIN32  // symlinks need a privilege on Windows
    const auto before = bytes(utf8(target));
    fs::create_symlink(target, fs::u8path(directory.wallet()));
    require(beam::sdk::prepareWalletDb(directory.wallet(), key(10)) == WalletDbKey::Legacy, "linked: symlink kept");
    require(fs::is_symlink(fs::u8path(directory.wallet())), "linked: link kept");
    require(bytes(utf8(target)) == before, "linked: target unchanged");
#endif

    TempDirectory hardLinked("hard-linked");
    const auto original = hardLinked.path() / "original.db";
    createDatabase(utf8(original), beam::sdk::legacyPassword(key(10)));
    const auto originalBefore = bytes(utf8(original));
    fs::create_hard_link(original, fs::u8path(hardLinked.wallet()));
    require(beam::sdk::prepareWalletDb(hardLinked.wallet(), key(10)) == WalletDbKey::Legacy, "linked: hard link kept");
    require(bytes(utf8(original)) == originalBefore, "linked: hard-linked file unchanged");
}

void prepareWalletDb_undeletableStaleCopy_skipsMigration() {
    TempDirectory directory("undeletable");
    const auto wallet = directory.wallet();
    createDatabase(wallet, beam::sdk::legacyPassword(key(11)));
    const auto stale = directory.path() / "wallet.db.rawkey-0123456789abcdef";
    fs::create_directory(stale);
    writeFile(stale / "keep", "x");

    require(beam::sdk::prepareWalletDb(wallet, key(11)) == WalletDbKey::Legacy, "undeletable: stays legacy");
    std::size_t entries = 0;
    for (const auto& entry : fs::directory_iterator(directory.path())) entries += entry.path() != stale;
    require(entries == 1, "undeletable: no new copy");
}

void prepareWalletDb_missingFile_createsNothing() {
    TempDirectory directory("missing");
    require(beam::sdk::prepareWalletDb(directory.wallet(), key(9)) == WalletDbKey::Raw, "missing: raw");
    require(fs::is_empty(directory.path()), "missing: nothing created");
}

void rawKeyLiteral_wrongSize_throwsInvalidArgument() {
    try {
        beam::sdk::rawKeyLiteral(std::vector<std::uint8_t>(31));
    } catch (const std::invalid_argument&) {
        return;
    }
    throw std::runtime_error("rawKeyLiteral accepted a 31-byte key");
}

}  // namespace

int main() {
    try {
        // First: the memory-security check must see what the migration itself enabled.
        prepareWalletDb_legacyWallet_migratesToRawKey();
        prepareWalletDb_sqlcipher42Fixture_migratesToRawKey();
        prepareWalletDb_rawWallet_leavesFileUntouched();
        prepareWalletDb_staleStaging_removesOnlyGeneratedNames();
#ifndef _WIN32
        prepareWalletDb_exportFails_keepsLegacyWallet();
#endif
#ifndef _WIN32
        prepareWalletDb_unlistableDirectory_skipsMigration();
#endif
        prepareWalletDb_wrongKey_keepsLegacyRouteAndFile();
        prepareWalletDb_privateCompanion_doesNotMigrateLegacyPair();
        prepareWalletDb_linkedWallet_staysLegacy();
        prepareWalletDb_undeletableStaleCopy_skipsMigration();
        prepareWalletDb_missingFile_createsNothing();
        rawKeyLiteral_wrongSize_throwsInvalidArgument();
    } catch (const std::exception& error) {
        std::cerr << "wallet_db_key test failed: " << error.what() << '\n';
        return 1;
    }
    std::cout << "wallet_db_key tests passed\n";
    return 0;
}
