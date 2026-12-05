package cash.p.beam

import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.deleteIfExists
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout

class NativeWalletSmokeTest {
    @Test
    fun encryptedWallet_createReopenRejectWrongKeyAndEnforceExclusiveOwner() = runBlocking {
        val directory = Files.createTempDirectory("beam-sdk-wallet-smoke-")
        val walletDirectory = directory.resolve("кошелёк-🚀")
        val seed = ByteArray(64) { index -> (index + 1).toByte() }
        val key = ByteArray(32) { index -> (0xa0 + index).toByte() }
        val config = BeamSdkConfig(BeamNetwork.Testnet, walletDirectory.toString(), BeamLogLevel.None)

        try {
            withTimeout(30_000) {
                BeamWalletFactory().createNew(config, seed, key).useSession {
                    val address = it.receiveAddress(BeamAddressType.PublicOffline)
                    assertEquals(BeamAddressType.PublicOffline, address.type)
                    assertEquals(BeamNetwork.Testnet, address.network)
                    check(address.token.isNotBlank())
                    assertNull(address.sbbsAddress)
                    val regular = it.receiveAddress(BeamAddressType.Regular)
                    assertEquals(BeamAddressType.Regular, regular.type)
                    assertEquals(BeamAddressType.Regular, BeamTokenParser.parse(regular.token).type)
                    val sbbsAddress = assertNotNull(regular.sbbsAddress)
                    assertEquals(BeamAddressType.Regular, BeamTokenParser.parse(sbbsAddress).type)
                    assertEquals(sbbsAddress, it.receiveAddress(BeamAddressType.Regular).sbbsAddress)
                    assertFailsWith<BeamFailure.Validation> {
                        BeamWalletFactory().openExisting(config, key)
                    }
                    assertFailsWith<BeamFailure.Validation> {
                        BeamWalletFactory().createNew(
                            config.copy(storagePath = directory.resolve("same-owner").toString()),
                            seed,
                            key,
                        )
                    }
                }
            }

            val createdSalt = walletDirectory.walletSalt()
            assertFailsWith<BeamFailure.Storage> {
                BeamWalletFactory().openExisting(config, ByteArray(32) { 7 })
            }

            withTimeout(30_000) {
                BeamWalletFactory().openExisting(config, key).useSession { }
            }
            // A legacy-keyed new wallet would be migrated by this reopen and get a new salt.
            assertContentEquals(createdSalt, walletDirectory.walletSalt())

            val restoreConfig = config.copy(storagePath = directory.resolve("restore-height").toString())
            withTimeout(30_000) {
                BeamWalletFactory().restore(
                    restoreConfig,
                    seed,
                    key,
                    RestoreSource.Height(123),
                ).useSession { }
                BeamWalletFactory().openExisting(restoreConfig, key).useSession { }
            }
        } finally {
            seed.fill(0)
            key.fill(0)
            directory.deleteRecursively()
        }
    }

    /**
     * The fixture was created by the published v0.3.2 desktop native (SQLCipher 4.2.0) with
     * `createNew(Testnet, seed = 0x40 + i, key below)` and one `receiveAddress(Regular)` call.
     */
    @Test
    fun openExisting_walletWrittenBySqlcipher4_2_migratesKeepingOwnerAndStoredAddressAndRejectsWrongKey() = runBlocking {
        val directory = Files.createTempDirectory("beam-sdk-wallet-fixture-")
        val walletDirectory = directory.resolve("wallet")
        val config = BeamSdkConfig(BeamNetwork.Testnet, walletDirectory.toString(), BeamLogLevel.None)
        val key = ByteArray(32) { index -> (0x11 * (index % 15 + 1)).toByte() }
        val fixtureSeed = ByteArray(64) { index -> (0x40 + index).toByte() }
        val otherSeed = ByteArray(64) { index -> (0x41 + index).toByte() }
        try {
            Files.createDirectories(walletDirectory)
            checkNotNull(javaClass.getResourceAsStream("/wallet_sqlcipher_4_2_0.db")).use {
                Files.copy(it, walletDirectory.resolve("wallet.db"))
            }

            assertFailsWith<BeamFailure.Storage> {
                BeamWalletFactory().openExisting(config, ByteArray(32) { 7 })
            }

            withTimeout(30_000) {
                BeamWalletFactory().openExisting(config, key).useSession {
                    val regular = it.receiveAddress(BeamAddressType.Regular)
                    assertEquals(FIXTURE_REGULAR_TOKEN, regular.token)
                    assertEquals(FIXTURE_SBBS_ADDRESS, regular.sbbsAddress)

                    // The owner registry keys on the master key decrypted from the fixture, so only
                    // the generation seed collides with it.
                    val sameSeed = config.copy(storagePath = directory.resolve("same-seed").toString())
                    assertFailsWith<BeamFailure.Validation> {
                        BeamWalletFactory().createNew(sameSeed, fixtureSeed, key).close()
                    }
                    val otherOwner = config.copy(storagePath = directory.resolve("other-seed").toString())
                    BeamWalletFactory().createNew(otherOwner, otherSeed, key).useSession { }
                }
            }

            // The export to the raw key writes a fresh salt; staying on the legacy password would keep the old one.
            val fixtureSalt = checkNotNull(javaClass.getResourceAsStream("/wallet_sqlcipher_4_2_0.db")).use {
                it.readNBytes(SALT_SIZE)
            }
            val migratedSalt = walletDirectory.walletSalt()
            assertFalse(fixtureSalt.contentEquals(migratedSalt))
            Files.list(walletDirectory).use { files ->
                assertTrue(files.noneMatch { it.fileName.toString().startsWith("wallet.db.rawkey-") })
            }
            assertFailsWith<BeamFailure.Storage> {
                BeamWalletFactory().openExisting(config, ByteArray(32) { 7 })
            }
            withTimeout(30_000) {
                BeamWalletFactory().openExisting(config, key).useSession {
                    assertEquals(FIXTURE_SBBS_ADDRESS, it.receiveAddress(BeamAddressType.Regular).sbbsAddress)
                }
            }
            assertContentEquals(migratedSalt, walletDirectory.walletSalt())
        } finally {
            key.fill(0)
            fixtureSeed.fill(0)
            otherSeed.fill(0)
            directory.deleteRecursively()
        }
    }
}

private const val FIXTURE_REGULAR_TOKEN =
    "4Mcw2JMqjziHTJbfZu4u65rrkmJEFTdkSu48j9QGBinABEnAwyfPTEHC6BguWKhhMJguGMvBVSRT1qjzA59p7gLKkKdMjt" +
        "vhMzzKY2KTgK4jdU1whd59bXLm429mMERgWAV7W"
private const val FIXTURE_SBBS_ADDRESS = "3596691043505505f59f83db8e3ac2190d82c06773d06f31ad5d6bd35fc757a8262"

private const val SALT_SIZE = 16

private fun Path.walletSalt(): ByteArray =
    Files.newInputStream(resolve("wallet.db")).use { it.readNBytes(SALT_SIZE) }

private suspend fun <T> BeamWalletSession.useSession(block: suspend (BeamWalletSession) -> T): T =
    try {
        block(this)
    } finally {
        close()
    }

private fun Path.deleteRecursively() {
    Files.walk(this).use { paths ->
        paths.sorted(Comparator.reverseOrder()).forEach(Path::deleteIfExists)
    }
}
