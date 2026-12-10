package at.rocworks.genai.decision

import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.http.HttpServerOptions
import io.vertx.core.json.JsonObject
import io.vertx.core.net.SelfSignedCertificate
import org.junit.Assert.*
import org.junit.Test
import java.io.File
import java.security.KeyStore
import java.security.cert.CertificateFactory
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicInteger
import javax.net.ssl.SSLHandshakeException

class OpenRouterDecisionProviderTlsTest {
    @Test
    fun verifiesCertificateTrustAndHostnameBeforeSendingRequests() {
        val vertx = Vertx.vertx()
        val localhostCert = SelfSignedCertificate.create("localhost")
        val mismatchedCert = SelfSignedCertificate.create("different-host.test")
        val trustStore = File.createTempFile("decision-client-trust", ".p12")
        val previousPath = System.getProperty("javax.net.ssl.trustStore")
        val previousPassword = System.getProperty("javax.net.ssl.trustStorePassword")
        val previousType = System.getProperty("javax.net.ssl.trustStoreType")
        try {
            val requests = AtomicInteger()
            fun listen(cert: SelfSignedCertificate) = vertx.createHttpServer(HttpServerOptions()
                .setSsl(true).setKeyCertOptions(cert.keyCertOptions())).requestHandler { request ->
                requests.incrementAndGet()
                request.response().putHeader("Content-Type", "application/json").end("{\"ok\":true}")
            }.listen(0, "127.0.0.1").awaitTest().actualPort()
            fun decide(port: Int): JsonObject {
                val provider = OpenRouterDecisionProvider(vertx, "test-key", "https://localhost:$port")
                try {
                    return provider.decide("test-model", JsonObject(), JsonObject(), 4).get(5, SECONDS)
                } finally {
                    provider.close()
                }
            }
            fun assertHandshakeRejected(port: Int) {
                val failure = assertThrows(ExecutionException::class.java) { decide(port) }
                assertTrue(failure.toString(), generateSequence(failure as Throwable?) { it.cause }.any { it is SSLHandshakeException })
            }
            val validHost = listen(localhostCert)
            val wrongHost = listen(mismatchedCert)
            assertHandshakeRejected(validHost)
            assertEquals(0, requests.get())

            val factory = CertificateFactory.getInstance("X.509")
            val password = "test-password".toCharArray()
            KeyStore.getInstance("PKCS12").apply {
                load(null, null)
                listOf(localhostCert, mismatchedCert).forEachIndexed { index, cert ->
                    File(cert.certificatePath()).inputStream().use { setCertificateEntry("test-$index", factory.generateCertificate(it)) }
                }
                trustStore.outputStream().use { store(it, password) }
            }
            System.setProperty("javax.net.ssl.trustStore", trustStore.absolutePath)
            System.setProperty("javax.net.ssl.trustStorePassword", String(password))
            System.setProperty("javax.net.ssl.trustStoreType", "PKCS12")
            assertTrue(decide(validHost).getBoolean("ok"))
            assertHandshakeRejected(wrongHost)
            assertEquals(1, requests.get())
        } finally {
            restore("javax.net.ssl.trustStore", previousPath)
            restore("javax.net.ssl.trustStorePassword", previousPassword)
            restore("javax.net.ssl.trustStoreType", previousType)
            try { vertx.close().awaitTest() } finally {
                localhostCert.delete()
                mismatchedCert.delete()
                trustStore.delete()
            }
        }
    }

    private fun restore(key: String, value: String?) {
        if (value == null) System.clearProperty(key) else System.setProperty(key, value)
    }

    private fun <T> Future<T>.awaitTest(): T = toCompletionStage().toCompletableFuture().get(5, SECONDS)
}
