package br.com.dgcar.billing;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class HealthServerTest {
    @Test void separaVidaEProntidao() throws Exception {
        var workers = new AtomicBoolean(true); var db = new AtomicBoolean(true); var rabbit = new AtomicBoolean(true);
        try (var health = HealthServer.start(0, workers::get, db::get, rabbit::get)) {
            assertEquals(200, status(health, "/live")); assertEquals(200, status(health, "/ready"));
            db.set(false); assertEquals(200, status(health, "/live")); assertEquals(503, status(health, "/ready"));
            db.set(true); rabbit.set(false); assertEquals(503, status(health, "/ready"));
            rabbit.set(true); assertEquals(200, status(health, "/ready"));
            workers.set(false); assertEquals(503, status(health, "/live")); assertEquals(503, status(health, "/ready"));
            assertEquals(404, status(health, "/live/extra"));
        }
    }
    @Test void naoExibeDetalhesDaExcecao() throws Exception {
        try (var health = HealthServer.start(0, () -> true, () -> { throw new IllegalStateException("segredo"); }, () -> true)) {
            var response = request(health, "/ready");
            assertEquals(503, response.statusCode()); assertEquals("indisponivel\n", response.body());
        }
    }
    private static int status(HealthServer server, String path) throws Exception { return request(server, path).statusCode(); }
    private static HttpResponse<String> request(HealthServer server, String path) throws Exception {
        return HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + path)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }
}
