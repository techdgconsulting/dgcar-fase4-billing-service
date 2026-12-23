package br.com.dgcar.billing;

import com.rabbitmq.client.ConnectionFactory;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;

final class HealthServer implements AutoCloseable {
    @FunctionalInterface interface Check { boolean test() throws Exception; }
    private final HttpServer server;
    private final ExecutorService executor;
    private HealthServer(HttpServer server, ExecutorService executor) { this.server = server; this.executor = executor; }

    static HealthServer start(int port, BooleanSupplier workers, DataSource db, ConnectionFactory rabbit) throws IOException {
        Objects.requireNonNull(db); Objects.requireNonNull(rabbit);
        return start(port, workers, () -> { try (var c = db.getConnection()) { return c.isValid(2); } }, () -> {
            try (var connection = rabbit.newConnection(); var channel = connection.createChannel()) {
                channel.exchangeDeclarePassive(br.com.dgcar.billing.adapter.ConsumidorSolicitacaoRabbit.EXCHANGE);
                channel.queueDeclarePassive(br.com.dgcar.billing.adapter.ConsumidorSolicitacaoRabbit.FILA);
                channel.queueDeclarePassive(br.com.dgcar.billing.adapter.ConsumidorSolicitacaoRabbit.FALHAS);
                channel.queueDeclarePassive(br.com.dgcar.billing.adapter.ConsumidorCobrancaRabbit.FILA);
                channel.queueDeclarePassive(br.com.dgcar.billing.adapter.ConsumidorCobrancaRabbit.FALHAS);
                channel.queueDeclarePassive(br.com.dgcar.billing.adapter.PagamentoRabbit.QUEUE);
                channel.queueDeclarePassive(br.com.dgcar.billing.adapter.PagamentoRabbit.FAILURES);
                channel.exchangeDeclarePassive(br.com.dgcar.billing.adapter.PagamentoRabbit.EVENTS);
                return true;
            }
        });
    }

    static HealthServer start(int port, BooleanSupplier workers, Check db, Check rabbit) throws IOException {
        Objects.requireNonNull(workers); Objects.requireNonNull(db); Objects.requireNonNull(rabbit);
        if (port < 0 || port > 65535) throw new IllegalArgumentException("Porta inválida");
        var server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 8);
        var executor = Executors.newFixedThreadPool(4);
        server.setExecutor(executor);
        server.createContext("/live", ex -> respond(ex, "/live", workers::getAsBoolean));
        server.createContext("/ready", ex -> respond(ex, "/ready", () -> workers.getAsBoolean() && db.test() && rabbit.test()));
        server.start();
        return new HealthServer(server, executor);
    }

    int port() { return server.getAddress().getPort(); }
    private static void respond(HttpExchange ex, String path, Check check) throws IOException {
        try (ex) {
            if (!path.equals(ex.getRequestURI().getPath())) { ex.sendResponseHeaders(404, -1); return; }
            if (!"GET".equals(ex.getRequestMethod())) { ex.sendResponseHeaders(405, -1); return; }
            boolean ok;
            try { ok = check.test(); } catch (Exception e) { ok = false; }
            byte[] body = (ok ? "ok\n" : "indisponivel\n").getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
            ex.sendResponseHeaders(ok ? 200 : 503, body.length);
            ex.getResponseBody().write(body);
        }
    }
    @Override public void close() { server.stop(0); executor.shutdownNow(); }
}
