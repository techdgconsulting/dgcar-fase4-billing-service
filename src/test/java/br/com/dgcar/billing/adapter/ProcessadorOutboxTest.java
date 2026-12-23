package br.com.dgcar.billing.adapter;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ProcessadorOutboxTest {
    @Test void aplicaRetentativaLimitadaEReiniciaAposSucesso() throws Exception {
        var erros = new ArrayList<Exception>();
        var ciclo = new AtomicInteger();
        var processador = new ProcessadorOutbox(() -> {
            int tentativa = ciclo.getAndIncrement();
            if (tentativa < 5 || tentativa == 6) throw new IOException("broker indisponível");
            return tentativa == 5;
        }, erros::add, 7, 10, 35);

        assertEquals(List.of(10L, 20L, 35L, 35L, 35L, 0L, 10L, 7L),
            List.of(processador.executarCiclo(), processador.executarCiclo(), processador.executarCiclo(),
                processador.executarCiclo(), processador.executarCiclo(), processador.executarCiclo(),
                processador.executarCiclo(), processador.executarCiclo()));
        assertEquals(6, erros.size());
        assertTrue(erros.stream().allMatch(e -> e instanceof IOException));
    }

    @Test void interrompePublicacaoEPreservaEstadoDeInterrupcao() throws Exception {
        var interrompido = new AtomicBoolean();
        var registrado = new AtomicBoolean();
        var processador = new ProcessadorOutbox(() -> { throw new InterruptedException("parada"); },
            e -> registrado.set(true), 1, 1, 2);
        var thread = new Thread(() -> {
            assertThrows(InterruptedException.class, processador::executarCiclo);
            interrompido.set(Thread.currentThread().isInterrupted());
        });
        thread.start(); thread.join(5000);
        assertFalse(thread.isAlive()); assertTrue(interrompido.get()); assertFalse(registrado.get());
    }

    @Test void encerraThreadQueAguardaProximoCiclo() throws Exception {
        var iniciou = new CountDownLatch(1);
        var processador = new ProcessadorOutbox(() -> { iniciou.countDown(); return false; },
            e -> fail("Falha inesperada", e), 60000, 1, 2);
        var thread = new Thread(processador);
        thread.start();
        try {
            assertTrue(iniciou.await(5, TimeUnit.SECONDS));
            thread.interrupt(); thread.join(5000);
            assertFalse(thread.isAlive()); assertTrue(thread.isInterrupted());
        } finally { thread.interrupt(); }
    }

    @Test void validaIntervalosEColaboradores() {
        assertThrows(IllegalArgumentException.class, () -> new ProcessadorOutbox(() -> false, e -> {}, 0, 1, 2));
        assertThrows(IllegalArgumentException.class, () -> new ProcessadorOutbox(() -> false, e -> {}, 1, 0, 2));
        assertThrows(IllegalArgumentException.class, () -> new ProcessadorOutbox(() -> false, e -> {}, 1, 2, 1));
        assertThrows(NullPointerException.class, () -> new ProcessadorOutbox(null, e -> {}, 1, 1, 1));
        assertThrows(NullPointerException.class, () -> new ProcessadorOutbox(() -> false, null, 1, 1, 1));
    }
}

