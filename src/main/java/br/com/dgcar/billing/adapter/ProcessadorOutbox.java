package br.com.dgcar.billing.adapter;

import java.util.Objects;
import java.util.function.Consumer;

/** Executa ciclos de publicação; a aplicação hospedeira é responsável por iniciar e parar a thread. */
public final class ProcessadorOutbox implements Runnable {
    @FunctionalInterface
    public interface Publicacao { boolean publicarUm() throws Exception; }

    private final Publicacao publicacao;
    private final Consumer<Exception> registrarFalha;
    private final long esperaVaziaMs;
    private final long atrasoInicialMs;
    private final long atrasoMaximoMs;
    private long proximoAtrasoMs;

    public ProcessadorOutbox(Publicacao publicacao, Consumer<Exception> registrarFalha,
                             long esperaVaziaMs, long atrasoInicialMs, long atrasoMaximoMs) {
        this.publicacao = Objects.requireNonNull(publicacao);
        this.registrarFalha = Objects.requireNonNull(registrarFalha);
        if (esperaVaziaMs <= 0 || atrasoInicialMs <= 0 || atrasoMaximoMs < atrasoInicialMs)
            throw new IllegalArgumentException("Intervalos inválidos");
        this.esperaVaziaMs = esperaVaziaMs;
        this.atrasoInicialMs = atrasoInicialMs;
        this.atrasoMaximoMs = atrasoMaximoMs;
        this.proximoAtrasoMs = atrasoInicialMs;
    }

    /** Retorna o tempo de espera antes do próximo ciclo. Deve ser chamado por uma única thread. */
    public long executarCiclo() throws InterruptedException {
        try {
            boolean publicado = publicacao.publicarUm();
            proximoAtrasoMs = atrasoInicialMs;
            return publicado ? 0 : esperaVaziaMs;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw ex;
        } catch (Exception ex) {
            registrarFalha.accept(ex);
            long espera = proximoAtrasoMs;
            proximoAtrasoMs = espera >= atrasoMaximoMs - espera ? atrasoMaximoMs : espera * 2;
            return espera;
        }
    }

    @Override
    public void run() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                long espera = executarCiclo();
                if (espera > 0) Thread.sleep(espera);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
