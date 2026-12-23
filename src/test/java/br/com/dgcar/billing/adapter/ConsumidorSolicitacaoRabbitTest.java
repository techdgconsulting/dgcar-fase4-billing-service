package br.com.dgcar.billing.adapter;

import static org.junit.jupiter.api.Assertions.*;
import com.rabbitmq.client.ConnectionFactory;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class ConsumidorSolicitacaoRabbitTest {
    @Container static final PostgreSQLContainer<?> db=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
    @Test void reentregaCriaUmaVezEConflitoVaiParaFalhas()throws Exception{
        var ds=new PGSimpleDataSource();ds.setURL(db.getJdbcUrl());ds.setUser(db.getUsername());ds.setPassword(db.getPassword());MigracoesBilling.aplicar(ds);
        var f=new ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");
        var consumidor=new ConsumidorSolicitacaoRabbit(f,new OrcamentoRepository(ds),5000);
        String mensagem="""
            {"messageId":"%s","type":"SolicitarOrcamento","version":2,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","sagaId":"%s","osId":"%s",
             "payload":{"operationId":"%s","diagnosticoId":"%s","orcamentoVersao":1,"itens":[{"tipo":"PECA","referenciaId":1,"descricao":"Filtro","quantidade":2,"precoUnitario":20.00}]}}
            """.formatted(UUID.randomUUID(),UUID.randomUUID(),UUID.randomUUID(),UUID.randomUUID(),UUID.randomUUID());
        try(var c=f.newConnection();var canal=c.createChannel()){
            ConsumidorSolicitacaoRabbit.declarar(canal);enviar(canal,mensagem);enviar(canal,mensagem);assertTrue(consumidor.consumirUm());assertTrue(consumidor.consumirUm());
            try(var con=ds.getConnection();var q=con.createStatement();var r=q.executeQuery("SELECT (SELECT count(*) FROM billing_orcamentos),(SELECT count(*) FROM billing_outbox),(SELECT count(*) FROM billing_solicitacoes)")){assertTrue(r.next());assertEquals(1,r.getInt(1));assertEquals(1,r.getInt(2));assertEquals(1,r.getInt(3));}
            enviar(canal,mensagem.replace("20.00","30.00"));assertTrue(consumidor.consumirUm());assertNotNull(canal.basicGet(ConsumidorSolicitacaoRabbit.FALHAS,true));
        }
    }
    private static void enviar(com.rabbitmq.client.Channel c,String s)throws Exception{c.basicPublish(ConsumidorSolicitacaoRabbit.EXCHANGE,ConsumidorSolicitacaoRabbit.ROTA,null,s.getBytes(StandardCharsets.UTF_8));}
}
