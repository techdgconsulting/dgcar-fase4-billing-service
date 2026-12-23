package br.com.dgcar.billing.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.billing.domain.ItemOrcamento;
import com.rabbitmq.client.ConnectionFactory;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class PublicadorBillingRabbitTest {
    @Container static final PostgreSQLContainer<?> db=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
    @Test void inicializaEEncerraProcessoComBancoEMensageria(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
        var cmd=new java.util.ArrayList<String>();cmd.add(java.nio.file.Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString());
        java.lang.management.ManagementFactory.getRuntimeMXBean().getInputArguments().stream().filter(a->a.startsWith("-javaagent:")&&a.contains("jacoco")).findFirst().ifPresent(a->cmd.add(a.substring(0,a.indexOf('='))+"=destfile="+java.nio.file.Path.of("target","jacoco-processo.exec").toAbsolutePath()+",append=true"));
        cmd.add("-cp");cmd.add(System.getProperty("surefire.test.class.path",System.getProperty("java.class.path")));cmd.add(BillingProcessoCobertura.class.getName());
        var saida=dir.resolve("billing.log");var pb=new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(saida.toFile());pb.environment().keySet().removeIf(k->k.startsWith("BILLING_"));
        pb.environment().put("BILLING_JDBC_URL",db.getJdbcUrl());pb.environment().put("BILLING_DB_USER",db.getUsername());pb.environment().put("BILLING_DB_PASSWORD",db.getPassword());
        pb.environment().put("BILLING_RABBIT_URI","amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672));
        var p=pb.start();try{assertTrue(p.waitFor(90,java.util.concurrent.TimeUnit.SECONDS));assertEquals(0,p.exitValue(),new String(java.nio.file.Files.readAllBytes(saida),java.nio.charset.StandardCharsets.ISO_8859_1));assertTrue(new String(java.nio.file.Files.readAllBytes(saida),java.nio.charset.StandardCharsets.ISO_8859_1).contains("Billing: publicador e consumidor iniciados"));}finally{if(p.isAlive())p.destroyForcibly();}
        pb.environment().remove("BILLING_JDBC_URL");p=pb.start();try{assertTrue(p.waitFor(30,java.util.concurrent.TimeUnit.SECONDS));assertEquals(1,p.exitValue());assertTrue(new String(java.nio.file.Files.readAllBytes(saida),java.nio.charset.StandardCharsets.ISO_8859_1).contains("Falha ao iniciar Billing"));}finally{if(p.isAlive())p.destroyForcibly();}
    }
    @Test void eventoSemRotaPermanecePendenteEDepoisEEntregue() throws Exception {
        var ds=new PGSimpleDataSource();ds.setURL(db.getJdbcUrl());ds.setUser(db.getUsername());ds.setPassword(db.getPassword());MigracoesBilling.aplicar(ds);
        var repo=new OrcamentoRepository(ds);UUID saga=UUID.randomUUID(),os=UUID.randomUUID();
        long id=repo.criar(os,saga,1,"correlacao",List.of(new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Filtro",2,new BigDecimal("20.00")),new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,2,"Reparo",1,new BigDecimal("100.00"))));
        repo.decidir(id,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO);
        var f=new ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");
        try(var c=f.newConnection();var canal=c.createChannel()){
            canal.exchangeDeclare(PublicadorBillingRabbit.EXCHANGE,"topic",true);var pub=new PublicadorBillingRabbit(ds,f,5000);
            assertThrows(java.io.IOException.class,pub::publicarUm);
            try(var con=ds.getConnection();var q=con.createStatement();var r=q.executeQuery("SELECT publicado_em FROM billing_outbox WHERE tipo='OrcamentoGerado'")){assertTrue(r.next());assertNull(r.getTimestamp(1));}
            var fila=canal.queueDeclare().getQueue();canal.queueBind(fila,PublicadorBillingRabbit.EXCHANGE,PublicadorBillingRabbit.ROTA);
            assertTrue(pub.publicarUm());var gerado=canal.basicGet(fila,true);assertNotNull(gerado);assertTrue(new String(gerado.getBody(),StandardCharsets.UTF_8).contains("OrcamentoGerado"));
            assertTrue(pub.publicarUm());var evento=canal.basicGet(fila,true);assertNotNull(evento);String corpo=new String(evento.getBody(),StandardCharsets.UTF_8);
            assertTrue(corpo.contains("OrcamentoAprovado"));assertTrue(corpo.contains(os.toString()));assertTrue(corpo.contains(saga.toString()));assertTrue(corpo.contains("pecaId"));assertFalse(corpo.contains("Reparo"));assertEquals(2,evento.getProps().getDeliveryMode());assertFalse(pub.publicarUm());
        }
    }
}
class BillingProcessoCobertura {
    public static void main(String[] args){br.com.dgcar.billing.BillingApplication.main(args);System.exit(0);}
}
