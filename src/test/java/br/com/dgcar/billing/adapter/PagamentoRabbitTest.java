package br.com.dgcar.billing.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.ConnectionFactory;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@Testcontainers class PagamentoRabbitTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @TempDir Path temp;
 @Test void comandoEWebhookPublicamResultadoComCausaDoComando()throws Exception{
  String configured=System.getenv("PAYMENT_EMULATOR_SCRIPT");Path script=configured==null?Path.of("..","dgcar-fase4-payment-emulator","emulator.py").toAbsolutePath().normalize():Path.of(configured).toAbsolutePath();assumeTrue(Files.isRegularFile(script),"Emulador indisponível");
  String python=System.getenv().getOrDefault("PAYMENT_PYTHON",System.getProperty("os.name").toLowerCase().contains("win")?"python":"python3");
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesBilling.aplicar(db);
  UUID charge=UUID.randomUUID(),os=UUID.randomUUID(),saga=UUID.randomUUID(),operation=UUID.randomUUID(),command=UUID.randomUUID(),chargeEvent=UUID.randomUUID(),chargeCommand=UUID.randomUUID();
  try(var c=db.getConnection();var q=c.prepareStatement("INSERT INTO billing_cobrancas_consolidadas(id,operacao_id,os_id,saga_id,correlation_id,conteudo,valor,status,apuracao) VALUES (?,?,?,?,'corr','{}',42.50,'APURADA','{}')")){q.setObject(1,charge);q.setObject(2,UUID.randomUUID());q.setObject(3,os);q.setObject(4,saga);q.executeUpdate();}
  try(var c=db.getConnection()){try(var q=c.prepareStatement("INSERT INTO billing_inbox_cobrancas_consolidadas(mensagem_id,conteudo,cobranca_id) VALUES (?,'{}',?)")){q.setObject(1,chargeCommand);q.setObject(2,charge);q.executeUpdate();}try(var q=c.prepareStatement("INSERT INTO billing_outbox_cobranca_consolidada(id,cobranca_id,causation_id,publicado_em) VALUES (?,?,?,now())")){q.setObject(1,chargeEvent);q.setObject(2,charge);q.setObject(3,chargeCommand);q.executeUpdate();}}
  int port;try(var socket=new ServerSocket(0)){port=socket.getLocalPort();}
  String token="t".repeat(32),secret="s".repeat(32),providerToken="p".repeat(32);var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");
  Process emulator=null;
  try(var billing=PagamentosSimulados.iniciar(db,0,token,secret,"http://127.0.0.1:"+port+"/v1/payments",providerToken);var conn=factory.newConnection();var channel=conn.createChannel()){
   PagamentoRabbit.declarar(channel);String queue=channel.queueDeclare().getQueue();channel.queueBind(queue,PagamentoRabbit.EVENTS,PagamentoRabbit.ROUTE);var processor=new PagamentoRabbit(db,factory,billing,5000);
   var builder=new ProcessBuilder(python,"-u",script.toString()).redirectErrorStream(true).redirectOutput(temp.resolve("emulator.log").toFile());builder.environment().put("PAYMENT_API_TOKEN",providerToken);builder.environment().put("PAYMENT_WEBHOOK_SECRET",secret);builder.environment().put("PAYMENT_WEBHOOK_URL","http://127.0.0.1:"+billing.porta()+"/interno/v1/webhooks/pagamentos");builder.environment().put("PAYMENT_PORT",Integer.toString(port));builder.environment().put("PAYMENT_BIND","127.0.0.1");builder.environment().put("PAYMENT_DB",temp.resolve("payments.sqlite3").toString());emulator=builder.start();
   var json=new ObjectMapper();var n=json.createObjectNode().put("messageId",command.toString()).put("type","SolicitarPagamento").put("version",1).put("occurredAt",Instant.now().toString()).put("correlationId","corr").put("causationId",chargeEvent.toString()).put("sagaId",saga.toString()).put("osId",os.toString());n.putObject("payload").put("operationId",operation.toString()).put("cobrancaId",charge.toString()).put("resultadoSimulado","approved").put("valor",42.50).put("metodoPagamento","PIX");
   var wrong=n.deepCopy();wrong.put("messageId",UUID.randomUUID().toString()).put("causationId",UUID.randomUUID().toString());channel.basicPublish(PagamentoRabbit.COMMANDS,"billing.pagamento.solicitar.v1",null,wrong.toString().getBytes(StandardCharsets.UTF_8));assertTrue(processor.consumir());assertNotNull(channel.basicGet(PagamentoRabbit.FAILURES,true));
   byte[] commandBytes=n.toString().getBytes(StandardCharsets.UTF_8);channel.basicPublish(PagamentoRabbit.COMMANDS,"billing.pagamento.solicitar.v1",null,commandBytes);assertTrue(processor.consumir());channel.basicPublish(PagamentoRabbit.COMMANDS,"billing.pagamento.solicitar.v1",null,commandBytes);assertTrue(processor.consumir());
   boolean published=false;for(int i=0;i<150&&!published;i++){published=processor.publicar();if(!published)Thread.sleep(200);}assertTrue(published,"Pagamento não chegou à outbox");
   var delivery=channel.basicGet(queue,true);assertNotNull(delivery);var event=json.readTree(delivery.getBody());assertEquals("PagamentoAprovado",event.path("type").asText());assertEquals(command.toString(),event.path("causationId").asText());assertEquals(operation.toString(),event.path("payload").path("operationId").asText());assertEquals(charge.toString(),event.path("payload").path("cobrancaId").asText());assertEquals(0,new java.math.BigDecimal("42.50").compareTo(event.path("payload").path("valor").decimalValue()));assertFalse(processor.publicar());
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT (SELECT count(*) FROM billing_inbox_comandos_pagamento),(SELECT count(*) FROM billing_outbox_resultado_pagamento),(SELECT count(*) FROM billing_pagamentos_simulados)" );var r=q.executeQuery()){assertTrue(r.next());assertEquals(1,r.getInt(1));assertEquals(1,r.getInt(2));assertEquals(1,r.getInt(3));}
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT metodo_pagamento FROM billing_pagamentos_simulados WHERE operacao_id=?")){q.setObject(1,operation);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("PIX",r.getString(1));}}
  }finally{if(emulator!=null){emulator.destroy();if(!emulator.waitFor(5,java.util.concurrent.TimeUnit.SECONDS)){emulator.destroyForcibly();assertTrue(emulator.waitFor(10,java.util.concurrent.TimeUnit.SECONDS),"Emulador não encerrou");}}}
 }
}
