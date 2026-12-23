package br.com.dgcar.billing.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Teste entre repositórios locais; o proxy apenas injeta falha HTTP no webhook. */
@Testcontainers class FluxoPagamentoEmuladorTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @TempDir Path temp;
 @Test void rejeitaRetentaEAprovaComWebhookRedelivered()throws Exception{
  String configured=System.getenv("PAYMENT_EMULATOR_SCRIPT");
  Path script=configured==null?Path.of("..","dgcar-fase4-payment-emulator","emulator.py").toAbsolutePath().normalize():Path.of(configured).toAbsolutePath();
  assumeTrue(Files.isRegularFile(script),"Repositório do emulador não disponível; informe PAYMENT_EMULATOR_SCRIPT");
  String python=System.getenv().getOrDefault("PAYMENT_PYTHON",System.getProperty("os.name").toLowerCase().contains("win")?"python":"python3");
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesBilling.aplicar(db);
  UUID charge=UUID.randomUUID(),os=UUID.randomUUID(),saga=UUID.randomUUID(),rejected=UUID.randomUUID(),approved=UUID.randomUUID();
  try(var c=db.getConnection();var q=c.prepareStatement("INSERT INTO billing_cobrancas_consolidadas(id,operacao_id,os_id,saga_id,correlation_id,conteudo,valor,status,apuracao) VALUES (?,?,?,?,'integracao','{}',42.50,'APURADA','{}')")){q.setObject(1,charge);q.setObject(2,UUID.randomUUID());q.setObject(3,os);q.setObject(4,saga);q.executeUpdate();}
  int emulatorPort;try(var socket=new ServerSocket(0)){emulatorPort=socket.getLocalPort();}
  var client=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();var mapper=new ObjectMapper();
  String token="t".repeat(32),secret="s".repeat(32),providerToken="p".repeat(32);
  var delivery=new ConcurrentHashMap<String,CopyOnWriteArrayList<String>>();var signature=new AtomicReference<String>();var rejectedId=new AtomicReference<String>();var failures=new AtomicInteger();var failFirst=new AtomicBoolean(true);var billingPort=new AtomicInteger();
  var proxy=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
  proxy.createContext("/webhook",exchange->{try(exchange){
   byte[] raw=exchange.getRequestBody().readAllBytes();String id=exchange.getRequestHeaders().getFirst("X-DGCar-Event-Id"),sig=exchange.getRequestHeaders().getFirst("X-DGCar-Signature");String content=new String(raw,java.nio.charset.StandardCharsets.UTF_8);
   delivery.computeIfAbsent(id,k->new CopyOnWriteArrayList<>()).add(content);int status;
   if(failFirst.compareAndSet(true,false)){rejectedId.set(id);signature.set(sig);failures.incrementAndGet();status=503;}
   else {try{var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+billingPort.get()+"/interno/v1/webhooks/pagamentos")).timeout(Duration.ofSeconds(3)).header("Content-Type","application/json").header("X-DGCar-Event-Id",id).header("X-DGCar-Signature",sig).POST(HttpRequest.BodyPublishers.ofByteArray(raw)).build();status=client.send(req,HttpResponse.BodyHandlers.discarding()).statusCode();}catch(InterruptedException e){Thread.currentThread().interrupt();status=503;}catch(Exception e){status=503;}}
   exchange.sendResponseHeaders(status,-1);
  }});proxy.start();Process emulator=null;
  try(var billing=PagamentosSimulados.iniciar(db,0,token,secret,"http://localhost:"+emulatorPort+"/v1/payments",providerToken,"0.0.0.0")){
   billingPort.set(billing.porta());String base="http://127.0.0.1:"+billing.porta();
   assertEquals(202,submit(client,mapper,base,token,rejected,charge,"rejected"));
   Thread.sleep(2200);assertEquals("PENDENTE",status(db,rejected));
   var builder=new ProcessBuilder(python,"-u",script.toString()).redirectErrorStream(true).redirectOutput(temp.resolve("emulator.log").toFile());
   builder.environment().put("PAYMENT_API_TOKEN",providerToken);builder.environment().put("PAYMENT_WEBHOOK_SECRET",secret);builder.environment().put("PAYMENT_WEBHOOK_URL","http://localhost:"+proxy.getAddress().getPort()+"/webhook");builder.environment().put("PAYMENT_PORT",Integer.toString(emulatorPort));builder.environment().put("PAYMENT_BIND","0.0.0.0");builder.environment().put("PAYMENT_DB",temp.resolve("payments.sqlite3").toString());emulator=builder.start();
   awaitStatus(db,rejected,"RECUSADO");assertEquals(1,failures.get());assertNotNull(rejectedId.get());assertTrue(delivery.get(rejectedId.get()).size()>=2);assertEquals(delivery.get(rejectedId.get()).get(0),delivery.get(rejectedId.get()).get(1));
   String duplicate=delivery.get(rejectedId.get()).get(0);var replay=HttpRequest.newBuilder(URI.create(base+"/interno/v1/webhooks/pagamentos")).header("Content-Type","application/json").header("X-DGCar-Event-Id",rejectedId.get()).header("X-DGCar-Signature",signature.get()).POST(HttpRequest.BodyPublishers.ofString(duplicate)).build();assertEquals(204,client.send(replay,HttpResponse.BodyHandlers.discarding()).statusCode());
   assertEquals(202,submit(client,mapper,base,token,approved,charge,"approved"));awaitStatus(db,approved,"APROVADO");
   assertEquals(202,submit(client,mapper,base,token,approved,charge,"approved"));assertEquals(409,submit(client,mapper,base,token,UUID.randomUUID(),charge,"approved"));
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*),count(DISTINCT provedor_id),(SELECT count(*) FROM billing_inbox_pagamentos_simulados WHERE operacao_id IN (?,?)) FROM billing_pagamentos_simulados WHERE cobranca_id=?")){q.setObject(1,rejected);q.setObject(2,approved);q.setObject(3,charge);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(2,r.getInt(1));assertEquals(2,r.getInt(2));assertEquals(2,r.getInt(3));}}
  }finally{if(emulator!=null){emulator.destroy();if(!emulator.waitFor(5,java.util.concurrent.TimeUnit.SECONDS))emulator.destroyForcibly();}proxy.stop(0);}
 }
 private static int submit(HttpClient client,ObjectMapper json,String base,String token,UUID operation,UUID charge,String result)throws Exception{
  String body=json.createObjectNode().put("operacaoId",operation.toString()).put("cobrancaId",charge.toString()).put("resultadoSimulado",result).toString();
  var request=HttpRequest.newBuilder(URI.create(base+"/interno/v1/pagamentos")).timeout(Duration.ofSeconds(3)).header("Authorization","Bearer "+token).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();return client.send(request,HttpResponse.BodyHandlers.discarding()).statusCode();
 }
 private static String status(PGSimpleDataSource db,UUID operation)throws SQLException{
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT status FROM billing_pagamentos_simulados WHERE operacao_id=?")){q.setObject(1,operation);try(var r=q.executeQuery()){return r.next()?r.getString(1):null;}}
 }
 private static void awaitStatus(PGSimpleDataSource db,UUID operation,String expected)throws Exception{
  long deadline=System.nanoTime()+Duration.ofSeconds(30).toNanos();while(System.nanoTime()<deadline){if(expected.equals(status(db,operation)))return;Thread.sleep(200);}fail("Pagamento não chegou a "+expected+"; estado="+status(db,operation));
 }
}
