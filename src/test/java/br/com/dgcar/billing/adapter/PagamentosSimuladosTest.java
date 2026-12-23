package br.com.dgcar.billing.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class PagamentosSimuladosTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void registraPagamentoEValidaWebhookIdempotente()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesBilling.aplicar(db);
  UUID charge=UUID.randomUUID(),os=UUID.randomUUID(),saga=UUID.randomUUID(),operation=UUID.randomUUID(),providerId=UUID.randomUUID(),event=UUID.randomUUID();
  try(var c=db.getConnection();var q=c.prepareStatement("INSERT INTO billing_cobrancas_consolidadas(id,operacao_id,os_id,saga_id,correlation_id,conteudo,valor,status,apuracao) VALUES (?,?,?,?,'c','{}',42.50,'APURADA','{}')")){q.setObject(1,charge);q.setObject(2,UUID.randomUUID());q.setObject(3,os);q.setObject(4,saga);q.executeUpdate();}
  String token="t".repeat(32),secret="s".repeat(32),providerToken="p".repeat(32);var captured=new AtomicReference<String>();var json=new ObjectMapper();
  var provider=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);provider.createContext("/v1/payments",e->{try(e){captured.set(new String(e.getRequestBody().readAllBytes(),StandardCharsets.UTF_8));var input=json.readTree(captured.get());var result=json.createObjectNode().put("id",providerId.toString()).put("external_reference",input.path("external_reference").asText()).put("transaction_amount",input.path("transaction_amount").asText()).put("status",input.path("simulation_result").asText());byte[] raw=result.toString().getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(201,raw.length);e.getResponseBody().write(raw);}});provider.start();
  try(var api=PagamentosSimulados.iniciar(db,0,token,secret,"http://localhost:"+provider.getAddress().getPort()+"/v1/payments",providerToken,"0.0.0.0")){
   var client=HttpClient.newHttpClient();String root="http://127.0.0.1:"+api.porta();String body=json.createObjectNode().put("operacaoId",operation.toString()).put("cobrancaId",charge.toString()).put("resultadoSimulado","approved").toString();
   var req=HttpRequest.newBuilder(URI.create(root+"/interno/v1/pagamentos")).header("Authorization","Bearer "+token).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();
   assertEquals(202,client.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(202,client.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());
   for(int i=0;i<50&&captured.get()==null;i++)Thread.sleep(100);assertNotNull(captured.get());assertEquals(operation.toString(),json.readTree(captured.get()).path("external_reference").asText());
   var payload=json.createObjectNode().put("id",event.toString()).put("type","payment").put("action","payment.updated");payload.putObject("data").put("id",providerId.toString());payload.put("external_reference",operation.toString()).put("transaction_amount","42.50").put("status","approved");String raw=payload.toString();
   Mac mac=Mac.getInstance("HmacSHA256");mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8),"HmacSHA256"));String signature="sha256="+HexFormat.of().formatHex(mac.doFinal(raw.getBytes(StandardCharsets.UTF_8)));
   var hook=HttpRequest.newBuilder(URI.create(root+"/interno/v1/webhooks/pagamentos")).header("Content-Type","application/json").header("X-DGCar-Event-Id",event.toString()).header("X-DGCar-Signature",signature).POST(HttpRequest.BodyPublishers.ofString(raw)).build();
   assertEquals(204,client.send(hook,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(204,client.send(hook,HttpResponse.BodyHandlers.discarding()).statusCode());
   var forged=HttpRequest.newBuilder(hook.uri()).header("Content-Type","application/json").header("X-DGCar-Event-Id",event.toString()).header("X-DGCar-Signature","sha256=invalid").POST(HttpRequest.BodyPublishers.ofString(raw)).build();assertEquals(401,client.send(forged,HttpResponse.BodyHandlers.discarding()).statusCode());
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT status,provedor_id,(SELECT count(*) FROM billing_inbox_pagamentos_simulados WHERE operacao_id=?) FROM billing_pagamentos_simulados WHERE operacao_id=?")){q.setObject(1,operation);q.setObject(2,operation);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("APROVADO",r.getString(1));assertEquals(providerId,r.getObject(2,UUID.class));assertEquals(1,r.getInt(3));}}
  }finally{provider.stop(0);}
 }
}
