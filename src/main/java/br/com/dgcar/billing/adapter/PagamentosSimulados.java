package br.com.dgcar.billing.adapter;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import javax.sql.DataSource;

/** Integração com o provedor simulado e recebimento de webhook. */
public final class PagamentosSimulados implements AutoCloseable {
 private static final com.fasterxml.jackson.databind.ObjectMapper JSON=JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
 private final DataSource db; private final String token,secret,providerToken; private final URI provider;
 private final HttpServer server; private final ExecutorService executor; private final Thread worker;
 private PagamentosSimulados(DataSource db,int port,String token,String secret,URI provider,String providerToken,String bind)throws IOException{
  this.db=db;this.token=token;this.secret=secret;this.provider=provider;this.providerToken=providerToken;
  if(token.length()<32||secret.length()<32||providerToken.length()<32)throw new IllegalArgumentException("Configuração inválida");
  EnderecoHttp.validar(provider.toString(),"/v1/payments");EnderecoHttp.bind(bind);
  server=HttpServer.create(new InetSocketAddress(InetAddress.getByName(bind),port),32);executor=Executors.newFixedThreadPool(4);server.setExecutor(executor);
  server.createContext("/interno/v1/pagamentos",this::request);server.createContext("/interno/v1/webhooks/pagamentos",this::webhook);server.start();
  worker=new Thread(this::poll,"billing-pagamentos-simulados");worker.start();
 }
 public static PagamentosSimulados iniciar(DataSource db,int port,String token,String secret,String provider,String providerToken)throws IOException{return iniciar(db,port,token,secret,provider,providerToken,"127.0.0.1");}
 public static PagamentosSimulados iniciar(DataSource db,int port,String token,String secret,String provider,String providerToken,String bind)throws IOException{return new PagamentosSimulados(db,port,token,secret,URI.create(provider),providerToken,bind);}
 public int porta(){return server.getAddress().getPort();}
 public void close(){server.stop(0);executor.shutdownNow();worker.interrupt();try{worker.join(5000);}catch(InterruptedException e){Thread.currentThread().interrupt();}}
 private void request(HttpExchange e)throws IOException{
  try(e){
   if(!validPath(e,"/interno/v1/pagamentos")){reply(e,404);return;}
   if(!"POST".equals(e.getRequestMethod())){reply(e,405);return;}
   if(!constant("Bearer "+token,e.getRequestHeaders().getFirst("Authorization"))){reply(e,401);return;}
   try{
    JsonNode n=body(e);if(!n.isObject()||n.size()!=3||!n.path("operacaoId").isTextual()||!n.path("cobrancaId").isTextual()||!n.path("resultadoSimulado").isTextual())throw new IllegalArgumentException();
    UUID op=uuid(n.path("operacaoId").textValue()),charge=uuid(n.path("cobrancaId").textValue());String result=n.path("resultadoSimulado").textValue();if(!result.equals("approved")&&!result.equals("rejected"))throw new IllegalArgumentException();
    create(op,charge,result,null);reply(e,202);
   }catch(IllegalStateException ex){reply(e,409);}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){reply(e,400);}catch(SQLException ex){reply(e,"23505".equals(ex.getSQLState())?409:503);}
  }
 }
 public void solicitarComando(JsonNode n)throws SQLException{
  UUID op=uuid(n.path("payload").path("operationId").asText()),charge=uuid(n.path("payload").path("cobrancaId").asText());
  String result=n.path("payload").path("resultadoSimulado").asText();if(!result.equals("approved")&&!result.equals("rejected"))throw new IllegalArgumentException();
  var metodo=n.path("payload").get("metodoPagamento");if(metodo!=null&&(!metodo.isTextual()||!java.util.Set.of("DINHEIRO","CARTAO_CREDITO","CARTAO_DEBITO","PIX","BOLETO").contains(metodo.textValue())))throw new IllegalArgumentException();
  create(op,charge,result,n);
 }
 private void create(UUID op,UUID charge,String result,JsonNode command)throws SQLException{
  try(var c=db.getConnection()){
   c.setAutoCommit(false);try{
    if(command!=null)try(var q=c.prepareStatement("INSERT INTO billing_inbox_comandos_pagamento(mensagem_id,conteudo) VALUES (?,CAST(? AS jsonb)) ON CONFLICT DO NOTHING")){q.setObject(1,uuid(command.path("messageId").asText()));q.setString(2,command.toString());if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM billing_inbox_comandos_pagamento WHERE mensagem_id=?")){v.setString(1,command.toString());v.setObject(2,uuid(command.path("messageId").asText()));try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Comando conflitante");}}c.commit();return;}}
    try(var q=c.prepareStatement("SELECT cobranca_id,resultado_simulado FROM billing_pagamentos_simulados WHERE operacao_id=?")){q.setObject(1,op);try(var r=q.executeQuery()){if(r.next()){if(command!=null||!charge.equals(r.getObject(1,UUID.class))||!result.equals(r.getString(2)))throw new IllegalStateException();c.commit();return;}}}
    try(var q=c.prepareStatement("""
     INSERT INTO billing_pagamentos_simulados(operacao_id,cobranca_id,os_id,saga_id,valor,resultado_simulado,status)
     SELECT ?,id,os_id,saga_id,valor,?,'PENDENTE' FROM (
       SELECT id,os_id,saga_id,valor FROM billing_cobrancas_consolidadas WHERE id=? AND status='APURADA' AND valor>0 AND valor<=999999999999.99
       UNION ALL
       SELECT i.id,i.os_id,i.saga_id,i.valor FROM billing_cobrancas i WHERE i.id=? AND i.status='APURADA' AND i.valor>0 AND i.valor<=999999999999.99
         AND NOT EXISTS(SELECT 1 FROM billing_cobrancas_consolidadas x WHERE x.os_id=i.os_id)
     ) cobranca
     """)){q.setObject(1,op);q.setString(2,result);q.setObject(3,charge);q.setObject(4,charge);if(q.executeUpdate()!=1)throw new IllegalStateException();}
    if(command!=null)try(var q=c.prepareStatement("""
     UPDATE billing_pagamentos_simulados p SET comando_id=?,correlation_id=?,metodo_pagamento=? WHERE operacao_id=? AND os_id=? AND saga_id=? AND valor=?
      AND (EXISTS(SELECT 1 FROM billing_cobrancas_consolidadas x JOIN billing_outbox_cobranca_consolidada b ON b.cobranca_id=x.id WHERE x.id=p.cobranca_id AND x.correlation_id=? AND b.id=?)
        OR EXISTS(SELECT 1 FROM billing_cobrancas x JOIN billing_outbox_cobranca_individual b ON b.cobranca_id=x.id WHERE x.id=p.cobranca_id AND x.correlation_id=? AND b.id=?))
     """)){
     q.setObject(1,uuid(command.path("messageId").asText()));q.setString(2,command.path("correlationId").asText());q.setString(3,command.path("payload").has("metodoPagamento")?command.path("payload").path("metodoPagamento").textValue():null);q.setObject(4,op);q.setObject(5,uuid(command.path("osId").asText()));q.setObject(6,uuid(command.path("sagaId").asText()));q.setBigDecimal(7,command.path("payload").path("valor").decimalValue());q.setString(8,command.path("correlationId").asText());q.setObject(9,uuid(command.path("causationId").asText()));q.setString(10,command.path("correlationId").asText());q.setObject(11,uuid(command.path("causationId").asText()));if(q.executeUpdate()!=1)throw new IllegalArgumentException("Cobrança incompatível com comando");
    }
    c.commit();
   }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}
  }
 }
 private void webhook(HttpExchange e)throws IOException{
  try(e){
   if(!validPath(e,"/interno/v1/webhooks/pagamentos")){reply(e,404);return;}
   if(!"POST".equals(e.getRequestMethod())){reply(e,405);return;}
   try{
    byte[] raw=read(e);String supplied=e.getRequestHeaders().getFirst("X-DGCar-Signature");if(!constant(signature(secret,raw),supplied)){reply(e,401);return;}
    JsonNode n=JSON.readTree(raw);if(n==null||!n.isObject()||n.size()!=7||!"payment".equals(n.path("type").asText())||!"payment.updated".equals(n.path("action").asText())||!n.path("data").isObject()||n.path("data").size()!=1||!n.path("transaction_amount").isTextual()||!n.path("status").isTextual())throw new IllegalArgumentException();
    UUID event=uuid(n.path("id").asText()),op=uuid(n.path("external_reference").asText()),providerId=uuid(n.path("data").path("id").asText());if(!event.toString().equals(e.getRequestHeaders().getFirst("X-DGCar-Event-Id")))throw new IllegalArgumentException();
    String status=switch(n.path("status").asText()){case "approved"->"APROVADO";case "rejected"->"RECUSADO";default->throw new IllegalArgumentException();};
    BigDecimal amount=new BigDecimal(n.path("transaction_amount").textValue());receive(event,op,providerId,amount,status,n.toString());reply(e,204);
   }catch(IllegalStateException ex){reply(e,409);}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){reply(e,400);}catch(SQLException ex){reply(e,503);}
  }
 }
 private void receive(UUID event,UUID op,UUID providerId,BigDecimal amount,String status,String content)throws SQLException{
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   try(var q=c.prepareStatement("SELECT valor,status,provedor_id,resultado_simulado FROM billing_pagamentos_simulados WHERE operacao_id=? FOR UPDATE")){q.setObject(1,op);try(var r=q.executeQuery()){
    if(!r.next()||r.getBigDecimal(1).compareTo(amount)!=0||(r.getObject(3,UUID.class)!=null&&!providerId.equals(r.getObject(3,UUID.class)))||!(status.equals("APROVADO")?"approved":"rejected").equals(r.getString(4)))throw new IllegalStateException();
    if(!r.getString(2).equals("PENDENTE")&&!r.getString(2).equals(status))throw new IllegalStateException();
   }}
   try(var q=c.prepareStatement("INSERT INTO billing_inbox_pagamentos_simulados(evento_id,operacao_id,conteudo) VALUES (?,?,CAST(? AS jsonb)) ON CONFLICT DO NOTHING")){q.setObject(1,event);q.setObject(2,op);q.setString(3,content);if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT operacao_id=? AND conteudo=CAST(? AS jsonb) FROM billing_inbox_pagamentos_simulados WHERE evento_id=?")){v.setObject(1,op);v.setString(2,content);v.setObject(3,event);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalStateException();}}}}
   try(var q=c.prepareStatement("UPDATE billing_pagamentos_simulados SET status=?,provedor_id=? WHERE operacao_id=?")){q.setString(1,status);q.setObject(2,providerId);q.setObject(3,op);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO billing_outbox_resultado_pagamento(id,operacao_id) SELECT ?,operacao_id FROM billing_pagamentos_simulados WHERE operacao_id=? AND comando_id IS NOT NULL ON CONFLICT(operacao_id) DO NOTHING")){q.setObject(1,UUID.randomUUID());q.setObject(2,op);q.executeUpdate();}c.commit();
  }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
 }
 private void poll(){
  var http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).followRedirects(HttpClient.Redirect.NEVER).build();
  while(!Thread.currentThread().isInterrupted()){
   try{
    UUID op=null;BigDecimal amount=null;String result=null;
    try(var c=db.getConnection();var q=c.prepareStatement("SELECT operacao_id,valor,resultado_simulado FROM billing_pagamentos_simulados WHERE enviado_em IS NULL ORDER BY criado_em LIMIT 1");var r=q.executeQuery()){if(r.next()){op=r.getObject(1,UUID.class);amount=r.getBigDecimal(2);result=r.getString(3);}}
    if(op!=null){var payload=JSON.createObjectNode().put("external_reference",op.toString()).put("transaction_amount",amount.toPlainString()).put("simulation_result",result);
     var req=HttpRequest.newBuilder(provider).timeout(Duration.ofSeconds(3)).header("Authorization","Bearer "+providerToken).header("Content-Type","application/json").header("X-Idempotency-Key",op.toString()).POST(HttpRequest.BodyPublishers.ofString(payload.toString())).build();
     var response=http.send(req,HttpResponse.BodyHandlers.ofString());if(response.statusCode()==200||response.statusCode()==201){JsonNode n=JSON.readTree(response.body());UUID id=uuid(n.path("id").asText());if(!op.toString().equals(n.path("external_reference").asText())||amount.compareTo(new BigDecimal(n.path("transaction_amount").asText()))!=0||!result.equals(n.path("status").asText()))throw new IllegalStateException();
      try(var c=db.getConnection();var q=c.prepareStatement("UPDATE billing_pagamentos_simulados SET enviado_em=now(),provedor_id=? WHERE operacao_id=? AND (provedor_id IS NULL OR provedor_id=?)")){q.setObject(1,id);q.setObject(2,op);q.setObject(3,id);q.executeUpdate();}
     }
    }
    Thread.sleep(1000);
   }catch(InterruptedException ex){Thread.currentThread().interrupt();}catch(Exception ex){try{Thread.sleep(2000);}catch(InterruptedException e){Thread.currentThread().interrupt();}}
  }
 }
 private static boolean validPath(HttpExchange e,String path){return path.equals(e.getRequestURI().getRawPath())&&e.getRequestURI().getRawQuery()==null;}
 private static byte[] read(HttpExchange e)throws IOException{String type=e.getRequestHeaders().getFirst("Content-Type");if(type==null||!type.split(";",2)[0].trim().equalsIgnoreCase("application/json"))throw new IllegalArgumentException();byte[] b=e.getRequestBody().readNBytes(4097);if(b.length>4096)throw new IllegalArgumentException();return b;}
 private static JsonNode body(HttpExchange e)throws IOException{JsonNode n=JSON.readTree(read(e));if(n==null)throw new IllegalArgumentException();return n;}
 private static UUID uuid(String text){UUID id=UUID.fromString(text);if(!id.toString().equals(text))throw new IllegalArgumentException();return id;}
 private static boolean constant(String a,String b){return b!=null&&MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8),b.getBytes(StandardCharsets.UTF_8));}
 private static String signature(String secret,byte[] raw){try{Mac mac=Mac.getInstance("HmacSHA256");mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8),"HmacSHA256"));return "sha256="+HexFormat.of().formatHex(mac.doFinal(raw));}catch(java.security.GeneralSecurityException e){throw new IllegalStateException(e);}}
 private static void reply(HttpExchange e,int code)throws IOException{e.getResponseHeaders().set("Cache-Control","no-store");e.sendResponseHeaders(code,-1);}
}
