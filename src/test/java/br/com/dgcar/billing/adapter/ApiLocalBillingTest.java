package br.com.dgcar.billing.adapter;

import br.com.dgcar.billing.domain.ItemOrcamento;
import br.com.dgcar.billing.security.AutorizadorLocal;
import com.nimbusds.jose.*;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.*;
import com.sun.net.httpserver.HttpServer;
import java.math.BigDecimal;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.security.interfaces.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class ApiLocalBillingTest {
 @Container static PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void consultaOperacionalMostraCobrancaDoBillingSomenteParaEquipeAutorizada()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesBilling.aplicar(db);
  var g=KeyPairGenerator.getInstance("RSA");g.initialize(2048);var par=g.generateKeyPair();var auth=new AutorizadorLocal((RSAPublicKey)par.getPublic(),"iss","aud","kid",Clock.systemUTC());String operador=token(par,UUID.randomUUID(),"ATENDENTE",null,Instant.now()),cliente=token(par,UUID.randomUUID(),"CLIENTE",1L,Instant.now());
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),op=UUID.randomUUID(),comando=UUID.randomUUID(),corr=UUID.randomUUID();var j=new com.fasterxml.jackson.databind.ObjectMapper();var n=j.createObjectNode().put("messageId",comando.toString()).put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId",corr.toString());n.putObject("payload").put("operationId",op.toString()).put("responsavelId",UUID.randomUUID().toString()).put("motivo","Acordo").put("valor",new BigDecimal("123.45"));new CobrancaCancelamentoRepository(db).solicitar(n);
  UUID pagamento=UUID.randomUUID();try(var c=db.getConnection();var q=c.prepareStatement("INSERT INTO billing_pagamentos_simulados(operacao_id,cobranca_id,os_id,saga_id,valor,resultado_simulado,status,metodo_pagamento) SELECT ?,id,os_id,saga_id,valor,'rejected','RECUSADO','PIX' FROM billing_cobrancas_consolidadas WHERE operacao_id=?")){q.setObject(1,pagamento);q.setObject(2,op);assertEquals(1,q.executeUpdate());}
  try(var api=ApiLocalBilling.iniciar(new OrcamentoRepository(db),0,auth,8080)){var h=HttpClient.newHttpClient();var uri=URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/cobrancas");var req=HttpRequest.newBuilder(uri).GET().build();assertEquals(401,h.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(403,h.send(HttpRequest.newBuilder(uri).header("Authorization",cliente).GET().build(),HttpResponse.BodyHandlers.discarding()).statusCode());var r=h.send(HttpRequest.newBuilder(uri).header("Authorization",operador).GET().build(),HttpResponse.BodyHandlers.ofString());assertEquals(200,r.statusCode());var dados=j.readTree(r.body());assertEquals(os.toString(),dados.path("osId").asText());assertEquals(1,dados.path("cobrancas").size());var c=dados.path("cobrancas").get(0);assertEquals("DECISAO_CANCELAMENTO",c.path("origem").asText());assertEquals(op.toString(),c.path("operacaoId").asText());assertEquals(comando.toString(),c.path("causationId").asText());assertEquals(0,c.path("valor").decimalValue().compareTo(new BigDecimal("123.45")));assertEquals("APURADA",c.path("status").asText());assertEquals(1,c.path("pagamentos").size());assertEquals(pagamento.toString(),c.path("pagamentos").get(0).path("operacaoId").asText());assertEquals("RECUSADO",c.path("pagamentos").get(0).path("status").asText());assertEquals("PIX",c.path("pagamentos").get(0).path("metodoPagamento").asText());var vazio=h.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+UUID.randomUUID()+"/cobrancas")).header("Authorization",operador).GET().build(),HttpResponse.BodyHandlers.ofString());assertEquals(0,j.readTree(vazio.body()).path("cobrancas").size());}
 }
 @Test void apenasTitularDecideComIdempotenciaEHistorico()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesBilling.aplicar(db);
  var g=KeyPairGenerator.getInstance("RSA");g.initialize(2048);var par=g.generateKeyPair();var auth=new AutorizadorLocal((RSAPublicKey)par.getPublic(),"iss","aud","kid",Clock.systemUTC());
  UUID sujeito=UUID.randomUUID();String titular=token(par,sujeito,"CLIENTE",1L,Instant.now()),outro=token(par,UUID.randomUUID(),"CLIENTE",2L,Instant.now()),atendente=token(par,UUID.randomUUID(),"ATENDENTE",null,Instant.now()),expirado=token(par,sujeito,"CLIENTE",1L,Instant.now().minusSeconds(600));
  var repo=new OrcamentoRepository(db);long id=repo.criar(UUID.randomUUID(),UUID.randomUUID(),1,"correlacao",List.of(new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Filtro",2,new BigDecimal("10.00"))));
  var os=HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"),0),4);os.createContext("/interno/v1/ordens/",e->{try(e){String h=e.getRequestHeaders().getFirst("Authorization");byte[] b=("{\"titular\":"+titular.equals(h)+"}").getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(200,b.length);e.getResponseBody().write(b);}});os.start();
  try(var api=ApiLocalBilling.iniciar(repo,0,auth,"http://localhost:"+os.getAddress().getPort(),"0.0.0.0")){
   var http=HttpClient.newHttpClient();assertEquals(401,get(http,api,id,null));assertEquals(401,get(http,api,id,expirado));assertEquals(200,get(http,api,id,atendente));assertEquals(404,get(http,api,id,outro));assertEquals(200,get(http,api,id,titular));
   String chave=UUID.randomUUID().toString();assertEquals(404,post(http,api,id,chave,outro,"APROVADO",1));assertEquals(409,post(http,api,id,chave,titular,"APROVADO",2));
   assertEquals(201,post(http,api,id,chave,titular,"APROVADO",1));assertEquals(200,post(http,api,id,chave,titular,"APROVADO",1));assertEquals(409,post(http,api,id,chave,titular,"RECUSADO",1));assertEquals(409,post(http,api,id,UUID.randomUUID().toString(),titular,"RECUSADO",1));
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT cliente_id,identidade_id,(SELECT count(*) FROM billing_outbox WHERE tipo='OrcamentoAprovado') FROM billing_decisoes WHERE operacao_id=?")){q.setObject(1,UUID.fromString(chave));try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(1,r.getLong(1));assertEquals(sujeito,r.getObject(2,UUID.class));assertEquals(1,r.getInt(3));}}
   long recusado=repo.criar(UUID.randomUUID(),UUID.randomUUID(),1,"correlacao",List.of(new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,2,"Serviço",1,new BigDecimal("20.00"))));
   String chaveRecusa=UUID.randomUUID().toString();assertEquals(201,post(http,api,recusado,chaveRecusa,titular,"RECUSADO",1));assertEquals(200,post(http,api,recusado,chaveRecusa,titular,"RECUSADO",1));
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT status,(SELECT count(*) FROM billing_outbox WHERE orcamento_id=? AND tipo='OrcamentoRecusado') FROM billing_orcamentos WHERE id=?")){q.setLong(1,recusado);q.setLong(2,recusado);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("RECUSADO",r.getString(1));assertEquals(1,r.getInt(2));}}
   os.stop(0);assertEquals(503,get(http,api,id,titular));
  }finally{os.stop(0);}
 }
 private static String token(KeyPair p,UUID sub,String perfil,Long cliente,Instant t)throws Exception{
  var b=new JWTClaimsSet.Builder().issuer("iss").audience("aud").subject(sub.toString()).jwtID(UUID.randomUUID().toString()).issueTime(Date.from(t)).notBeforeTime(Date.from(t)).expirationTime(Date.from(t.plusSeconds(300))).claim("perfil",perfil);if(cliente!=null)b.claim("clienteId",cliente);
  var jwt=new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).type(new JOSEObjectType("at+jwt")).keyID("kid").build(),b.build());jwt.sign(new RSASSASigner((RSAPrivateKey)p.getPrivate()));return "Bearer "+jwt.serialize();
 }
 private static int get(HttpClient h,ApiLocalBilling a,long id,String token)throws Exception{var b=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+a.porta()+"/v1/orcamentos/"+id));if(token!=null)b.header("Authorization",token);return h.send(b.GET().build(),HttpResponse.BodyHandlers.discarding()).statusCode();}
 private static int post(HttpClient h,ApiLocalBilling a,long id,String chave,String token,String decisao,int versao)throws Exception{var b=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+a.porta()+"/v1/orcamentos/"+id+"/decisao")).header("Authorization",token).header("Content-Type","application/json").header("Idempotency-Key",chave).POST(HttpRequest.BodyPublishers.ofString("{\"decisao\":\""+decisao+"\",\"versao\":"+versao+"}"));return h.send(b.build(),HttpResponse.BodyHandlers.discarding()).statusCode();}
}
