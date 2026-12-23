package br.com.dgcar.billing.adapter;

import br.com.dgcar.billing.domain.ItemOrcamento;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class CobrancaConsolidadaTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final org.testcontainers.containers.GenericContainer<?> rabbit=new org.testcontainers.containers.GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(org.testcontainers.containers.wait.strategy.Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @Test void apuraPorOrcamentoSemDuplicarCobrancaERegistraDivergencias()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesBilling.aplicar(db);
  var budgets=new OrcamentoRepository(db);var repo=new CobrancaConsolidadaRepository(db);var json=new ObjectMapper();
  for(int caso=0;caso<5;caso++){
   UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),op=UUID.randomUUID();
   long inicial=budgets.criar(os,saga,1,"c",List.of(new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Filtro",2,new BigDecimal("20.30")),new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,2,"Troca",1,new BigDecimal("70.00"))));
   long complemento=budgets.criar(os,saga,2,"c",List.of(new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Filtro",2,new BigDecimal("35.00")),new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,3,"Ajuste",1,new BigDecimal("10.00"))));
   budgets.decidir(inicial,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO);budgets.decidir(complemento,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO);
   var n=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("version",3).put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId","c");var orcs=n.putObject("payload").put("operationId",op.toString()).putArray("orcamentos");
   orcs.addObject().put("orcamentoId",inicial).put("orcamentoVersao",1).putArray("pecasUtilizadas").addObject().put("pecaId",1).put("quantidade",1);
   if(caso!=1)orcs.addObject().put("orcamentoId",complemento).put("orcamentoVersao",caso==2?9:2).putArray("pecasUtilizadas").addObject().put("pecaId",caso==4?99:1).put("quantidade",caso==3?3:1);
   repo.solicitar(n);repo.solicitar(n);var repetida=n.deepCopy();repetida.put("messageId",UUID.randomUUID().toString());repo.solicitar(repetida);
   var conflitante=repetida.deepCopy();conflitante.put("messageId",UUID.randomUUID().toString());((com.fasterxml.jackson.databind.node.ObjectNode)conflitante.path("payload").path("orcamentos").get(0)).put("orcamentoVersao",99);assertThrows(IllegalArgumentException.class,()->repo.solicitar(conflitante));
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT status,valor,apuracao->'orcamentos' FROM billing_cobrancas_consolidadas WHERE operacao_id=?")){q.setObject(1,op);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(caso==0?"APURADA":"DIVERGENCIA_APURACAO",r.getString(1));if(caso==0){assertEquals(0,new BigDecimal("135.30").compareTo(r.getBigDecimal(2)));assertEquals(2,json.readTree(r.getString(3)).size());}else assertNull(r.getBigDecimal(2));}}
   var antiga=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("version",2).put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId","c");antiga.putObject("payload").put("operationId",UUID.randomUUID().toString()).put("orcamentoId",inicial).put("orcamentoVersao",1).putArray("pecasUtilizadas");
   assertThrows(IllegalArgumentException.class,()->new CobrancaRepository(db).solicitar(antiga));
  }
 }
 @Test void recebeContratoV3PorRabbitComReentrega()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesBilling.aplicar(db);
  var budgets=new OrcamentoRepository(db);UUID os=UUID.randomUUID(),saga=UUID.randomUUID();long id=budgets.criar(os,saga,1,"c",List.of(new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,1,"Serviço",1,new BigDecimal("42.00"))));budgets.decidir(id,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO);
  var n=new ObjectMapper().createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","SolicitarCobranca").put("version",3).put("occurredAt","2026-01-01T00:00:00Z").put("causationId",UUID.randomUUID().toString()).put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId","c");n.putObject("payload").put("operationId",UUID.randomUUID().toString()).putArray("orcamentos").addObject().put("orcamentoId",id).put("orcamentoVersao",1).putArray("pecasUtilizadas");
  UUID osIndividual=UUID.randomUUID(),sagaIndividual=UUID.randomUUID();long orcIndividual=budgets.criar(osIndividual,sagaIndividual,1,"c",List.of(new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,1,"Serviço",1,new BigDecimal("11.00"))));budgets.decidir(orcIndividual,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO);
  var individual=new ObjectMapper().createObjectNode().put("messageId",UUID.randomUUID().toString()).put("version",2).put("sagaId",sagaIndividual.toString()).put("osId",osIndividual.toString()).put("correlationId","c");individual.putObject("payload").put("operationId",UUID.randomUUID().toString()).put("orcamentoId",orcIndividual).put("orcamentoVersao",1).putArray("pecasUtilizadas");new CobrancaRepository(db).solicitar(individual);
  var f=new com.rabbitmq.client.ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");var consumidor=new ConsumidorCobrancaRabbit(f,new CobrancaRepository(db),5000);
  try(var conn=f.newConnection();var canal=conn.createChannel()){
   ConsumidorCobrancaRabbit.declarar(canal);for(int i=0;i<2;i++){canal.basicPublish("dgcar.comandos.v1","billing.cobranca.solicitar.v3",null,n.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));assertTrue(consumidor.consumirUm());}
   canal.exchangeDeclare(PublicadorCobrancaRabbit.EXCHANGE,"topic",true);var publicador=new PublicadorCobrancaRabbit(db,f,5000);assertThrows(java.io.IOException.class,publicador::publicarUm);assertThrows(java.io.IOException.class,publicador::publicarIndividual);
   String fila=canal.queueDeclare().getQueue();canal.queueBind(fila,PublicadorCobrancaRabbit.EXCHANGE,PublicadorCobrancaRabbit.ROTA);boolean encontrou=false;
   while(publicador.publicarUm()){var entregue=canal.basicGet(fila,true);assertNotNull(entregue);var resultado=new ObjectMapper().readTree(entregue.getBody());if(os.toString().equals(resultado.path("osId").asText())){assertEquals("CobrancaApurada",resultado.path("type").asText());assertEquals(n.path("messageId").asText(),resultado.path("causationId").asText());assertEquals(0,new BigDecimal("42.00").compareTo(resultado.path("payload").path("valor").decimalValue()));encontrou=true;}}
   assertTrue(encontrou);
   boolean encontrouIndividual=false;while(publicador.publicarIndividual()){var resultadoIndividual=new ObjectMapper().readTree(canal.basicGet(fila,true).getBody());if(osIndividual.toString().equals(resultadoIndividual.path("osId").asText())){assertEquals("CobrancaApurada",resultadoIndividual.path("type").asText());assertEquals(individual.path("messageId").asText(),resultadoIndividual.path("causationId").asText());encontrouIndividual=true;}}assertTrue(encontrouIndividual);
  }
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*),min(valor) FROM billing_cobrancas_consolidadas WHERE os_id=? AND status='APURADA'")){q.setObject(1,os);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(1,r.getInt(1));assertEquals(0,new BigDecimal("42.00").compareTo(r.getBigDecimal(2)));}}
 }
 @Test void rejeitaConsolidacaoSeJaExisteCobrancaAnterior()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesBilling.aplicar(db);UUID os=UUID.randomUUID(),saga=UUID.randomUUID();var budgets=new OrcamentoRepository(db);
  long id=budgets.criar(os,saga,1,"c",List.of(new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,1,"Serviço",1,new BigDecimal("10.00"))));budgets.decidir(id,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO);
  var j=new ObjectMapper();var antiga=j.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("version",2).put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId","c");antiga.putObject("payload").put("operationId",UUID.randomUUID().toString()).put("orcamentoId",id).put("orcamentoVersao",1).putArray("pecasUtilizadas");new CobrancaRepository(db).solicitar(antiga);
  var nova=j.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("version",3).put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId","c");nova.putObject("payload").put("operationId",UUID.randomUUID().toString()).putArray("orcamentos").addObject().put("orcamentoId",id).put("orcamentoVersao",1).putArray("pecasUtilizadas");
  assertThrows(IllegalArgumentException.class,()->new CobrancaConsolidadaRepository(db).solicitar(nova));
 }
 @Test void cobraValorManualPorRabbitComIdempotencia()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesBilling.aplicar(db);var json=new ObjectMapper();UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),op=UUID.randomUUID();
  var n=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","SolicitarCobranca").put("version",4).put("occurredAt","2026-01-01T00:00:00Z").put("causationId",UUID.randomUUID().toString()).put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId","c");n.putObject("payload").put("operationId",op.toString()).put("responsavelId",UUID.randomUUID().toString()).put("motivo","Acordo registrado").put("valor",new BigDecimal("123.45"));
  var f=new com.rabbitmq.client.ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");var consumidor=new ConsumidorCobrancaRabbit(f,new CobrancaRepository(db),5000);
  try(var conn=f.newConnection();var canal=conn.createChannel()){
   ConsumidorCobrancaRabbit.declarar(canal);canal.exchangeDeclare(PublicadorCobrancaRabbit.EXCHANGE,"topic",true);String fila=canal.queueDeclare().getQueue();canal.queueBind(fila,PublicadorCobrancaRabbit.EXCHANGE,PublicadorCobrancaRabbit.ROTA);canal.confirmSelect();
   for(int i=0;i<2;i++){canal.basicPublish("dgcar.comandos.v1","billing.cobranca.solicitar.v4",null,n.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(5000);assertTrue(consumidor.consumirUm());}
   var repetido=n.deepCopy().put("messageId",UUID.randomUUID().toString());new CobrancaCancelamentoRepository(db).solicitar(repetido);var divergente=repetido.deepCopy().put("messageId",UUID.randomUUID().toString());divergente.withObject("payload").put("valor",new BigDecimal("99.00"));assertThrows(IllegalArgumentException.class,()->new CobrancaCancelamentoRepository(db).solicitar(divergente));
   var pub=new PublicadorCobrancaRabbit(db,f,5000);boolean encontrou=false;while(pub.publicarUm()){var ev=json.readTree(canal.basicGet(fila,true).getBody());if(os.toString().equals(ev.path("osId").asText())){assertEquals("CobrancaApurada",ev.path("type").asText());assertEquals(n.path("messageId").asText(),ev.path("causationId").asText());assertEquals(0,new BigDecimal("123.45").compareTo(ev.path("payload").path("valor").decimalValue()));encontrou=true;}}assertTrue(encontrou);
  }
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*),min(valor) FROM billing_cobrancas_consolidadas WHERE os_id=?")){q.setObject(1,os);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(1,r.getInt(1));assertEquals(0,new BigDecimal("123.45").compareTo(r.getBigDecimal(2)));}}
 }
}
