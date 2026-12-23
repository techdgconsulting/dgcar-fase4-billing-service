package br.com.dgcar.billing.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.billing.domain.ItemOrcamento;
import com.fasterxml.jackson.databind.ObjectMapper;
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

@Testcontainers class ItensComPrecosDistintosTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @org.junit.jupiter.api.BeforeEach void limparBanco()throws Exception{try(var c=fonte().getConnection();var q=c.createStatement()){q.execute("DROP SCHEMA public CASCADE");q.execute("CREATE SCHEMA public");}}
 @Test void recebeLinhasEAgregaReservaSemPerderPrecos()throws Exception{
  var db=fonte();MigracoesBilling.aplicar(db);var f=factory();var consumidor=new ConsumidorSolicitacaoRabbit(f,new OrcamentoRepository(db),5000);UUID os=UUID.randomUUID();
  String evento="""
    {"messageId":"%s","type":"SolicitarOrcamento","version":2,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","sagaId":"%s","osId":"%s","payload":{"operationId":"%s","diagnosticoId":"%s","orcamentoVersao":1,"itens":[{"tipo":"PECA","referenciaId":1,"descricao":"Filtro","quantidade":2,"precoUnitario":10},{"tipo":"PECA","referenciaId":1,"descricao":"Filtro","quantidade":3,"precoUnitario":20}]}}
    """.formatted(UUID.randomUUID(),UUID.randomUUID(),os,UUID.randomUUID(),UUID.randomUUID());
  try(var c=f.newConnection();var canal=c.createChannel()){ConsumidorSolicitacaoRabbit.declarar(canal);for(int i=0;i<2;i++){canal.basicPublish(ConsumidorSolicitacaoRabbit.EXCHANGE,ConsumidorSolicitacaoRabbit.ROTA,null,evento.getBytes(StandardCharsets.UTF_8));assertTrue(consumidor.consumirUm());}}
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT o.id,count(i.linha_id),sum(i.quantidade*i.preco_unitario) FROM billing_orcamentos o JOIN billing_orcamento_itens i ON i.orcamento_id=o.id WHERE o.os_id=? GROUP BY o.id")){q.setObject(1,os);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(2,r.getInt(2));assertEquals(0,new BigDecimal("80.00").compareTo(r.getBigDecimal(3)));}}
  var pub=new PublicadorBillingRabbit(db,f,5000);assertTrue(pub.prepararUm());try(var c=db.getConnection();var q=c.prepareStatement("SELECT b.conteudo_publicacao FROM billing_outbox b JOIN billing_orcamentos o ON o.id=b.orcamento_id WHERE o.os_id=?")){q.setObject(1,os);try(var r=q.executeQuery()){assertTrue(r.next());var itens=new ObjectMapper().readTree(r.getString(1)).path("payload").path("itens");assertEquals(1,itens.size());assertEquals(5,itens.get(0).path("quantidade").asInt());}}
 }
 @Test void cobrancaParcialUsaPrimeirasLinhasEExcessoDiverge()throws Exception{
  var db=fonte();MigracoesBilling.aplicar(db);var orcamentos=new OrcamentoRepository(db);var json=new ObjectMapper();
  for(boolean consolidada:List.of(false,true))for(int usado:List.of(3,6)){
   UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),op=UUID.randomUUID();long id=orcamentos.criar(os,saga,1,"c",List.of(new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Filtro",2,new BigDecimal("10")),new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Filtro",3,new BigDecimal("20"))));orcamentos.decidir(id,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO);
   var n=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("version",consolidada?3:2).put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId","c");var p=n.putObject("payload").put("operationId",op.toString());
   if(consolidada){p.putArray("orcamentos").addObject().put("orcamentoId",id).put("orcamentoVersao",1).putArray("pecasUtilizadas").addObject().put("pecaId",1).put("quantidade",usado);new CobrancaConsolidadaRepository(db).solicitar(n);}
   else{p.put("orcamentoId",id).put("orcamentoVersao",1).putArray("pecasUtilizadas").addObject().put("pecaId",1).put("quantidade",usado);new CobrancaRepository(db).solicitar(n);}
   String tabela=consolidada?"billing_cobrancas_consolidadas":"billing_cobrancas";try(var c=db.getConnection();var q=c.prepareStatement("SELECT status,valor FROM "+tabela+" WHERE operacao_id=?")){q.setObject(1,op);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(usado==3?"APURADA":"DIVERGENCIA_APURACAO",r.getString(1));if(usado==3)assertEquals(0,new BigDecimal("40.00").compareTo(r.getBigDecimal(2)));else assertNull(r.getBigDecimal(2));}}
  }
 }
 private static PGSimpleDataSource fonte(){var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());return db;}
 private static ConnectionFactory factory(){var f=new ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");return f;}
}
