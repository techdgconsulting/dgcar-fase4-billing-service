package br.com.dgcar.billing.adapter;

import br.com.dgcar.billing.domain.ItemOrcamento;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class RecuperacaoResultadosTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void recuperaSomenteOrigensUnicasEValidadas()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());Flyway.configure().dataSource(db).target("7").load().migrate();var budgets=new OrcamentoRepository(db);var json=new ObjectMapper();
  UUID individualUnica=null,consolidadaUnica=null;
  for(int caso=0;caso<4;caso++){
   UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),operacao=UUID.randomUUID(),cobranca=UUID.randomUUID();boolean consolidada=caso>=2,ambigua=caso%2==1;
    long orc=budgets.criar(os,saga,1,"c",List.of(new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,1,"Serviço",1,new BigDecimal("10.00"))));
    UUID decisao=UUID.randomUUID();
    try(var c=db.getConnection();var q=c.prepareStatement("UPDATE billing_orcamentos SET status='APROVADO' WHERE id=?")) { q.setLong(1,orc);assertEquals(1,q.executeUpdate()); }
    try(var c=db.getConnection();var q=c.prepareStatement("INSERT INTO billing_decisoes(operacao_id,orcamento_id,decisao) VALUES (?,?,'APROVADO')")) { q.setObject(1,decisao);q.setLong(2,orc);assertEquals(1,q.executeUpdate()); }
   if(!ambigua){if(consolidada)consolidadaUnica=cobranca;else individualUnica=cobranca;}
   try(var c=db.getConnection()){
    if(consolidada){try(var q=c.prepareStatement("INSERT INTO billing_cobrancas_consolidadas(id,operacao_id,os_id,saga_id,correlation_id,conteudo,valor,status,apuracao) VALUES (?,?,?,?,'c','{}',10,'APURADA','{}')")){q.setObject(1,cobranca);q.setObject(2,operacao);q.setObject(3,os);q.setObject(4,saga);q.executeUpdate();}}
    else{try(var q=c.prepareStatement("INSERT INTO billing_cobrancas(id,operacao_id,orcamento_id,orcamento_versao,os_id,saga_id,correlation_id,valor,status,apuracao) VALUES (?,?,?,1,?,?,'c',10,'APURADA','{}')")){q.setObject(1,cobranca);q.setObject(2,operacao);q.setLong(3,orc);q.setObject(4,os);q.setObject(5,saga);q.executeUpdate();}}
    for(int i=0;i<(ambigua?2:1);i++){UUID mensagem=UUID.randomUUID();var n=json.createObjectNode().put("messageId",mensagem.toString()).put("version",consolidada?3:2).put("osId",os.toString()).put("sagaId",saga.toString()).put("correlationId","c");n.putObject("payload").put("operationId",operacao.toString()).put("orcamentoId",orc).put("orcamentoVersao",1);String tabela=consolidada?"billing_inbox_cobrancas_consolidadas":"billing_inbox_cobrancas";
     if(consolidada)try(var q=c.prepareStatement("UPDATE billing_cobrancas_consolidadas SET conteudo=CAST(? AS jsonb) WHERE id=?")){q.setString(1,n.path("payload").toString());q.setObject(2,cobranca);q.executeUpdate();}
     try(var q=c.prepareStatement("INSERT INTO "+tabela+"(mensagem_id,conteudo,cobranca_id) VALUES (?,CAST(? AS jsonb),?)")){q.setObject(1,mensagem);q.setString(2,n.toString());q.setObject(3,cobranca);q.executeUpdate();}}
   }
  }
  MigracoesBilling.aplicar(db);MigracoesBilling.aplicar(db);
  try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT (SELECT count(*) FROM billing_outbox_cobranca_individual),(SELECT count(*) FROM billing_outbox_cobranca_consolidada)")){assertTrue(r.next());assertEquals(1,r.getInt(1));assertEquals(1,r.getInt(2));}
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT (SELECT cobranca_id FROM billing_outbox_cobranca_individual LIMIT 1),(SELECT cobranca_id FROM billing_outbox_cobranca_consolidada LIMIT 1)")){try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(individualUnica,r.getObject(1,UUID.class));assertEquals(consolidadaUnica,r.getObject(2,UUID.class));}}
 }
}
