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

@Testcontainers class ApuracaoCobrancaTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void apuraPrecosAprovadosERegistraDivergencias()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesBilling.aplicar(db);
  var orcamentos=new OrcamentoRepository(db);var repo=new CobrancaRepository(db);var json=new ObjectMapper();
  for(int caso=0;caso<4;caso++){
   UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),op=UUID.randomUUID();
   long id=orcamentos.criar(os,saga,1,"c",List.of(new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Peça",2,new BigDecimal("20.30")),new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,2,"Serviço",1,new BigDecimal("70.00"))));
   orcamentos.decidir(id,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO);
   var n=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("version",caso==3?1:2).put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId","c");
   var p=n.putObject("payload").put("operationId",op.toString()).put("orcamentoId",id).put("orcamentoVersao",1);
   if(caso!=3)p.putArray("pecasUtilizadas").addObject().put("pecaId",caso==2?99:1).put("quantidade",caso==1?3:1);
   repo.solicitar(n);repo.solicitar(n);
   var repetida=n.deepCopy();repetida.put("messageId",UUID.randomUUID().toString());repo.solicitar(repetida);
   if(caso==0){var conflitante=repetida.deepCopy();conflitante.put("messageId",UUID.randomUUID().toString());((com.fasterxml.jackson.databind.node.ObjectNode)conflitante.path("payload").path("pecasUtilizadas").get(0)).put("quantidade",2);assertThrows(IllegalArgumentException.class,()->repo.solicitar(conflitante));}
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT status,valor,apuracao FROM billing_cobrancas WHERE operacao_id=?")){q.setObject(1,op);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(caso==0?"APURADA":caso==3?"AGUARDANDO_APURACAO":"DIVERGENCIA_APURACAO",r.getString(1));if(caso==0)assertEquals(0,new BigDecimal("90.30").compareTo(r.getBigDecimal(2)));else assertNull(r.getBigDecimal(2));if(caso!=3)assertNotNull(r.getString(3));}}
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM billing_outbox_cobranca_individual b JOIN billing_cobrancas x ON x.id=b.cobranca_id WHERE x.operacao_id=?")){q.setObject(1,op);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(caso==3?0:1,r.getInt(1));}}
  }
 }
}
