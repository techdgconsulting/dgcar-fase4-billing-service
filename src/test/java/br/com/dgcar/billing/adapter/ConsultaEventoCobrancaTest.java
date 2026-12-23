package br.com.dgcar.billing.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class ConsultaEventoCobrancaTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void consultaPreservaEventoPublicadoEIdentificadores()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesBilling.aplicar(db);var j=new ObjectMapper();UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),op=UUID.randomUUID(),msg=UUID.randomUUID();var n=j.createObjectNode().put("messageId",msg.toString()).put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId",UUID.randomUUID().toString());n.putObject("payload").put("operationId",op.toString()).put("responsavelId",UUID.randomUUID().toString()).put("motivo","acordo").put("valor",new BigDecimal("123.45"));new CobrancaCancelamentoRepository(db).solicitar(n);
  var dados=j.readTree(new OrcamentoRepository(db).consultarCobrancasDaOs(os));var evento=dados.path("cobrancas").get(0).path("evento");assertEquals("CobrancaApurada",evento.path("type").asText());assertEquals(msg.toString(),evento.path("causationId").asText());assertEquals(op.toString(),evento.path("payload").path("operationId").asText());
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT jsonb_build_object('messageId',b.id,'type',CASE WHEN x.status='APURADA' THEN 'CobrancaApurada' ELSE 'CobrancaDivergente' END,'version',1,'occurredAt',b.criado_em,'correlationId',x.correlation_id,'causationId',b.causation_id,'sagaId',x.saga_id,'osId',x.os_id,'payload',jsonb_build_object('cobrancaId',x.id,'operationId',x.operacao_id,'valor',x.valor))::text FROM billing_outbox_cobranca_consolidada b JOIN billing_cobrancas_consolidadas x ON x.id=b.cobranca_id WHERE x.operacao_id=?")){q.setObject(1,op);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(j.readTree(r.getString(1)),evento);}}
 }
}
