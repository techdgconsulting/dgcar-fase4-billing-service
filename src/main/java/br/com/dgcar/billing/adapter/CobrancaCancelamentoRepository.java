package br.com.dgcar.billing.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Registra cobrança de cancelamento pelo valor aprovado pelo responsável no OS. */
public final class CobrancaCancelamentoRepository {
 private final DataSource db;
 public CobrancaCancelamentoRepository(DataSource db){this.db=Objects.requireNonNull(db);}
 public void solicitar(JsonNode n)throws SQLException{
  var p=n.path("payload");UUID mensagem=UUID.fromString(n.path("messageId").asText()),saga=UUID.fromString(n.path("sagaId").asText()),os=UUID.fromString(n.path("osId").asText()),operacao=UUID.fromString(p.path("operationId").asText());UUID.fromString(p.path("responsavelId").asText());
  String corr=n.path("correlationId").asText(),motivo=p.path("motivo").asText();if(!p.isObject()||p.size()!=4||!p.path("motivo").isTextual()||!p.path("valor").isNumber()||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim())||corr.isBlank()||corr.length()>128)throw new IllegalArgumentException("Cobrança inválida");
  BigDecimal valor=p.path("valor").decimalValue();if(valor.signum()<=0||valor.compareTo(new BigDecimal("999999999999.99"))>0)throw new IllegalArgumentException("Valor inválido");try{valor=valor.setScale(2,RoundingMode.UNNECESSARY);}catch(ArithmeticException e){throw new IllegalArgumentException("Valor inválido",e);}
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   try(var q=c.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?::text,0))")){q.setObject(1,os);q.execute();}
   try(var q=c.prepareStatement("INSERT INTO billing_inbox_cobrancas_consolidadas(mensagem_id,conteudo) VALUES (?,CAST(? AS jsonb)) ON CONFLICT DO NOTHING")){q.setObject(1,mensagem);q.setString(2,n.toString());if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM billing_inbox_cobrancas_consolidadas WHERE mensagem_id=?")){v.setString(1,n.toString());v.setObject(2,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Mensagem conflitante");}}c.commit();return;}}
   try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM billing_cobrancas WHERE os_id=?)")){q.setObject(1,os);try(var r=q.executeQuery()){r.next();if(r.getBoolean(1))throw new IllegalArgumentException("OS possui cobrança anterior");}}
   UUID cobranca=UUID.randomUUID();boolean criada;
   try(var q=c.prepareStatement("INSERT INTO billing_cobrancas_consolidadas(id,operacao_id,os_id,saga_id,correlation_id,conteudo,valor,status,apuracao) VALUES (?,?,?,?,?,CAST(? AS jsonb),?,'APURADA',jsonb_build_object('origem','DECISAO_CANCELAMENTO','responsavelId',?::text,'motivo',?::text)) ON CONFLICT(operacao_id) DO NOTHING RETURNING id")){q.setObject(1,cobranca);q.setObject(2,operacao);q.setObject(3,os);q.setObject(4,saga);q.setString(5,corr);q.setString(6,n.toString());q.setBigDecimal(7,valor);q.setString(8,p.path("responsavelId").asText());q.setString(9,motivo);try(var r=q.executeQuery()){criada=r.next();}}
   if(!criada){try(var q=c.prepareStatement("SELECT id,os_id=? AND saga_id=? AND correlation_id=? AND conteudo->'payload'=CAST(? AS jsonb)->'payload' FROM billing_cobrancas_consolidadas WHERE operacao_id=?")){q.setObject(1,os);q.setObject(2,saga);q.setString(3,corr);q.setString(4,n.toString());q.setObject(5,operacao);try(var r=q.executeQuery()){if(!r.next()||!r.getBoolean(2))throw new IllegalArgumentException("Operação conflitante");cobranca=r.getObject(1,UUID.class);}}}
   try(var q=c.prepareStatement("UPDATE billing_inbox_cobrancas_consolidadas SET cobranca_id=? WHERE mensagem_id=?")){q.setObject(1,cobranca);q.setObject(2,mensagem);q.executeUpdate();}
   if(criada)try(var q=c.prepareStatement("INSERT INTO billing_outbox_cobranca_consolidada(id,cobranca_id,causation_id) VALUES (?,?,?)")){q.setObject(1,UUID.randomUUID());q.setObject(2,cobranca);q.setObject(3,mensagem);q.executeUpdate();}
   c.commit();
  }catch(SQLException e){c.rollback();if("23505".equals(e.getSQLState()))throw new IllegalArgumentException("Cobrança duplicada",e);throw e;}catch(RuntimeException e){c.rollback();throw e;}}
 }
}
