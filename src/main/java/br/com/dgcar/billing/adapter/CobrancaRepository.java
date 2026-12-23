package br.com.dgcar.billing.adapter;
import com.fasterxml.jackson.databind.JsonNode;
import java.sql.SQLException;
import java.math.BigDecimal;
import java.util.HashMap;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
import javax.sql.DataSource;
public final class CobrancaRepository {
 private final DataSource db;public CobrancaRepository(DataSource db){this.db=java.util.Objects.requireNonNull(db);}
 DataSource dataSource(){return db;}
 public void solicitar(JsonNode n)throws SQLException{
  UUID mensagem=UUID.fromString(n.path("messageId").asText()),saga=UUID.fromString(n.path("sagaId").asText()),os=UUID.fromString(n.path("osId").asText()),operacao=UUID.fromString(n.path("payload").path("operationId").asText());
  long orcamento=n.path("payload").path("orcamentoId").longValue();int versao=n.path("payload").path("orcamentoVersao").intValue();String corr=n.path("correlationId").asText();
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   try(var q=c.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?::text,0))")){q.setObject(1,os);q.execute();}
   try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM billing_cobrancas_consolidadas WHERE os_id=?)")){q.setObject(1,os);try(var r=q.executeQuery()){r.next();if(r.getBoolean(1))throw new IllegalArgumentException("OS já possui cobrança consolidada");}}
   try(var q=c.prepareStatement("INSERT INTO billing_inbox_cobrancas(mensagem_id,conteudo) VALUES (?,CAST(? AS jsonb)) ON CONFLICT DO NOTHING")){
    q.setObject(1,mensagem);q.setString(2,n.toString());if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM billing_inbox_cobrancas WHERE mensagem_id=?")){v.setString(1,n.toString());v.setObject(2,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Mensagem conflitante");}}c.commit();return;}
   }
   UUID cobranca=UUID.randomUUID();boolean criada=true;
   try(var q=c.prepareStatement("""
    INSERT INTO billing_cobrancas(id,operacao_id,orcamento_id,orcamento_versao,os_id,saga_id,correlation_id,valor,status)
    SELECT ?,?,o.id,o.versao,o.os_id,o.saga_id,?,NULL,'AGUARDANDO_APURACAO'
    FROM billing_orcamentos o WHERE o.id=? AND o.versao=? AND o.os_id=? AND o.saga_id=? AND o.status='APROVADO'
    ON CONFLICT(operacao_id) DO NOTHING RETURNING id
    """)){
    q.setObject(1,cobranca);q.setObject(2,operacao);q.setString(3,corr);q.setLong(4,orcamento);q.setInt(5,versao);q.setObject(6,os);q.setObject(7,saga);
    try(var r=q.executeQuery()){if(!r.next()){criada=false;
     try(var v=c.prepareStatement("SELECT id,orcamento_id=? AND orcamento_versao=? AND os_id=? AND saga_id=? AND correlation_id=? FROM billing_cobrancas WHERE operacao_id=?")){
      v.setLong(1,orcamento);v.setInt(2,versao);v.setObject(3,os);v.setObject(4,saga);v.setString(5,corr);v.setObject(6,operacao);try(var x=v.executeQuery()){if(!x.next()||!x.getBoolean(2))throw new IllegalArgumentException("Cobrança incompatível");cobranca=x.getObject(1,UUID.class);}
     }
    }}
   }
   if(!criada){try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM billing_inbox_cobrancas WHERE cobranca_id=? AND conteudo->'payload'=CAST(? AS jsonb)->'payload' AND conteudo->'version'=CAST(? AS jsonb)->'version')")){q.setObject(1,cobranca);q.setString(2,n.toString());q.setString(3,n.toString());try(var r=q.executeQuery()){r.next();if(!r.getBoolean(1))throw new IllegalArgumentException("Operação de cobrança conflitante");}}}
   if(criada&&n.path("version").asInt()==2)apurar(c,cobranca,orcamento,n.path("payload").path("pecasUtilizadas"));
   try(var q=c.prepareStatement("UPDATE billing_inbox_cobrancas SET cobranca_id=? WHERE mensagem_id=?")){q.setObject(1,cobranca);q.setObject(2,mensagem);q.executeUpdate();}
   if(criada&&n.path("version").asInt()==2)try(var q=c.prepareStatement("INSERT INTO billing_outbox_cobranca_individual(id,cobranca_id,causation_id) VALUES (?,?,?)")){q.setObject(1,UUID.randomUUID());q.setObject(2,cobranca);q.setObject(3,mensagem);q.executeUpdate();}
   c.commit();
  }catch(SQLException e){c.rollback();if("23505".equals(e.getSQLState()))throw new IllegalArgumentException("Cobrança duplicada",e);throw e;}catch(RuntimeException e){c.rollback();throw e;}}
 }
 private static void apurar(java.sql.Connection c,UUID cobranca,long orcamento,JsonNode pecas)throws SQLException{
  if(!pecas.isArray()||pecas.size()>500)throw new IllegalArgumentException("Peças inválidas");
  var usadas=new HashMap<Long,Integer>();
  for(var item:pecas){var id=item.path("pecaId");var qtd=item.path("quantidade");if(!id.isIntegralNumber()||!id.canConvertToLong()||id.longValue()<=0||!qtd.isIntegralNumber()||!qtd.canConvertToInt()||qtd.intValue()<=0||usadas.putIfAbsent(id.longValue(),qtd.intValue())!=null)throw new IllegalArgumentException("Peças inválidas");}
  var json=new ObjectMapper();var detalhe=json.createObjectNode();var itens=detalhe.putArray("itens");BigDecimal total=BigDecimal.ZERO;boolean divergencia=false;
  try(var q=c.prepareStatement("SELECT tipo,referencia_id,descricao,quantidade,preco_unitario FROM billing_orcamento_itens WHERE orcamento_id=? ORDER BY linha_id")){
   q.setLong(1,orcamento);try(var r=q.executeQuery()){while(r.next()){
    String tipo=r.getString(1);long id=r.getLong(2);int aprovada=r.getInt(4);int quantidade=aprovada;if("PECA".equals(tipo)){int restante=usadas.getOrDefault(id,0);quantidade=Math.min(restante,aprovada);if(restante==quantidade)usadas.remove(id);else usadas.put(id,restante-quantidade);}
    BigDecimal preco=r.getBigDecimal(5),subtotal=preco.multiply(BigDecimal.valueOf(quantidade));total=total.add(subtotal);
    itens.addObject().put("tipo",tipo).put("referenciaId",id).put("descricao",r.getString(3)).put("quantidadeAprovada",aprovada).put("quantidadeApurada",quantidade).put("precoUnitario",preco).put("subtotal",subtotal);
   }}
  }
  if(!usadas.isEmpty()||total.precision()>18)divergencia=true;
  detalhe.set("pecasUtilizadas",pecas.deepCopy());detalhe.put("resultado",divergencia?"DIVERGENCIA_APURACAO":"APURADA");
  try(var q=c.prepareStatement("UPDATE billing_cobrancas SET status=?,valor=?,apuracao=CAST(? AS jsonb) WHERE id=?")){q.setString(1,divergencia?"DIVERGENCIA_APURACAO":"APURADA");if(divergencia)q.setNull(2,java.sql.Types.NUMERIC);else q.setBigDecimal(2,total);q.setString(3,detalhe.toString());q.setObject(4,cobranca);q.executeUpdate();}
 }
}
