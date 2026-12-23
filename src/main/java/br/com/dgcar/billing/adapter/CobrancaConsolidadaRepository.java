package br.com.dgcar.billing.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.UUID;
import javax.sql.DataSource;

/** Apura uma OS com preços preservados em cada orçamento aprovado. */
public final class CobrancaConsolidadaRepository {
 private static final ObjectMapper JSON=new ObjectMapper();private final DataSource db;
 public CobrancaConsolidadaRepository(DataSource db){this.db=java.util.Objects.requireNonNull(db);}
 public void solicitar(JsonNode n)throws SQLException{
  UUID mensagem=uuid(n,"messageId"),os=uuid(n,"osId"),saga=uuid(n,"sagaId"),operacao=uuid(n.path("payload"),"operationId");String corr=n.path("correlationId").asText();
  var orcamentos=n.path("payload").path("orcamentos");if(!orcamentos.isArray()||orcamentos.isEmpty()||orcamentos.size()>500||corr.isBlank()||corr.length()>128)throw new IllegalArgumentException("Solicitação inválida");
  var solicitados=new HashMap<Long,JsonNode>();int quantidadeTotal=0;
  for(var o:orcamentos){long id=numero(o,"orcamentoId"),v=numero(o,"orcamentoVersao");if(v>Integer.MAX_VALUE||solicitados.putIfAbsent(id,o)!=null)throw new IllegalArgumentException("Orçamento duplicado ou inválido");var pecas=o.path("pecasUtilizadas");if(!pecas.isArray()||(quantidadeTotal+=pecas.size())>500)throw new IllegalArgumentException("Peças inválidas");var ids=new HashSet<Long>();for(var p:pecas){long idPeca=numero(p,"pecaId"),quantidade=numero(p,"quantidade");if(quantidade>Integer.MAX_VALUE||!ids.add(idPeca))throw new IllegalArgumentException("Peça duplicada ou inválida");}}
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   try(var q=c.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?::text,0))")){q.setObject(1,os);q.execute();}
   try(var q=c.prepareStatement("INSERT INTO billing_inbox_cobrancas_consolidadas(mensagem_id,conteudo) VALUES (?,CAST(? AS jsonb)) ON CONFLICT DO NOTHING")){
    q.setObject(1,mensagem);q.setString(2,n.toString());if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM billing_inbox_cobrancas_consolidadas WHERE mensagem_id=?")){v.setString(1,n.toString());v.setObject(2,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Mensagem conflitante");}}c.commit();return;}
   }
   try(var q=c.prepareStatement("SELECT id,os_id=? AND saga_id=? AND correlation_id=? AND conteudo=CAST(? AS jsonb) FROM billing_cobrancas_consolidadas WHERE operacao_id=?")){
    q.setObject(1,os);q.setObject(2,saga);q.setString(3,corr);q.setString(4,n.path("payload").toString());q.setObject(5,operacao);try(var r=q.executeQuery()){if(r.next()){if(!r.getBoolean(2))throw new IllegalArgumentException("Operação conflitante");vincular(c,mensagem,r.getObject(1,UUID.class));c.commit();return;}}
   }
   try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM billing_cobrancas WHERE os_id=?) OR EXISTS(SELECT 1 FROM billing_cobrancas_consolidadas WHERE os_id=?)")){q.setObject(1,os);q.setObject(2,os);try(var r=q.executeQuery()){r.next();if(r.getBoolean(1))throw new IllegalArgumentException("OS já possui cobrança");}}
   var detalhe=JSON.createObjectNode();var detalhes=detalhe.putArray("orcamentos");BigDecimal total=BigDecimal.ZERO;boolean divergencia=false;var aprovados=new HashSet<Long>();
   try(var q=c.prepareStatement("SELECT id,versao FROM billing_orcamentos WHERE os_id=? AND saga_id=? AND status='APROVADO' ORDER BY id FOR SHARE")){
    q.setObject(1,os);q.setObject(2,saga);try(var r=q.executeQuery()){while(r.next()){
     long id=r.getLong(1);int versao=r.getInt(2);aprovados.add(id);var solicitado=solicitados.get(id);if(solicitado==null||solicitado.path("orcamentoVersao").intValue()!=versao){divergencia=true;continue;}
     var usadas=new HashMap<Long,Integer>();for(var p:solicitado.path("pecasUtilizadas"))usadas.put(p.path("pecaId").longValue(),p.path("quantidade").intValue());
     var orc=detalhes.addObject().put("orcamentoId",id).put("orcamentoVersao",versao);var itens=orc.putArray("itens");
     try(var i=c.prepareStatement("SELECT tipo,referencia_id,descricao,quantidade,preco_unitario FROM billing_orcamento_itens WHERE orcamento_id=? ORDER BY linha_id")){
      i.setLong(1,id);try(var x=i.executeQuery()){while(x.next()){
       String tipo=x.getString(1);long ref=x.getLong(2);int aprovada=x.getInt(4);int qtd=aprovada;if("PECA".equals(tipo)){int restante=usadas.getOrDefault(ref,0);qtd=Math.min(restante,aprovada);if(restante==qtd)usadas.remove(ref);else usadas.put(ref,restante-qtd);}
       BigDecimal preco=x.getBigDecimal(5),subtotal=preco.multiply(BigDecimal.valueOf(qtd));total=total.add(subtotal);itens.addObject().put("tipo",tipo).put("referenciaId",ref).put("descricao",x.getString(3)).put("quantidadeAprovada",aprovada).put("quantidadeApurada",qtd).put("precoUnitario",preco).put("subtotal",subtotal);
      }}
     }if(!usadas.isEmpty())divergencia=true;
    }}
   }
   if(!aprovados.equals(solicitados.keySet())||total.precision()>18)divergencia=true;
   detalhe.put("resultado",divergencia?"DIVERGENCIA_APURACAO":"APURADA");UUID cobranca=UUID.randomUUID();
   try(var q=c.prepareStatement("INSERT INTO billing_cobrancas_consolidadas(id,operacao_id,os_id,saga_id,correlation_id,conteudo,valor,status,apuracao) VALUES (?,?,?,?,?,CAST(? AS jsonb),?,?,CAST(? AS jsonb))")){
    q.setObject(1,cobranca);q.setObject(2,operacao);q.setObject(3,os);q.setObject(4,saga);q.setString(5,corr);q.setString(6,n.path("payload").toString());if(divergencia)q.setNull(7,java.sql.Types.NUMERIC);else q.setBigDecimal(7,total);q.setString(8,divergencia?"DIVERGENCIA_APURACAO":"APURADA");q.setString(9,detalhe.toString());q.executeUpdate();}
   vincular(c,mensagem,cobranca);
   try(var q=c.prepareStatement("INSERT INTO billing_outbox_cobranca_consolidada(id,cobranca_id,causation_id) VALUES (?,?,?)")){q.setObject(1,UUID.randomUUID());q.setObject(2,cobranca);q.setObject(3,mensagem);q.executeUpdate();}
   c.commit();
  }catch(SQLException e){c.rollback();if("23505".equals(e.getSQLState()))throw new IllegalArgumentException("Cobrança duplicada",e);throw e;}catch(RuntimeException e){c.rollback();throw e;}}
 }
 private static void vincular(java.sql.Connection c,UUID mensagem,UUID cobranca)throws SQLException{try(var q=c.prepareStatement("UPDATE billing_inbox_cobrancas_consolidadas SET cobranca_id=? WHERE mensagem_id=?")){q.setObject(1,cobranca);q.setObject(2,mensagem);q.executeUpdate();}}
 private static long numero(JsonNode n,String nome){var x=n.path(nome);if(!x.isIntegralNumber()||!x.canConvertToLong()||x.longValue()<=0)throw new IllegalArgumentException("Número inválido");return x.longValue();}
 private static UUID uuid(JsonNode n,String nome){return UUID.fromString(n.path(nome).asText());}
}
