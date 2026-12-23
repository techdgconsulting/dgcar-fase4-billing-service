package br.com.dgcar.billing.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;

public final class PagamentoRabbit {
 public static final String COMMANDS="dgcar.comandos.v1",EVENTS="dgcar.eventos.v1",QUEUE="billing.pagamento.comandos.v1",FAILURES="billing.pagamento.falhas.v1",ROUTE="billing.pagamento.resultado.v1";
 private static final ObjectMapper JSON=new ObjectMapper().enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);private final DataSource db;private final ConnectionFactory rabbit;private final PagamentosSimulados pagamentos;private final long timeout;
 public PagamentoRabbit(DataSource db,ConnectionFactory rabbit,PagamentosSimulados pagamentos,long timeout){this.db=db;this.rabbit=rabbit;this.pagamentos=pagamentos;this.timeout=timeout;}
 public static void declarar(Channel c)throws IOException{c.exchangeDeclare(COMMANDS,"topic",true);c.exchangeDeclare(EVENTS,"topic",true);c.queueDeclare(QUEUE,true,false,false,null);c.queueDeclare(FAILURES,true,false,false,null);c.queueBind(QUEUE,COMMANDS,"billing.pagamento.solicitar.v1");}
 public boolean consumir()throws SQLException,IOException,TimeoutException,InterruptedException{
  try(var con=rabbit.newConnection();var canal=con.createChannel()){var entrega=canal.basicGet(QUEUE,false);if(entrega==null)return false;
   try{
    byte[] raw=entrega.getBody();if(raw.length>65536)throw new IllegalArgumentException();var n=JSON.readTree(raw);
    if(n==null||!"SolicitarPagamento".equals(n.path("type").asText())||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=1)throw new IllegalArgumentException();
    for(String field:new String[]{"messageId","sagaId","osId","causationId"})UUID.fromString(texto(n,field));Instant.parse(texto(n,"occurredAt"));if(texto(n,"correlationId").length()>128)throw new IllegalArgumentException();
    var p=n.path("payload");UUID.fromString(texto(p,"operationId"));UUID.fromString(texto(p,"cobrancaId"));String resultado=texto(p,"resultadoSimulado");if((!resultado.equals("approved")&&!resultado.equals("rejected"))||!p.path("valor").isNumber()||p.path("valor").decimalValue().signum()<=0)throw new IllegalArgumentException();
    try{pagamentos.solicitarComando(n);}catch(IllegalStateException e){throw new IllegalArgumentException(e);}catch(SQLException e){if("23505".equals(e.getSQLState()))throw new IllegalArgumentException(e);throw e;}
    canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);
   }catch(IllegalArgumentException|java.time.DateTimeException|com.fasterxml.jackson.core.JacksonException e){
    canal.confirmSelect();var returned=new AtomicBoolean();canal.addReturnListener((code,text,exch,key,props,body)->returned.set(true));canal.basicPublish("",FAILURES,true,new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").build(),entrega.getBody());canal.waitForConfirmsOrDie(timeout);if(returned.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);
   }return true;
  }
 }
 public boolean publicar()throws SQLException,IOException,TimeoutException,InterruptedException{
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID id;String tipo,corpo;
   try(var q=c.prepareStatement("""
    SELECT b.id,CASE WHEN p.status='APROVADO' THEN 'PagamentoAprovado' ELSE 'PagamentoRecusado' END,
     jsonb_build_object('messageId',b.id,'type',CASE WHEN p.status='APROVADO' THEN 'PagamentoAprovado' ELSE 'PagamentoRecusado' END,
      'version',1,'occurredAt',b.criado_em,'correlationId',p.correlation_id,'causationId',p.comando_id,
      'sagaId',p.saga_id,'osId',p.os_id,'payload',jsonb_build_object('operationId',p.operacao_id,'cobrancaId',p.cobranca_id,'valor',p.valor,'provedorId',p.provedor_id))::text
    FROM billing_outbox_resultado_pagamento b JOIN billing_pagamentos_simulados p ON p.operacao_id=b.operacao_id
    WHERE b.publicado_em IS NULL AND p.status IN ('APROVADO','RECUSADO') ORDER BY b.criado_em,b.id LIMIT 1 FOR UPDATE OF b SKIP LOCKED
    """)){try(var r=q.executeQuery()){if(!r.next()){c.commit();return false;}id=r.getObject(1,UUID.class);tipo=r.getString(2);corpo=r.getString(3);}}
   try(var con=rabbit.newConnection();var canal=con.createChannel()){canal.confirmSelect();var returned=new AtomicBoolean();canal.addReturnListener((code,text,exchange,key,props,body)->returned.set(true));var props=new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").messageId(id.toString()).type(tipo).build();canal.basicPublish(EVENTS,ROUTE,true,props,corpo.getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(timeout);if(returned.get())throw new IOException("Evento sem rota");}
   try(var q=c.prepareStatement("UPDATE billing_outbox_resultado_pagamento SET publicado_em=now() WHERE id=?")){q.setObject(1,id);q.executeUpdate();}c.commit();return true;
  }catch(SQLException|IOException|TimeoutException|InterruptedException|RuntimeException e){c.rollback();if(e instanceof InterruptedException)Thread.currentThread().interrupt();throw e;}}
 }
 private static String texto(com.fasterxml.jackson.databind.JsonNode n,String field){if(!n.path(field).isTextual()||n.path(field).textValue().isBlank())throw new IllegalArgumentException();return n.path(field).textValue();}
}
