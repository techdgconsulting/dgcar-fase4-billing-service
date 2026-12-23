package br.com.dgcar.billing.adapter;
import com.fasterxml.jackson.databind.*;
import com.rabbitmq.client.*;
import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
public final class ConsumidorCobrancaRabbit {
 public static final String EXCHANGE="dgcar.comandos.v1",ROTA="billing.cobranca.solicitar.v1",FILA="billing.cobranca.comandos.v1",FALHAS="billing.cobranca.falhas.v1";
 private static final ObjectMapper JSON=new ObjectMapper().enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);private final ConnectionFactory rabbit;private final CobrancaRepository repo;private final CobrancaConsolidadaRepository consolidada;private final CobrancaCancelamentoRepository cancelamento;private final long timeout;
 public ConsumidorCobrancaRabbit(ConnectionFactory rabbit,CobrancaRepository repo,long timeout){this.rabbit=Objects.requireNonNull(rabbit);this.repo=Objects.requireNonNull(repo);this.consolidada=new CobrancaConsolidadaRepository(repo.dataSource());this.cancelamento=new CobrancaCancelamentoRepository(repo.dataSource());if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public static void declarar(Channel c)throws IOException{c.exchangeDeclare(EXCHANGE,"topic",true);c.queueDeclare(FILA,true,false,false,null);c.queueDeclare(FALHAS,true,false,false,null);c.queueBind(FILA,EXCHANGE,ROTA);c.queueBind(FILA,EXCHANGE,"billing.cobranca.solicitar.v2");c.queueBind(FILA,EXCHANGE,"billing.cobranca.solicitar.v3");c.queueBind(FILA,EXCHANGE,"billing.cobranca.solicitar.v4");}
 public boolean consumirUm()throws IOException,TimeoutException,InterruptedException,SQLException{
  try(var c=rabbit.newConnection();var canal=c.createChannel()){var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
   try{processar(entrega.getBody());canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
   catch(IllegalArgumentException ex){canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,exch,key,props,body)->devolvida.set(true));canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).build(),entrega.getBody());canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}return true;
  }
 }
 private void processar(byte[] corpo)throws SQLException{
  if(corpo.length>65536)throw new IllegalArgumentException();try{
   var n=JSON.readTree(corpo);if(n==null||!"SolicitarCobranca".equals(texto(n,"type"))||!n.path("version").isIntegralNumber()||(n.path("version").intValue()<1||n.path("version").intValue()>4))throw new IllegalArgumentException();
   UUID.fromString(texto(n,"messageId"));UUID.fromString(texto(n,"sagaId"));UUID.fromString(texto(n,"osId"));UUID.fromString(texto(n,"causationId"));Instant.parse(texto(n,"occurredAt"));if(texto(n,"correlationId").length()>128)throw new IllegalArgumentException();
   var p=n.path("payload");UUID.fromString(texto(p,"operationId"));if(n.path("version").intValue()==4){cancelamento.solicitar(n);return;}if(n.path("version").intValue()==3){consolidada.solicitar(n);return;}numero(p,"orcamentoId");if(numero(p,"orcamentoVersao")>Integer.MAX_VALUE)throw new IllegalArgumentException();
   if(n.path("version").intValue()==2){var itens=p.path("pecasUtilizadas");if(!itens.isArray()||itens.size()>500)throw new IllegalArgumentException();var ids=new HashSet<Long>();for(var item:itens){long id=numero(item,"pecaId"),q=numero(item,"quantidade");if(q>Integer.MAX_VALUE||!ids.add(id))throw new IllegalArgumentException();}}
   repo.solicitar(n);
  }catch(SQLException e){throw e;}catch(IllegalArgumentException e){throw e;}catch(IOException|java.time.DateTimeException e){throw new IllegalArgumentException(e);}
 }
 private static String texto(JsonNode n,String c){if(!n.path(c).isTextual()||n.path(c).asText().isBlank())throw new IllegalArgumentException();return n.path(c).asText();}
 private static long numero(JsonNode n,String c){var v=n.path(c);if(!v.isIntegralNumber()||!v.canConvertToLong()||v.longValue()<=0)throw new IllegalArgumentException();return v.longValue();}
}
