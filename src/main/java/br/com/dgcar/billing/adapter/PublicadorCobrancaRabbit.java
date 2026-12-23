package br.com.dgcar.billing.adapter;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;

public final class PublicadorCobrancaRabbit {
 public static final String EXCHANGE="dgcar.eventos.v1",ROTA="billing.cobranca.apuracao.v1";
 private final DataSource db;private final ConnectionFactory rabbit;private final long timeout;
 public PublicadorCobrancaRabbit(DataSource db,ConnectionFactory rabbit,long timeout){this.db=Objects.requireNonNull(db);this.rabbit=Objects.requireNonNull(rabbit);if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
 public boolean publicarUm()throws SQLException,IOException,TimeoutException,InterruptedException{
  return publicar(false);
 }
 public boolean publicarIndividual()throws SQLException,IOException,TimeoutException,InterruptedException{
  return publicar(true);
 }
 private boolean publicar(boolean individual)throws SQLException,IOException,TimeoutException,InterruptedException{
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID id;String tipo,corpo;
   String tabela=individual?"billing_outbox_cobranca_individual":"billing_outbox_cobranca_consolidada";
   String cobrancas=individual?"billing_cobrancas":"billing_cobrancas_consolidadas";
   try(var q=c.prepareStatement("""
    SELECT b.id,CASE WHEN x.status='APURADA' THEN 'CobrancaApurada' ELSE 'CobrancaDivergente' END,
    jsonb_build_object('messageId',b.id,'type',CASE WHEN x.status='APURADA' THEN 'CobrancaApurada' ELSE 'CobrancaDivergente' END,
      'version',1,'occurredAt',b.criado_em,'correlationId',x.correlation_id,'causationId',b.causation_id,
      'sagaId',x.saga_id,'osId',x.os_id,'payload',jsonb_build_object('cobrancaId',x.id,'operationId',x.operacao_id,'valor',x.valor))::text
    FROM %s b JOIN %s x ON x.id=b.cobranca_id
    WHERE b.publicado_em IS NULL ORDER BY b.criado_em,b.id LIMIT 1 FOR UPDATE OF b SKIP LOCKED
    """.formatted(tabela,cobrancas))){try(var r=q.executeQuery()){if(!r.next()){c.commit();return false;}id=r.getObject(1,UUID.class);tipo=r.getString(2);corpo=r.getString(3);}}
   try(var con=rabbit.newConnection();var canal=con.createChannel()){
    canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,exchange,key,props,body)->devolvida.set(true));
    var props=new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").messageId(id.toString()).type(tipo).build();
    canal.basicPublish(EXCHANGE,ROTA,true,props,corpo.getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Evento sem rota");
   }
   try(var q=c.prepareStatement("UPDATE "+tabela+" SET publicado_em=CURRENT_TIMESTAMP WHERE id=?")){q.setObject(1,id);q.executeUpdate();}c.commit();return true;
  }catch(SQLException|IOException|TimeoutException|InterruptedException|RuntimeException e){c.rollback();if(e instanceof InterruptedException)Thread.currentThread().interrupt();throw e;}}
 }
}
