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

/** Publica a intenção de envio de links sem bloquear as demais outboxes. */
public final class PublicadorNotificacaoLinkRabbit {
    private final DataSource banco;private final ConnectionFactory rabbit;private final long timeout;
    public PublicadorNotificacaoLinkRabbit(DataSource banco,ConnectionFactory rabbit,long timeout){this.banco=Objects.requireNonNull(banco);this.rabbit=Objects.requireNonNull(rabbit);if(timeout<=0)throw new IllegalArgumentException();this.timeout=timeout;}
    public boolean publicarUm()throws SQLException,IOException,TimeoutException,InterruptedException{
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            UUID id;String corpo,correlacao;boolean elegivel;
            try(var q=c.prepareStatement("SELECT n.mensagem_id,n.correlation_id,jsonb_build_object('messageId',n.mensagem_id,'type','SolicitarNotificacao','version',2,'occurredAt',n.criado_em,'correlationId',n.correlation_id,'causationId',n.link_id,'sagaId',n.saga_id,'osId',n.os_id,'payload',n.payload)::text,(l.status='PENDENTE' AND l.expira_em>clock_timestamp() AND o.status='AGUARDANDO_APROVACAO') FROM billing_notificacoes_link n JOIN billing_links_decisao l ON l.id=n.link_id JOIN billing_orcamentos o ON o.id=n.orcamento_id WHERE n.publicado_em IS NULL AND n.cancelado_em IS NULL ORDER BY n.criado_em,n.mensagem_id FOR UPDATE OF n SKIP LOCKED LIMIT 1")){try(var r=q.executeQuery()){if(!r.next()){c.commit();return false;}id=r.getObject(1,UUID.class);correlacao=r.getString(2);corpo=r.getString(3);elegivel=r.getBoolean(4);}}
            if(!elegivel){try(var q=c.prepareStatement("UPDATE billing_notificacoes_link SET cancelado_em=clock_timestamp() WHERE mensagem_id=?")){q.setObject(1,id);q.executeUpdate();}c.commit();return true;}
            try(var conexao=rabbit.newConnection();var canal=conexao.createChannel()){
                canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,exchange,key,props,body)->devolvida.set(true));
                var props=new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").messageId(id.toString()).type("SolicitarNotificacao").correlationId(correlacao).build();
                canal.basicPublish("dgcar.comandos.v1","notification.enviar.v1",true,props,corpo.getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Notificação sem rota");
            }
            try(var q=c.prepareStatement("UPDATE billing_notificacoes_link SET publicado_em=CURRENT_TIMESTAMP WHERE mensagem_id=?")){q.setObject(1,id);q.executeUpdate();}c.commit();return true;
        }catch(SQLException|IOException|TimeoutException|InterruptedException|RuntimeException ex){try{c.rollback();}catch(SQLException e){ex.addSuppressed(e);}if(ex instanceof InterruptedException)Thread.currentThread().interrupt();throw ex;}}
    }
}
