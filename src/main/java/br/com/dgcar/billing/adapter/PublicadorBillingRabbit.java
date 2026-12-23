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

public final class PublicadorBillingRabbit {
    public static final String EXCHANGE="dgcar.eventos.v1", ROTA="billing.orcamento.v2";
    private final DataSource ds; private final ConnectionFactory rabbit; private final long timeout;
    public PublicadorBillingRabbit(DataSource ds, ConnectionFactory rabbit, long timeout) {
        this.ds=Objects.requireNonNull(ds);this.rabbit=Objects.requireNonNull(rabbit);
        if(timeout<=0)throw new IllegalArgumentException("Timeout inválido");this.timeout=timeout;
    }
    public boolean publicarUm() throws SQLException, IOException, TimeoutException, InterruptedException {
        return publicarNovo() || republicarUm();
    }
    private boolean publicarNovo() throws SQLException, IOException, TimeoutException, InterruptedException {
        prepararUm();
        try(var c=ds.getConnection()){c.setAutoCommit(false);
            try {
                UUID id;String tipo,corpo;
                try(var q=c.prepareStatement("""
                    SELECT b.id,b.tipo,b.conteudo_publicacao
                    FROM billing_outbox b WHERE b.publicado_em IS NULL AND b.conteudo_publicacao IS NOT NULL
                    ORDER BY b.criado_em,b.id FOR UPDATE OF b SKIP LOCKED LIMIT 1
                    """)){try(var r=q.executeQuery()){if(!r.next()){c.commit();return false;}id=r.getObject(1,UUID.class);tipo=r.getString(2);corpo=r.getString(3);}}
                try(var conexao=rabbit.newConnection();var canal=conexao.createChannel()) {
                    canal.confirmSelect();var devolvida=new AtomicBoolean();
                    canal.addReturnListener((code,text,ex,key,props,body)->devolvida.set(true));
                    var props=new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").messageId(id.toString()).type(tipo).build();
                    canal.basicPublish(EXCHANGE,ROTA,true,props,corpo.getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(timeout);
                    if(devolvida.get())throw new IOException("Evento sem rota para consumidor");
                }
                try(var q=c.prepareStatement("UPDATE billing_outbox SET publicado_em=CURRENT_TIMESTAMP WHERE id=?")){q.setObject(1,id);q.executeUpdate();}
                c.commit();return true;
            }catch(SQLException|IOException|TimeoutException|InterruptedException|RuntimeException e){try{c.rollback();}catch(SQLException x){e.addSuppressed(x);}if(e instanceof InterruptedException)Thread.currentThread().interrupt();throw e;}
        }
    }
    boolean republicarUm()throws SQLException,IOException,TimeoutException,InterruptedException{
        try(var c=ds.getConnection()){c.setAutoCommit(false);try{
            UUID operacao,id;String corpo;
            try(var q=c.prepareStatement("SELECT r.operacao_id,b.id,b.conteudo_publicacao FROM billing_republicacoes_geracao r JOIN billing_outbox b ON b.id=r.evento_id WHERE r.publicada_em IS NULL AND b.tipo='OrcamentoGerado' AND b.publicado_em IS NOT NULL AND b.conteudo_publicacao IS NOT NULL ORDER BY r.solicitada_em,r.operacao_id FOR UPDATE OF r SKIP LOCKED LIMIT 1")){try(var r=q.executeQuery()){if(!r.next()){c.commit();return false;}operacao=r.getObject(1,UUID.class);id=r.getObject(2,UUID.class);corpo=r.getString(3);}}
            try(var conexao=rabbit.newConnection();var canal=conexao.createChannel()){
                canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,ex,key,props,body)->devolvida.set(true));
                var props=new AMQP.BasicProperties.Builder().deliveryMode(2).contentType("application/json").messageId(id.toString()).type("OrcamentoGerado").build();
                canal.basicPublish(EXCHANGE,ROTA,true,props,corpo.getBytes(StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Evento sem rota para consumidor");
            }
            try(var q=c.prepareStatement("UPDATE billing_republicacoes_geracao SET publicada_em=CURRENT_TIMESTAMP WHERE operacao_id=?")){q.setObject(1,operacao);q.executeUpdate();}c.commit();return true;
        }catch(SQLException|IOException|TimeoutException|InterruptedException|RuntimeException ex){try{c.rollback();}catch(SQLException e){ex.addSuppressed(e);}if(ex instanceof InterruptedException)Thread.currentThread().interrupt();throw ex;}}
    }
    /** Persiste o corpo antes de qualquer envio, inclusive se a publicação falhar. */
    boolean prepararUm()throws SQLException{
        try(var c=ds.getConnection()){c.setAutoCommit(false);try{
            UUID id;String corpo;
            try(var q=c.prepareStatement("""
                SELECT b.id,jsonb_build_object('messageId',b.id,'type',b.tipo,'version',2,
                  'occurredAt',b.criado_em,'correlationId',o.correlation_id,'causationId',b.causation_id,
                  'sagaId',o.saga_id,'osId',o.os_id,'payload',jsonb_build_object('orcamentoId',o.id,
                  'orcamentoVersao',o.versao,'itens',COALESCE((SELECT jsonb_agg(jsonb_build_object('pecaId',agrupado.referencia_id,
                    'quantidade',agrupado.quantidade) ORDER BY agrupado.referencia_id) FROM (SELECT i.referencia_id,sum(i.quantidade)::bigint AS quantidade FROM billing_orcamento_itens i
                    WHERE i.orcamento_id=o.id AND i.tipo='PECA' GROUP BY i.referencia_id) agrupado),'[]'::jsonb)))::text
                FROM billing_outbox b JOIN billing_orcamentos o ON o.id=b.orcamento_id
                WHERE b.publicado_em IS NULL AND b.conteudo_publicacao IS NULL
                ORDER BY b.criado_em,b.id FOR UPDATE OF b SKIP LOCKED LIMIT 1
                """)){try(var r=q.executeQuery()){if(!r.next()){c.commit();return false;}id=r.getObject(1,UUID.class);corpo=r.getString(2);}}
            try(var q=c.prepareStatement("UPDATE billing_outbox SET conteudo_publicacao=? WHERE id=? AND conteudo_publicacao IS NULL")){q.setString(1,corpo);q.setObject(2,id);if(q.executeUpdate()!=1)throw new SQLException("Falha ao preparar evento");}
            c.commit();return true;
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException e){ex.addSuppressed(e);}throw ex;}}
    }
}
