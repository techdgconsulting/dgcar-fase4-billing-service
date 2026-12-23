package br.com.dgcar.billing.adapter;

import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Persistência interna de links. A emissão e entrega pública são responsabilidades adicionais. */
public final class LinkDecisaoRepository {
    public enum Resultado { APLICADA, INEXISTENTE, INVALIDA, EXPIRADA, ORCAMENTO_INDISPONIVEL }
    public record EstadoNotificacao(UUID mensagemId,long orcamentoId,UUID osId,java.time.Instant criadaEm,java.time.Instant publicadaEm,java.time.Instant canceladaEm) {}
    private final DataSource banco;
    public LinkDecisaoRepository(DataSource banco){this.banco=Objects.requireNonNull(banco);}
    private static void validarHash(String hash){if(hash==null||!hash.matches("[0-9a-f]{64}"))throw new IllegalArgumentException("Identificador de link inválido");}

    public EstadoNotificacao consultarNotificacao(UUID mensagem)throws SQLException{
        Objects.requireNonNull(mensagem);
        try(var c=banco.getConnection();var q=c.prepareStatement("SELECT orcamento_id,os_id,criado_em,publicado_em,cancelado_em FROM billing_notificacoes_link WHERE mensagem_id=?")){
            q.setObject(1,mensagem);try(var r=q.executeQuery()){if(!r.next())return null;var publicada=r.getTimestamp(4);var cancelada=r.getTimestamp(5);return new EstadoNotificacao(mensagem,r.getLong(1),r.getObject(2,UUID.class),r.getTimestamp(3).toInstant(),publicada==null?null:publicada.toInstant(),cancelada==null?null:cancelada.toInstant());}
        }
    }

    /** Substitui o link pendente por um novo, com prazo padrão da Fase 3 de 48 horas. */
    public void registrar(UUID id,long orcamento,String hash)throws SQLException{
        registrar(id,orcamento,hash,48,null);
    }
    public java.time.Instant registrar(UUID id,long orcamento,String hash,int horas,UUID operador)throws SQLException{
        Objects.requireNonNull(id);validarHash(hash);if(orcamento<=0)throw new IllegalArgumentException("Orçamento inválido");
        if(horas<1||horas>8760)throw new IllegalArgumentException("Prazo inválido");
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            try(var q=c.prepareStatement("SELECT status FROM billing_orcamentos WHERE id=? FOR UPDATE")){q.setLong(1,orcamento);try(var r=q.executeQuery()){if(!r.next()||!"AGUARDANDO_APROVACAO".equals(r.getString(1)))throw new IllegalStateException("Orçamento indisponível");}}
            try(var q=c.prepareStatement("UPDATE billing_notificacoes_link SET cancelado_em=clock_timestamp() WHERE orcamento_id=? AND publicado_em IS NULL AND cancelado_em IS NULL")){q.setLong(1,orcamento);q.executeUpdate();}
            try(var q=c.prepareStatement("UPDATE billing_links_decisao SET status='SUBSTITUIDO' WHERE orcamento_id=? AND status='PENDENTE'")){q.setLong(1,orcamento);q.executeUpdate();}
            java.time.Instant expira;try(var q=c.prepareStatement("INSERT INTO billing_links_decisao(id,orcamento_id,token_hash,expira_em,operador_id) VALUES (?,?,?,CURRENT_TIMESTAMP+(? * interval '1 hour'),?) RETURNING expira_em")){q.setObject(1,id);q.setLong(2,orcamento);q.setString(3,hash);q.setInt(4,horas);q.setObject(5,operador);try(var r=q.executeQuery()){r.next();expira=r.getTimestamp(1).toInstant();}}
            c.commit();return expira;
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException e){ex.addSuppressed(e);}throw ex;}}
    }

    /** Emite credencial e intenção de notificação em uma única transação local. */
    UUID registrarNotificacao(UUID id,long orcamento,String hash,int horas,UUID operador,UUID os,long cliente,String numero,String origem,String token)throws SQLException{
        Objects.requireNonNull(id);Objects.requireNonNull(operador);Objects.requireNonNull(os);Objects.requireNonNull(origem);Objects.requireNonNull(token);validarHash(hash);
        if(orcamento<=0||cliente<=0||horas<1||horas>8760||numero==null||!numero.matches("OS-[0-9]{4}-[0-9]{5,19}"))throw new IllegalArgumentException("Dados de notificação inválidos");
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            UUID saga;String correlacao;java.math.BigDecimal total;
            try(var q=c.prepareStatement("SELECT saga_id,correlation_id,status,(SELECT COALESCE(sum(quantidade*preco_unitario),0) FROM billing_orcamento_itens WHERE orcamento_id=o.id) FROM billing_orcamentos o WHERE id=? AND os_id=? FOR UPDATE")){q.setLong(1,orcamento);q.setObject(2,os);try(var r=q.executeQuery()){if(!r.next()||!"AGUARDANDO_APROVACAO".equals(r.getString(3)))throw new IllegalStateException("Orçamento indisponível");saga=r.getObject(1,UUID.class);correlacao=r.getString(2);total=r.getBigDecimal(4);}}
            try(var q=c.prepareStatement("UPDATE billing_notificacoes_link SET cancelado_em=clock_timestamp() WHERE orcamento_id=? AND publicado_em IS NULL AND cancelado_em IS NULL")){q.setLong(1,orcamento);q.executeUpdate();}
            try(var q=c.prepareStatement("UPDATE billing_links_decisao SET status='SUBSTITUIDO' WHERE orcamento_id=? AND status='PENDENTE'")){q.setLong(1,orcamento);q.executeUpdate();}
            java.time.Instant expira;try(var q=c.prepareStatement("INSERT INTO billing_links_decisao(id,orcamento_id,token_hash,expira_em,operador_id) VALUES (?,?,?,CURRENT_TIMESTAMP+(? * interval '1 hour'),?) RETURNING expira_em")){q.setObject(1,id);q.setLong(2,orcamento);q.setString(3,hash);q.setInt(4,horas);q.setObject(5,operador);try(var r=q.executeQuery()){r.next();expira=r.getTimestamp(1).toInstant();}}
            String base=origem+"/api/orcamentos/decisoes-cliente/"+token;String corpo="O orçamento da OS "+numero+" está disponível para decisão.\nValor total: R$ "+total.toPlainString()+"\nValidade: "+expira+"\n\nAprovar: "+base+"/aprovar\nRecusar: "+base+"/recusar";
            UUID mensagem=UUID.randomUUID(),notificacao=UUID.randomUUID();String corr=correlacao.length()<=128?correlacao:id.toString();
            try(var q=c.prepareStatement("INSERT INTO billing_notificacoes_link(mensagem_id,link_id,orcamento_id,saga_id,os_id,correlation_id,payload) VALUES (?,?,?,?,?,?,jsonb_build_object('notificationId',?::text,'clienteId',?::bigint,'tipo','ORCAMENTO','assunto','Orçamento disponível para aprovação','corpo',?::text))")){q.setObject(1,mensagem);q.setObject(2,id);q.setLong(3,orcamento);q.setObject(4,saga);q.setObject(5,os);q.setString(6,corr);q.setString(7,notificacao.toString());q.setLong(8,cliente);q.setString(9,corpo);q.executeUpdate();}
            c.commit();return mensagem;
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException e){ex.addSuppressed(e);}throw ex;}}
    }

    /** Consome o link, registra a decisão e sua outbox na mesma transação. */
    public Resultado decidir(String hash,OrcamentoRepository.Decisao decisao)throws SQLException{
        validarHash(hash);Objects.requireNonNull(decisao);
        try(var c=banco.getConnection()){c.setAutoCommit(false);try{
            long orcamento;UUID id;
            try(var q=c.prepareStatement("SELECT orcamento_id,id FROM billing_links_decisao WHERE token_hash=?")){q.setString(1,hash);try(var r=q.executeQuery()){if(!r.next()){c.commit();return Resultado.INEXISTENTE;}orcamento=r.getLong(1);id=r.getObject(2,UUID.class);}}
            String estado;try(var q=c.prepareStatement("SELECT status FROM billing_orcamentos WHERE id=? FOR UPDATE")){q.setLong(1,orcamento);try(var r=q.executeQuery()){if(!r.next())throw new SQLException("Orçamento do link ausente");estado=r.getString(1);}}
            try(var q=c.prepareStatement("SELECT status,expira_em>clock_timestamp() FROM billing_links_decisao WHERE id=? FOR UPDATE")){q.setObject(1,id);try(var r=q.executeQuery()){if(!r.next())throw new SQLException("Link ausente");if(!"PENDENTE".equals(r.getString(1))){c.commit();return Resultado.INVALIDA;}if(!r.getBoolean(2)){c.commit();return Resultado.EXPIRADA;}}}
            if(!"AGUARDANDO_APROVACAO".equals(estado)){c.commit();return Resultado.ORCAMENTO_INDISPONIVEL;}
            try(var q=c.prepareStatement("UPDATE billing_orcamentos SET status=? WHERE id=? AND (? <> 'APROVADO' OR (validade_em IS NOT NULL AND clock_timestamp() <= validade_em))")){q.setString(1,decisao.name());q.setLong(2,orcamento);q.setString(3,decisao.name());if(q.executeUpdate()!=1){c.commit();return Resultado.ORCAMENTO_INDISPONIVEL;}}
            try(var q=c.prepareStatement("INSERT INTO billing_decisoes(operacao_id,orcamento_id,decisao) VALUES (?,?,?)")){q.setObject(1,id);q.setLong(2,orcamento);q.setString(3,decisao.name());q.executeUpdate();}
            try(var q=c.prepareStatement("INSERT INTO billing_outbox(id,orcamento_id,tipo,causation_id) VALUES (?,?,?,?)")){q.setObject(1,UUID.randomUUID());q.setLong(2,orcamento);q.setString(3,decisao==OrcamentoRepository.Decisao.APROVADO?"OrcamentoAprovado":"OrcamentoRecusado");q.setObject(4,id);q.executeUpdate();}
            try(var q=c.prepareStatement("UPDATE billing_links_decisao SET status='UTILIZADO',utilizado_em=clock_timestamp() WHERE id=?")){q.setObject(1,id);q.executeUpdate();}
            cancelarNotificacoesPendentes(c,orcamento);
            c.commit();return Resultado.APLICADA;
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException e){ex.addSuppressed(e);}throw ex;}}
    }
    static void cancelarNotificacoesPendentes(java.sql.Connection c,long orcamento)throws SQLException{
        try(var q=c.prepareStatement("UPDATE billing_notificacoes_link SET cancelado_em=clock_timestamp() WHERE orcamento_id=? AND publicado_em IS NULL AND cancelado_em IS NULL")){q.setLong(1,orcamento);q.executeUpdate();}
    }
}
