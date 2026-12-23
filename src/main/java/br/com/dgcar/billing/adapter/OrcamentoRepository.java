package br.com.dgcar.billing.adapter;

import br.com.dgcar.billing.domain.ItemOrcamento;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

public final class OrcamentoRepository {
    public static final class ConflitoOperacao extends IllegalArgumentException { public ConflitoOperacao(){super("Operação conflitante");} }
    public enum Decisao { APROVADO, RECUSADO }
    private final DataSource ds;
    public OrcamentoRepository(DataSource ds) { this.ds=Objects.requireNonNull(ds); }
    LinkDecisaoService linksDecisao(){return new LinkDecisaoService(new LinkDecisaoRepository(ds));}
    LinkDecisaoRepository.EstadoNotificacao consultarNotificacao(UUID id)throws SQLException{return new LinkDecisaoRepository(ds).consultarNotificacao(id);}
    public record ResumoOrcamento(long id,int versao,String status,java.time.Instant validadeEm,java.math.BigDecimal total){}
    public record ListaOrcamentos(java.util.List<ResumoOrcamento> orcamentos,boolean haMais){}
    public ListaOrcamentos listarPorOs(UUID os,int aposVersao)throws SQLException{
        Objects.requireNonNull(os);if(aposVersao<0)throw new IllegalArgumentException("Cursor inválido");
        String sql="SELECT o.id,o.versao,o.status,o.validade_em,(SELECT COALESCE(sum(i.quantidade*i.preco_unitario),0) FROM billing_orcamento_itens i WHERE i.orcamento_id=o.id) FROM billing_orcamentos o WHERE o.os_id=? AND o.versao>? ORDER BY o.versao LIMIT 101";
        try(var c=ds.getConnection();var q=c.prepareStatement(sql)){q.setObject(1,os);q.setInt(2,aposVersao);try(var r=q.executeQuery()){var itens=new java.util.ArrayList<ResumoOrcamento>();boolean mais=false;while(r.next()){if(itens.size()==100){mais=true;break;}var validade=r.getTimestamp(4);itens.add(new ResumoOrcamento(r.getLong(1),r.getInt(2),r.getString(3),validade==null?null:validade.toInstant(),r.getBigDecimal(5)));}return new ListaOrcamentos(java.util.List.copyOf(itens),mais);}}
    }

    public enum Republicacao { AGENDADA, REPETIDA, INEXISTENTE, INDISPONIVEL, CONFLITO }
    public record ConsultaRepublicacao(UUID operacaoId,UUID eventoId,UUID operadorId,String motivo,java.time.Instant solicitadaEm,java.time.Instant publicadaEm){}
    public ConsultaRepublicacao consultarRepublicacao(UUID operacao)throws SQLException{
        Objects.requireNonNull(operacao);
        try(var c=ds.getConnection();var q=c.prepareStatement("SELECT evento_id,operador_id,motivo,solicitada_em,publicada_em FROM billing_republicacoes_geracao WHERE operacao_id=?")){
            q.setObject(1,operacao);try(var r=q.executeQuery()){if(!r.next())return null;var publicada=r.getTimestamp(5);return new ConsultaRepublicacao(operacao,r.getObject(1,UUID.class),r.getObject(2,UUID.class),r.getString(3),r.getTimestamp(4).toInstant(),publicada==null?null:publicada.toInstant());}
        }
    }
    public Republicacao solicitarRepublicacao(UUID evento,UUID operacao,UUID operador,String motivo)throws SQLException{
        Objects.requireNonNull(evento);Objects.requireNonNull(operacao);Objects.requireNonNull(operador);
        if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim()))throw new IllegalArgumentException("Motivo inválido");
        try(var c=ds.getConnection()){c.setAutoCommit(false);try{
            try(var q=c.prepareStatement("SELECT tipo,publicado_em,conteudo_publicacao FROM billing_outbox WHERE id=? FOR UPDATE")){q.setObject(1,evento);try(var r=q.executeQuery()){if(!r.next()){c.commit();return Republicacao.INEXISTENTE;}if(!"OrcamentoGerado".equals(r.getString(1))||r.getTimestamp(2)==null||r.getString(3)==null){c.commit();return Republicacao.INDISPONIVEL;}}}
            try(var q=c.prepareStatement("INSERT INTO billing_republicacoes_geracao(operacao_id,evento_id,operador_id,motivo) VALUES (?,?,?,?) ON CONFLICT DO NOTHING")){q.setObject(1,operacao);q.setObject(2,evento);q.setObject(3,operador);q.setString(4,motivo);if(q.executeUpdate()==1){c.commit();return Republicacao.AGENDADA;}}
            try(var q=c.prepareStatement("SELECT evento_id=? AND operador_id=? AND motivo=? FROM billing_republicacoes_geracao WHERE operacao_id=?")){q.setObject(1,evento);q.setObject(2,operador);q.setString(3,motivo);q.setObject(4,operacao);try(var r=q.executeQuery()){boolean igual=r.next()&&r.getBoolean(1);c.commit();return igual?Republicacao.REPETIDA:Republicacao.CONFLITO;}}
        }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException e){ex.addSuppressed(e);}throw ex;}}
    }

    /** Registra uma sinalização por orçamento vencido, em transação com a outbox. */
    public boolean sinalizarUmVencimento()throws SQLException{
        try(var c=ds.getConnection()){c.setAutoCommit(false);try{
            long orcamento;UUID geracao;
            try(var q=c.prepareStatement("""
                SELECT o.id,b.id FROM billing_orcamentos o
                JOIN LATERAL (SELECT id FROM billing_outbox WHERE orcamento_id=o.id AND tipo='OrcamentoGerado' AND publicado_em IS NOT NULL ORDER BY criado_em,id LIMIT 1) b ON true
                WHERE o.status='AGUARDANDO_APROVACAO' AND o.validade_em<clock_timestamp()
                  AND NOT EXISTS (SELECT 1 FROM billing_vencimentos_orcamento v WHERE v.orcamento_id=o.id)
                ORDER BY o.validade_em,o.id FOR UPDATE OF o SKIP LOCKED LIMIT 1
                """)){try(var r=q.executeQuery()){if(!r.next()){c.commit();return false;}orcamento=r.getLong(1);geracao=r.getObject(2,UUID.class);}}
            UUID evento=UUID.randomUUID();
            try(var q=c.prepareStatement("INSERT INTO billing_outbox(id,orcamento_id,tipo,causation_id) VALUES (?,?,'OrcamentoVencido',?)")){q.setObject(1,evento);q.setLong(2,orcamento);q.setObject(3,geracao);q.executeUpdate();}
            try(var q=c.prepareStatement("INSERT INTO billing_vencimentos_orcamento(orcamento_id,evento_id) VALUES (?,?)")){q.setLong(1,orcamento);q.setObject(2,evento);q.executeUpdate();}
            c.commit();return true;
        }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
    }

    /** Consulta operacional no banco proprietário do Billing, sem alterar cobranças. */
    public String consultarCobrancasDaOs(UUID os)throws SQLException{
        Objects.requireNonNull(os);
        try(var c=ds.getConnection();var q=c.prepareStatement("""
            SELECT jsonb_build_object('osId',?::text,'cobrancas',COALESCE(jsonb_agg(dados ORDER BY criado_em,id),'[]'::jsonb))::text FROM (
              SELECT x.id,x.criado_em,jsonb_build_object('cobrancaId',x.id,'tipo','CONSOLIDADA','operacaoId',x.operacao_id,'sagaId',x.saga_id,'correlationId',x.correlation_id,'status',x.status,'valor',x.valor,'origem',x.apuracao->>'origem','eventoId',b.id,'causationId',b.causation_id,'publicadoEm',b.publicado_em,'evento',CASE WHEN b.id IS NULL THEN NULL ELSE jsonb_build_object('messageId',b.id,'type',CASE WHEN x.status='APURADA' THEN 'CobrancaApurada' ELSE 'CobrancaDivergente' END,'version',1,'occurredAt',b.criado_em,'correlationId',x.correlation_id,'causationId',b.causation_id,'sagaId',x.saga_id,'osId',x.os_id,'payload',jsonb_build_object('cobrancaId',x.id,'operationId',x.operacao_id,'valor',x.valor)) END,'pagamentos',COALESCE((SELECT jsonb_agg(jsonb_build_object('operacaoId',p.operacao_id,'status',p.status,'valor',p.valor,'provedorId',p.provedor_id,'metodoPagamento',p.metodo_pagamento) ORDER BY p.criado_em,p.operacao_id) FROM billing_pagamentos_simulados p WHERE p.cobranca_id=x.id AND p.os_id=x.os_id AND p.saga_id=x.saga_id),'[]'::jsonb)) dados
              FROM billing_cobrancas_consolidadas x LEFT JOIN billing_outbox_cobranca_consolidada b ON b.cobranca_id=x.id WHERE x.os_id=?
              UNION ALL
              SELECT x.id,x.criado_em,jsonb_build_object('cobrancaId',x.id,'tipo','INDIVIDUAL','operacaoId',x.operacao_id,'sagaId',x.saga_id,'correlationId',x.correlation_id,'status',x.status,'valor',x.valor,'origem',x.apuracao->>'origem','eventoId',b.id,'causationId',b.causation_id,'publicadoEm',b.publicado_em,'evento',CASE WHEN b.id IS NULL THEN NULL ELSE jsonb_build_object('messageId',b.id,'type',CASE WHEN x.status='APURADA' THEN 'CobrancaApurada' ELSE 'CobrancaDivergente' END,'version',1,'occurredAt',b.criado_em,'correlationId',x.correlation_id,'causationId',b.causation_id,'sagaId',x.saga_id,'osId',x.os_id,'payload',jsonb_build_object('cobrancaId',x.id,'operationId',x.operacao_id,'valor',x.valor)) END,'pagamentos',COALESCE((SELECT jsonb_agg(jsonb_build_object('operacaoId',p.operacao_id,'status',p.status,'valor',p.valor,'provedorId',p.provedor_id,'metodoPagamento',p.metodo_pagamento) ORDER BY p.criado_em,p.operacao_id) FROM billing_pagamentos_simulados p WHERE p.cobranca_id=x.id AND p.os_id=x.os_id AND p.saga_id=x.saga_id),'[]'::jsonb)) dados
              FROM billing_cobrancas x LEFT JOIN billing_outbox_cobranca_individual b ON b.cobranca_id=x.id WHERE x.os_id=?
            ) cobrancas
            """)){q.setString(1,os.toString());q.setObject(2,os);q.setObject(3,os);try(var r=q.executeQuery()){r.next();return r.getString(1);}}
    }
    public long criar(UUID os, UUID saga, int versao, String correlacao, List<ItemOrcamento> itens) throws SQLException {
        Objects.requireNonNull(os); Objects.requireNonNull(saga); Objects.requireNonNull(itens);
        if(versao<=0 || correlacao==null || correlacao.isBlank() || itens.isEmpty()) throw new IllegalArgumentException("Orçamento inválido");
        try(var c=ds.getConnection()) { c.setAutoCommit(false);
            try {
                long id=criarNaTransacao(c,os,saga,versao,correlacao,itens,UUID.randomUUID());
                c.commit();return id;
            } catch(SQLException|RuntimeException e){try{c.rollback();}catch(SQLException x){e.addSuppressed(x);}throw e;}
        }
    }
    private static long criarNaTransacao(java.sql.Connection c, UUID os, UUID saga, int versao, String correlacao, List<ItemOrcamento> itens, UUID causa) throws SQLException {
                var totais=new java.util.HashMap<String,Integer>();for(var item:itens){Objects.requireNonNull(item);try{totais.merge(item.tipo()+":"+item.referenciaId(),item.quantidade(),Math::addExact);}catch(ArithmeticException ex){throw new IllegalArgumentException("Quantidade total inválida",ex);}}
                long id;
                try(var q=c.prepareStatement("INSERT INTO billing_orcamentos(os_id,saga_id,versao,status,correlation_id) VALUES (?,?,?,'AGUARDANDO_APROVACAO',?) RETURNING id")) {
                    q.setObject(1,os);q.setObject(2,saga);q.setInt(3,versao);q.setString(4,correlacao);try(var r=q.executeQuery()){r.next();id=r.getLong(1);}
                }
                try(var q=c.prepareStatement("INSERT INTO billing_orcamento_itens(orcamento_id,tipo,referencia_id,descricao,quantidade,preco_unitario) VALUES (?,?,?,?,?,?)")) {
                    for(var i:itens){Objects.requireNonNull(i);q.setLong(1,id);q.setString(2,i.tipo().name());q.setLong(3,i.referenciaId());q.setString(4,i.descricao());q.setInt(5,i.quantidade());q.setBigDecimal(6,i.precoUnitario());q.addBatch();}q.executeBatch();
                }
                try(var q=c.prepareStatement("INSERT INTO billing_outbox(id,orcamento_id,tipo,causation_id) VALUES (?,?,'OrcamentoGerado',?)")) {
                    q.setObject(1,UUID.randomUUID());q.setLong(2,id);q.setObject(3,causa);q.executeUpdate();
                }
                return id;
    }
    public long solicitar(UUID operacao, UUID mensagem, UUID os, UUID saga, int versao, String correlacao, List<ItemOrcamento> itens, String conteudo) throws SQLException {
        Objects.requireNonNull(operacao);Objects.requireNonNull(mensagem);Objects.requireNonNull(os);Objects.requireNonNull(saga);Objects.requireNonNull(itens);Objects.requireNonNull(conteudo);
        if(versao<=0||correlacao==null||correlacao.isBlank()||itens.isEmpty())throw new IllegalArgumentException("Solicitação inválida");
        try(var c=ds.getConnection()){c.setAutoCommit(false);
            try {
                try(var q=c.prepareStatement("INSERT INTO billing_solicitacoes(operacao_id,conteudo) VALUES (?,CAST(? AS jsonb)) ON CONFLICT DO NOTHING")) {
                    q.setObject(1,operacao);q.setString(2,conteudo);
                    if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb),orcamento_id FROM billing_solicitacoes WHERE operacao_id=?")){
                        v.setString(1,conteudo);v.setObject(2,operacao);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Operação de orçamento conflitante");long id=r.getLong(2);if(r.wasNull())throw new SQLException("Solicitação incompleta");c.commit();return id;}}}
                }
                long id=criarNaTransacao(c,os,saga,versao,correlacao,itens,mensagem);
                try(var q=c.prepareStatement("UPDATE billing_solicitacoes SET orcamento_id=? WHERE operacao_id=?")){q.setLong(1,id);q.setObject(2,operacao);q.executeUpdate();}
                c.commit();return id;
            }catch(SQLException e){try{c.rollback();}catch(SQLException x){e.addSuppressed(x);}if("23505".equals(e.getSQLState()))throw new IllegalArgumentException("Já existe orçamento para esta OS e versão",e);throw e;}
            catch(RuntimeException e){try{c.rollback();}catch(SQLException x){e.addSuppressed(x);}throw e;}
        }
    }
    public boolean decidir(long orcamento, UUID operacao, Decisao decisao) throws SQLException {
        return decidirInterno(orcamento,operacao,decisao,null,null,null,null);
    }
    public boolean decidirCliente(long orcamento, UUID operacao, Decisao decisao,int versao,long clienteId,UUID identidadeId) throws SQLException {
        if(versao<=0||clienteId<=0)throw new IllegalArgumentException("Dados inválidos");Objects.requireNonNull(identidadeId);
        return decidirInterno(orcamento,operacao,decisao,versao,clienteId,identidadeId,null);
    }
    public boolean decidirOperador(long orcamento,UUID operacao,Decisao decisao,int versao,UUID operadorId)throws SQLException{
        if(versao<=0)throw new IllegalArgumentException("Versão inválida");Objects.requireNonNull(operadorId);
        return decidirInterno(orcamento,operacao,decisao,versao,null,null,operadorId);
    }
    public record Consulta(UUID osId,int versao,String status,java.time.Instant validadeEm,Boolean expirado,List<ItemOrcamento> itens){
        public java.math.BigDecimal valorTotal(){return itens.stream().map(ItemOrcamento::subtotal).reduce(new java.math.BigDecimal("0.00"),java.math.BigDecimal::add);}
    }
    public record PendenciaValidade(long orcamentoId,UUID osId,int versao,java.time.Instant validadeEm,String motivo){}
    public List<PendenciaValidade> listarPendenciasValidade(long apos,int limite)throws SQLException{
        if(apos<0||limite<1||limite>101)throw new IllegalArgumentException("Paginação inválida");
        try(var c=ds.getConnection();var q=c.prepareStatement("SELECT id,os_id,versao,validade_em FROM billing_orcamentos WHERE id>? AND status='AGUARDANDO_APROVACAO' AND (validade_em IS NULL OR validade_em<statement_timestamp()) ORDER BY id LIMIT ?")){
            q.setLong(1,apos);q.setInt(2,limite);try(var r=q.executeQuery()){var itens=new java.util.ArrayList<PendenciaValidade>();while(r.next()){var data=r.getTimestamp(4);itens.add(new PendenciaValidade(r.getLong(1),r.getObject(2,UUID.class),r.getInt(3),data==null?null:data.toInstant(),data==null?"VALIDADE_DESCONHECIDA":"VENCIDO"));}return List.copyOf(itens);}
        }
    }
    public Consulta consultar(long orcamento)throws SQLException{
        if(orcamento<=0)throw new IllegalArgumentException("Orçamento inválido");
        try(var c=ds.getConnection();var q=c.prepareStatement("SELECT os_id,versao,status,validade_em,CASE WHEN validade_em IS NULL THEN NULL ELSE clock_timestamp()>validade_em END FROM billing_orcamentos WHERE id=?")){
            q.setLong(1,orcamento);try(var r=q.executeQuery()){if(!r.next())return null;UUID os=r.getObject(1,UUID.class);int v=r.getInt(2);String status=r.getString(3);var validade=r.getTimestamp(4);Boolean expirado=(Boolean)r.getObject(5);
                var itens=new java.util.ArrayList<ItemOrcamento>();try(var p=c.prepareStatement("SELECT tipo,referencia_id,descricao,quantidade,preco_unitario FROM billing_orcamento_itens WHERE orcamento_id=? ORDER BY linha_id")){
                    p.setLong(1,orcamento);try(var i=p.executeQuery()){while(i.next())itens.add(new ItemOrcamento(ItemOrcamento.Tipo.valueOf(i.getString(1)),i.getLong(2),i.getString(3),i.getInt(4),i.getBigDecimal(5)));}}
                return new Consulta(os,v,status,validade==null?null:validade.toInstant(),expirado,List.copyOf(itens));
            }
        }
    }
    private boolean decidirInterno(long orcamento, UUID operacao, Decisao decisao,Integer versao,Long clienteId,UUID identidadeId,UUID operadorId) throws SQLException {
        if(orcamento<=0) throw new IllegalArgumentException("Orçamento inválido");Objects.requireNonNull(operacao);Objects.requireNonNull(decisao);
        try(var c=ds.getConnection()) {c.setAutoCommit(false);
            try {
                String estado;
                try(var q=c.prepareStatement("SELECT status,versao FROM billing_orcamentos WHERE id=? FOR UPDATE")){q.setLong(1,orcamento);try(var r=q.executeQuery()){if(!r.next())throw new IllegalArgumentException("Orçamento inexistente");estado=r.getString(1);if(versao!=null&&r.getInt(2)!=versao)throw new IllegalStateException("Versão divergente");}}
                try(var q=c.prepareStatement("INSERT INTO billing_decisoes(operacao_id,orcamento_id,decisao,cliente_id,identidade_id,operador_id) VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING")) {
                    q.setObject(1,operacao);q.setLong(2,orcamento);q.setString(3,decisao.name());q.setObject(4,clienteId);q.setObject(5,identidadeId);q.setObject(6,operadorId);
                    if(q.executeUpdate()==0) {try(var v=c.prepareStatement("SELECT orcamento_id,decisao,cliente_id,identidade_id,operador_id FROM billing_decisoes WHERE operacao_id=?")){v.setObject(1,operacao);try(var r=v.executeQuery()){if(!r.next()||r.getLong(1)!=orcamento||!r.getString(2).equals(decisao.name())||!Objects.equals(r.getObject(3),clienteId)||!Objects.equals(r.getObject(4),identidadeId)||!Objects.equals(r.getObject(5),operadorId))throw new ConflitoOperacao();}}c.commit();return false;}
                }
                if(!"AGUARDANDO_APROVACAO".equals(estado))throw new IllegalStateException("Orçamento já decidido");
                try(var q=c.prepareStatement("UPDATE billing_orcamentos SET status=? WHERE id=? AND (? <> 'APROVADO' OR (validade_em IS NOT NULL AND clock_timestamp() <= validade_em))")){q.setString(1,decisao.name());q.setLong(2,orcamento);q.setString(3,decisao.name());if(q.executeUpdate()!=1)throw new IllegalStateException("Orçamento vencido ou sem validade conhecida");}
                try(var q=c.prepareStatement("INSERT INTO billing_outbox(id,orcamento_id,tipo,causation_id) VALUES (?,?,?,?)")) {
                    q.setObject(1,UUID.randomUUID());q.setLong(2,orcamento);q.setString(3,decisao==Decisao.APROVADO?"OrcamentoAprovado":"OrcamentoRecusado");q.setObject(4,operacao);q.executeUpdate();
                }
                LinkDecisaoRepository.cancelarNotificacoesPendentes(c,orcamento);
                c.commit();return true;
            } catch(SQLException|RuntimeException e){try{c.rollback();}catch(SQLException x){e.addSuppressed(x);}throw e;}
        }
    }
}
