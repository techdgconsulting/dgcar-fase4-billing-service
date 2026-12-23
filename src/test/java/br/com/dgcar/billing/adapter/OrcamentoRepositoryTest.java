package br.com.dgcar.billing.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.billing.domain.ItemOrcamento;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class OrcamentoRepositoryTest {
    @Container static final PostgreSQLContainer<?> db=new PostgreSQLContainer<>("postgres:16-alpine");
    final PGSimpleDataSource ds=new PGSimpleDataSource();
    @BeforeEach void preparar() throws Exception {
        ds.setURL(db.getJdbcUrl());ds.setUser(db.getUsername());ds.setPassword(db.getPassword());
        try(var c=ds.getConnection();var q=c.createStatement()){q.execute("DROP SCHEMA public CASCADE");q.execute("CREATE SCHEMA public");}
        MigracoesBilling.aplicar(ds);
    }
    @Test void aprovaUmaVezEPreservaPreco() throws Exception {
        var repo=new OrcamentoRepository(ds);long id=repo.criar(UUID.randomUUID(),UUID.randomUUID(),1,"correlacao",List.of(new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Filtro",2,new BigDecimal("19.50"))));
        UUID operacao=UUID.randomUUID();assertTrue(repo.decidir(id,operacao,OrcamentoRepository.Decisao.APROVADO));assertFalse(repo.decidir(id,operacao,OrcamentoRepository.Decisao.APROVADO));
        assertThrows(IllegalArgumentException.class,()->repo.decidir(id,operacao,OrcamentoRepository.Decisao.RECUSADO));
        assertThrows(IllegalStateException.class,()->repo.decidir(id,UUID.randomUUID(),OrcamentoRepository.Decisao.RECUSADO));
        try(var c=ds.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT status,(SELECT count(*) FROM billing_outbox),(SELECT preco_unitario FROM billing_orcamento_itens) FROM billing_orcamentos")){
            assertTrue(r.next());assertEquals("APROVADO",r.getString(1));assertEquals(2,r.getInt(2));assertEquals(new BigDecimal("19.50"),r.getBigDecimal(3));
        }
    }
    @Test void falhaNaPublicacaoTransacionalReverteDecisao() throws Exception {
        var repo=new OrcamentoRepository(ds);long id=repo.criar(UUID.randomUUID(),UUID.randomUUID(),1,"c",List.of(new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,7,"Reparo",1,new BigDecimal("100.00"))));
        try(var c=ds.getConnection();var q=c.createStatement()){q.execute("ALTER TABLE billing_outbox ADD CONSTRAINT falha CHECK (tipo <> 'OrcamentoAprovado')");}
        assertThrows(java.sql.SQLException.class,()->repo.decidir(id,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO));
        try(var c=ds.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT status,(SELECT count(*) FROM billing_decisoes) FROM billing_orcamentos")){assertTrue(r.next());assertEquals("AGUARDANDO_APROVACAO",r.getString(1));assertEquals(0,r.getInt(2));}
    }
    @Test void rejeitaPrecisaoEPrecoInvalidos() {
        assertThrows(IllegalArgumentException.class,()->new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Filtro",1,new BigDecimal("1.001")));
        assertThrows(IllegalArgumentException.class,()->new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Filtro",1,new BigDecimal("-1")));
    }
}
