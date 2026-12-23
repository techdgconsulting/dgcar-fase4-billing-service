package br.com.dgcar.billing;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.billing.adapter.OrcamentoRepository;
import br.com.dgcar.billing.domain.ItemOrcamento;
import com.rabbitmq.client.ConnectionFactory;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Teste opt-in: três processos reais, com bancos independentes. */
@Testcontainers
@EnabledIfSystemProperty(named="dgcar.os.jar",matches=".+")
class FluxoBillingOsCatalogTest {
    @Container static final PostgreSQLContainer<?> billing=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final PostgreSQLContainer<?> os=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final PostgreSQLContainer<?> catalog=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));

    @Test void aprovacaoViaBillingChegaAoCatalogComIdempotenciaEFalta() throws Exception {
        var dbBilling=fonte(billing);var dbOs=fonte(os);var dbCatalog=fonte(catalog);
        var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");
        var processos=new java.util.ArrayList<Process>();
        try {
            processos.add(iniciar("BILLING",billing,System.getProperty("dgcar.billing.jar")));
            processos.add(iniciar("OS",os,System.getProperty("dgcar.os.jar")));
            processos.add(iniciar("CATALOG",catalog,System.getProperty("dgcar.catalog.jar")));
            aguardar(90,()->tabela(dbBilling,"billing_outbox")&&tabela(dbOs,"os_preparacoes_recuperacao_v2")&&tabela(dbCatalog,"catalog_outbox")&&colunaOs(dbOs),"Migrations não concluíram");
            try(var con=factory.newConnection();var canal=con.createChannel()) {
                canal.exchangeDeclare("dgcar.comandos.v1","topic",true);String fila=canal.queueDeclare().getQueue();canal.queueBind(fila,"dgcar.comandos.v1","execution.execucao.solicitar.v2");
                try(var c=dbCatalog.getConnection();var q=c.createStatement()){q.execute("INSERT INTO catalog_pecas(id,quantidade_estoque) VALUES(1,2)");}
                var repo=new OrcamentoRepository(dbBilling);UUID osId=UUID.randomUUID(),saga=UUID.randomUUID();inserirSaga(dbOs,osId,saga,2);
                aguardar(90,()->idOrcamento(dbBilling,osId)>0,"Billing não criou o orçamento");long id=idOrcamento(dbBilling,osId);
                aguardar(90,()->orcamentoVinculado(dbOs,saga,id),"Orçamento gerado não foi associado à Saga");
                String solicitacao;
                try(var c=dbOs.getConnection();var q=c.prepareStatement("""
                    SELECT jsonb_build_object('messageId',b.id,'type',b.tipo,'version',b.versao,'occurredAt',b.criado_em,
                    'correlationId',b.correlation_id,'causationId',b.causation_id,'sagaId',b.saga_id,'osId',s.ordem_id,'payload',b.payload)::text
                    FROM os_outbox b JOIN os_sagas s ON s.id=b.saga_id WHERE b.saga_id=? AND b.tipo='SolicitarOrcamento'
                    """)){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());solicitacao=r.getString(1);}}
                canal.basicPublish("dgcar.comandos.v1","billing.orcamento.solicitar.v2",null,solicitacao.getBytes(StandardCharsets.UTF_8));Thread.sleep(700);
                assertEquals(1,valor(dbBilling,"SELECT count(*) FROM billing_orcamentos"));
                UUID operacao=UUID.randomUUID();assertTrue(repo.decidir(id,operacao,OrcamentoRepository.Decisao.APROVADO));assertFalse(repo.decidir(id,operacao,OrcamentoRepository.Decisao.APROVADO));
                aguardar(90,()->"ACEITE_EXECUCAO".equals(etapa(dbOs,saga)),"Aprovação não chegou ao Catalog e retornou ao OS");
                assertEquals(2,valor(dbCatalog,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));
                assertEquals(2,valor(dbBilling,"SELECT count(*) FROM billing_outbox"));
                assertEquals(1,valor(dbOs,"SELECT count(*) FROM os_inbox_aprovacoes"));
                String evento;
                try(var c=dbBilling.getConnection();var q=c.prepareStatement("""
                    SELECT jsonb_build_object('messageId',b.id,'type',b.tipo,'version',2,'occurredAt',b.criado_em,
                    'correlationId',o.correlation_id,'causationId',b.causation_id,'sagaId',o.saga_id,'osId',o.os_id,
                    'payload',jsonb_build_object('orcamentoId',o.id,'orcamentoVersao',o.versao,'itens',jsonb_build_array(jsonb_build_object('pecaId',1,'quantidade',2))))::text
                    FROM billing_outbox b JOIN billing_orcamentos o ON o.id=b.orcamento_id WHERE o.id=? AND b.tipo='OrcamentoAprovado'
                    """)){q.setLong(1,id);try(var r=q.executeQuery()){assertTrue(r.next());evento=r.getString(1);}}
                canal.basicPublish("dgcar.eventos.v1","billing.orcamento.v2",null,evento.getBytes(StandardCharsets.UTF_8));
                Thread.sleep(700);assertEquals(1,valor(dbOs,"SELECT count(*) FROM os_inbox_aprovacoes"));assertEquals(1,valor(dbCatalog,"SELECT count(*) FROM catalog_tentativas_reserva"));
                UUID os2=UUID.randomUUID(),saga2=UUID.randomUUID();inserirSaga(dbOs,os2,saga2,1);aguardar(90,()->idOrcamento(dbBilling,os2)>0,"Billing não criou o segundo orçamento");long id2=idOrcamento(dbBilling,os2);
                aguardar(90,()->orcamentoVinculado(dbOs,saga2,id2),"Segundo orçamento não foi associado");repo.decidir(id2,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO);
                aguardar(90,()->"PECAS".equals(etapa(dbOs,saga2)),"Falta de estoque não retornou ao OS");
                assertEquals(2,valor(dbCatalog,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));assertEquals(1,valor(dbOs,"SELECT count(*) FROM os_outbox WHERE tipo='SolicitarExecucao'"));
                for(var p:processos)assertTrue(p.isAlive(),"Um dos processos encerrou antecipadamente");
            }
        } finally { for(var p:processos)p.destroy();for(var p:processos)if(!p.waitFor(10,TimeUnit.SECONDS)){p.destroyForcibly();p.waitFor();} }
    }
    private static Process iniciar(String prefixo,PostgreSQLContainer<?> db,String caminho)throws Exception{
        assertNotNull(caminho,"Informe o JAR de "+prefixo);Path jar=Path.of(caminho).toAbsolutePath();assertTrue(java.nio.file.Files.isRegularFile(jar),"JAR ausente: "+jar);
        String java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();
        var pb=new ProcessBuilder(java,"-jar",jar.toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
        pb.environment().put(prefixo+"_JDBC_URL",db.getJdbcUrl());pb.environment().put(prefixo+"_DB_USER",db.getUsername());pb.environment().put(prefixo+"_DB_PASSWORD",db.getPassword());
        pb.environment().put(prefixo+"_RABBIT_URI","amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672));
        if(prefixo.equals("CATALOG")){pb.environment().put("CATALOG_OUTBOX_IDLE_MS","100");pb.environment().put("CATALOG_OUTBOX_RETRY_MS","100");}
        else{pb.environment().put(prefixo+"_IDLE_MS","100");pb.environment().put(prefixo+"_RETRY_MS","100");}
        return pb.start();
    }
    private static void inserirSaga(PGSimpleDataSource ds,UUID ordem,UUID saga,int quantidade)throws Exception{
        try(var c=ds.getConnection()){c.setAutoCommit(false);try(var q=c.prepareStatement("INSERT INTO os_ordens(id,status,cliente_id) VALUES (?,'AGUARDANDO_APROVACAO',1)")){q.setObject(1,ordem);q.executeUpdate();}
            UUID comando=UUID.randomUUID();
            try(var q=c.prepareStatement("INSERT INTO os_sagas(id,ordem_id,etapa,prazo_estoque,complemento,solicitacao_orcamento_id) VALUES (?,?,'APROVACAO','PT168H',false,?)")){q.setObject(1,saga);q.setObject(2,ordem);q.setObject(3,comando);q.executeUpdate();}
            String payload="{\"operationId\":\""+UUID.randomUUID()+"\",\"diagnosticoId\":\""+UUID.randomUUID()+"\",\"orcamentoVersao\":1,\"itens\":[{\"tipo\":\"PECA\",\"referenciaId\":1,\"descricao\":\"Filtro\",\"quantidade\":"+quantidade+",\"precoUnitario\":20.00}]}";
            try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,versao) VALUES (?,?,'SolicitarOrcamento',CAST(? AS jsonb),'dgcar.comandos.v1','billing.orcamento.solicitar.v2','integracao',2)")){q.setObject(1,comando);q.setObject(2,saga);q.setString(3,payload);q.executeUpdate();}c.commit();}
    }
    private static PGSimpleDataSource fonte(PostgreSQLContainer<?> b){var ds=new PGSimpleDataSource();ds.setURL(b.getJdbcUrl());ds.setUser(b.getUsername());ds.setPassword(b.getPassword());return ds;}
    private static boolean tabela(PGSimpleDataSource ds,String t)throws Exception{try(var c=ds.getConnection();var q=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){q.setString(1,t);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
    private static boolean colunaOs(PGSimpleDataSource ds)throws Exception{try(var c=ds.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_name='os_sagas' AND column_name='solicitacao_orcamento_id')")){r.next();return r.getBoolean(1);}}
    private static long idOrcamento(PGSimpleDataSource ds,UUID os)throws Exception{try(var c=ds.getConnection();var q=c.prepareStatement("SELECT id FROM billing_orcamentos WHERE os_id=?")){q.setObject(1,os);try(var r=q.executeQuery()){return r.next()?r.getLong(1):0;}}}
    private static String etapa(PGSimpleDataSource ds,UUID id)throws Exception{try(var c=ds.getConnection();var q=c.prepareStatement("SELECT etapa FROM os_sagas WHERE id=?")){q.setObject(1,id);try(var r=q.executeQuery()){return r.next()?r.getString(1):"";}}}
    private static boolean orcamentoVinculado(PGSimpleDataSource ds,UUID saga,long orcamento)throws Exception{try(var c=ds.getConnection();var q=c.prepareStatement("SELECT orcamento_esperado_id=? FROM os_sagas WHERE id=?")){q.setLong(1,orcamento);q.setObject(2,saga);try(var r=q.executeQuery()){return r.next()&&r.getBoolean(1);}}}
    private static int valor(PGSimpleDataSource ds,String sql)throws Exception{try(var c=ds.getConnection();var q=c.createStatement();var r=q.executeQuery(sql)){r.next();return r.getInt(1);}}
    @FunctionalInterface interface Condicao{boolean verificar()throws Exception;}
    private static void aguardar(int segundos,Condicao condicao,String erro)throws Exception{long fim=System.nanoTime()+TimeUnit.SECONDS.toNanos(segundos);while(System.nanoTime()<fim){if(condicao.verificar())return;Thread.sleep(100);}fail(erro);}
}
