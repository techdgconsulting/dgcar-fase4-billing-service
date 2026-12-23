package br.com.dgcar.billing;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.billing.adapter.OrcamentoRepository;
import br.com.dgcar.billing.domain.ItemOrcamento;
import com.fasterxml.jackson.databind.ObjectMapper;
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

/** Processos reais a partir de aprovações e aceite preparados como fixture. */
@Testcontainers
@EnabledIfSystemProperty(named="dgcar.complemento.integracao",matches="true")
class FluxoComplementarIntegracaoTest {
 @Container static final PostgreSQLContainer<?> billing=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final PostgreSQLContainer<?> os=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final PostgreSQLContainer<?> catalog=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @Test void conciliaReservasEAjustaCobrancaDepoisDaRecuperacaoDoCatalog()throws Exception{
  var dbB=fonte(billing);var dbO=fonte(os);var dbC=fonte(catalog);var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");var processos=new java.util.ArrayList<Process>();
  try{
   processos.add(iniciar("BILLING",billing,System.getProperty("dgcar.billing.jar")));processos.add(iniciar("OS",os,System.getProperty("dgcar.os.jar")));var catalogo=iniciar("CATALOG",catalog,System.getProperty("dgcar.catalog.jar"));processos.add(catalogo);
   aguardar(120,()->tabela(dbB,"billing_cobrancas_consolidadas")&&tabela(dbO,"os_preparacoes_recuperacao_v2")&&tabela(dbC,"catalog_tentativas_reserva"),"Migrations indisponíveis");
   UUID osId=UUID.randomUUID(),saga=UUID.randomUUID();var budgets=new OrcamentoRepository(dbB);
   long o1=budgets.criar(osId,saga,1,"c",List.of(new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Filtro",2,new BigDecimal("20.30")),new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,2,"Troca",1,new BigDecimal("70.00"))));
   long o2=budgets.criar(osId,saga,2,"c",List.of(new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Filtro",2,new BigDecimal("35.00")),new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,3,"Ajuste",1,new BigDecimal("10.00"))));
   budgets.decidir(o1,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO);budgets.decidir(o2,UUID.randomUUID(),OrcamentoRepository.Decisao.APROVADO);
   try(var c=dbC.getConnection();var q=c.createStatement()){q.execute("INSERT INTO catalog_pecas(id,quantidade_estoque) VALUES (1,10)");}
   UUID op1=UUID.randomUUID(),op2=UUID.randomUUID();var json=new ObjectMapper();
   try(var conexao=factory.newConnection();var canal=conexao.createChannel()){
    aguardar(120,()->filaExiste(canal,"catalog.reserva.comandos.v2")&&filaExiste(canal,"os.fechamento.v1"),"Consumidores não iniciaram");
    var reserva1=comandoReserva(json,osId,saga,op1,o1,1);var reserva2=comandoReserva(json,osId,saga,op2,o2,2);
    publicar(canal,"dgcar.comandos.v1","catalog.reserva.solicitar.v2",reserva1);publicar(canal,"dgcar.comandos.v1","catalog.reserva.solicitar.v2",reserva1);publicar(canal,"dgcar.comandos.v1","catalog.reserva.solicitar.v2",reserva2);
    aguardar(120,()->reserva(dbC,op1)!=null&&reserva(dbC,op2)!=null,"Reservas não confirmadas");UUID r1=reserva(dbC,op1),r2=reserva(dbC,op2);
    UUID execucao=UUID.randomUUID(),comando=UUID.randomUUID();prepararOs(dbO,osId,saga,execucao,comando,o1,o2,op1,op2,r1,r2);
    catalogo.destroy();assertTrue(catalogo.waitFor(15,TimeUnit.SECONDS));processos.remove(catalogo);
    var evento=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","ExecucaoConcluida").put("version",2).put("occurredAt","2026-01-01T00:00:00Z").put("sagaId",saga.toString()).put("osId",osId.toString()).put("causationId",comando.toString()).put("correlationId","c");
    var p=evento.putObject("payload").put("operationId",execucao.toString()).put("orcamentoId",o2).put("orcamentoVersao",2).put("reservaId",r2.toString()).put("responsavelId",UUID.randomUUID().toString());var usos=p.putArray("reservas");usos.addObject().put("reservaId",r1.toString()).putArray("pecas").addObject().put("pecaId",1).put("quantidade",1);usos.addObject().put("reservaId",r2.toString()).putArray("pecas").addObject().put("pecaId",1).put("quantidade",1);
    publicar(canal,"dgcar.eventos.v1","execution.conclusao.v2",evento);publicar(canal,"dgcar.eventos.v1","execution.conclusao.v2",evento);
    aguardar(120,()->"BAIXA_ESTOQUE".equals(etapa(dbO,saga)),"Saga não aguardou a baixa");assertEquals(0,valor(dbB,"SELECT count(*) FROM billing_cobrancas_consolidadas"));assertEquals(0,valor(dbC,"SELECT count(*) FROM catalog_movimentos_reserva"));
    processos.add(iniciar("CATALOG",catalog,System.getProperty("dgcar.catalog.jar")));
    aguardar(120,()->cobranca(dbB,osId),"Cobrança consolidada não foi apurada");aguardar(120,()->"PAGAMENTO".equals(etapa(dbO,saga)),"Resultado da cobrança não chegou ao OS");
    assertEquals(8,valor(dbC,"SELECT quantidade_estoque FROM catalog_pecas WHERE id=1"));assertEquals(0,valor(dbC,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));assertEquals(4,valor(dbC,"SELECT count(*) FROM catalog_movimentos_reserva WHERE concluida=true"));
    assertEquals(1,valor(dbB,"SELECT count(*) FROM billing_cobrancas_consolidadas"));assertEquals(2,valor(dbO,"SELECT count(*) FROM os_fechamento_reservas WHERE etapa='LIBERADA'"));
    for(var processo:processos)assertTrue(processo.isAlive(),"Um serviço encerrou");
   }
  }finally{for(var p:processos)p.destroy();for(var p:processos)if(!p.waitFor(10,TimeUnit.SECONDS)){p.destroyForcibly();p.waitFor();}}
 }
 private static com.fasterxml.jackson.databind.node.ObjectNode comandoReserva(ObjectMapper j,UUID os,UUID saga,UUID op,long orc,int versao){var n=j.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","SolicitarReservaPecas").put("version",2).put("occurredAt","2026-01-01T00:00:00Z").put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId","c");n.putObject("payload").put("operationId",op.toString()).put("orcamentoId",orc).put("orcamentoVersao",versao).putArray("itens").addObject().put("pecaId",1).put("quantidade",2);return n;}
 private static void prepararOs(PGSimpleDataSource db,UUID os,UUID saga,UUID op,UUID cmd,long o1,long o2,UUID op1,UUID op2,UUID r1,UUID r2)throws Exception{
  try(var c=db.getConnection()){c.setAutoCommit(false);
   try(var q=c.prepareStatement("INSERT INTO os_ordens(id,status,cliente_id) VALUES (?,'EM_EXECUCAO',1)")){q.setObject(1,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_sagas(id,ordem_id,etapa,prazo_estoque,complemento,solicitacao_execucao) VALUES (?,?,'EXECUCAO','PT168H',true,?)")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,op);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,versao,publicado_em) VALUES (?,?,'SolicitarExecucao',jsonb_build_object('operationId',?::text,'orcamentoId',?::bigint,'orcamentoVersao',2,'reservaId',?::text),'dgcar.comandos.v1','execution.execucao.solicitar.v2','c',2,current_timestamp)")){q.setObject(1,cmd);q.setObject(2,saga);q.setString(3,op.toString());q.setLong(4,o2);q.setString(5,r2.toString());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aceite_execucao(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('causationId',?::text),'APLICADA')")){q.setObject(1,UUID.randomUUID());q.setString(2,cmd.toString());q.executeUpdate();}
   for(int i=0;i<2;i++){long orc=i==0?o1:o2;UUID aprov=UUID.randomUUID(),evento=UUID.randomUUID(),res=i==0?r1:r2,oper=i==0?op1:op2;
    try(var q=c.prepareStatement("INSERT INTO os_inbox_aprovacoes(mensagem_id,saga_id,os_id,conteudo) VALUES (?,?,?,'{}')")){q.setObject(1,aprov);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_orcamentos_aprovados(saga_id,os_id,orcamento_id,orcamento_versao,mensagem_id,itens) VALUES (?,?,?,?,?,'[{\"pecaId\":1,\"quantidade\":2}]')")){q.setObject(1,saga);q.setObject(2,os);q.setLong(3,orc);q.setInt(4,i+1);q.setObject(5,aprov);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_inbox_catalog(mensagem_id,saga_id,os_id,tipo,conteudo,resultado) VALUES (?,?,?,'PecasReservadas','{}','APLICADA')")){q.setObject(1,evento);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_reservas_confirmadas(saga_id,os_id,orcamento_id,orcamento_versao,reserva_id,operacao_id,mensagem_id) VALUES (?,?,?,?,?,?,?)")){q.setObject(1,saga);q.setObject(2,os);q.setLong(3,orc);q.setInt(4,i+1);q.setObject(5,res);q.setObject(6,oper);q.setObject(7,evento);q.executeUpdate();}
   }c.commit();
  }
 }
 private static Process iniciar(String prefixo,PostgreSQLContainer<?> db,String caminho)throws Exception{assertNotNull(caminho);var jar=Path.of(caminho).toAbsolutePath();assertTrue(java.nio.file.Files.isRegularFile(jar));var java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();var pb=new ProcessBuilder(java,"-jar",jar.toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);pb.environment().put(prefixo+"_JDBC_URL",db.getJdbcUrl());pb.environment().put(prefixo+"_DB_USER",db.getUsername());pb.environment().put(prefixo+"_DB_PASSWORD",db.getPassword());pb.environment().put(prefixo+"_RABBIT_URI","amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672));pb.environment().put(prefixo+"_IDLE_MS","100");pb.environment().put(prefixo+"_RETRY_MS","100");if(prefixo.equals("CATALOG")){pb.environment().put("CATALOG_OUTBOX_IDLE_MS","100");pb.environment().put("CATALOG_OUTBOX_RETRY_MS","100");}return pb.start();}
 private static PGSimpleDataSource fonte(PostgreSQLContainer<?> d){var db=new PGSimpleDataSource();db.setURL(d.getJdbcUrl());db.setUser(d.getUsername());db.setPassword(d.getPassword());return db;}
 private static boolean tabela(PGSimpleDataSource db,String nome)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){q.setString(1,nome);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
 private static boolean filaExiste(com.rabbitmq.client.Channel c,String fila)throws Exception{try(var canal=c.getConnection().createChannel()){canal.queueDeclarePassive(fila);return true;}catch(java.io.IOException e){return false;}}
 private static UUID reserva(PGSimpleDataSource db,UUID op)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT reserva_id FROM catalog_tentativas_reserva WHERE operacao_id=? AND resultado='RESERVADA'")){q.setObject(1,op);try(var r=q.executeQuery()){return r.next()?r.getObject(1,UUID.class):null;}}}
 private static String etapa(PGSimpleDataSource db,UUID saga)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT etapa FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){return r.next()?r.getString(1):"";}}}
 private static int valor(PGSimpleDataSource db,String sql)throws Exception{try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery(sql)){r.next();return r.getInt(1);}}
 private static boolean cobranca(PGSimpleDataSource db,UUID os)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT status,valor FROM billing_cobrancas_consolidadas WHERE os_id=?")){q.setObject(1,os);try(var r=q.executeQuery()){return r.next()&&"APURADA".equals(r.getString(1))&&new BigDecimal("135.30").compareTo(r.getBigDecimal(2))==0;}}}
 private static void publicar(com.rabbitmq.client.Channel c,String ex,String rota,com.fasterxml.jackson.databind.JsonNode n)throws Exception{c.basicPublish(ex,rota,null,n.toString().getBytes(StandardCharsets.UTF_8));}
 @FunctionalInterface interface Condicao{boolean verificar()throws Exception;}
 private static void aguardar(int segundos,Condicao condicao,String erro)throws Exception{long fim=System.nanoTime()+TimeUnit.SECONDS.toNanos(segundos);while(System.nanoTime()<fim){if(condicao.verificar())return;Thread.sleep(100);}fail(erro);}
}
